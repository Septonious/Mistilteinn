//! The MT/1 stream multiplexer (spec §6).
//!
//! A [`Session`] runs over one [`Link`] (a carrier message channel). It encrypts with the MT/1
//! record layer (a [`Sealer`]/[`Opener`] pair from the handshake root) and multiplexes logical
//! streams over the single channel using MT/1 lanes: lane 0 carries control TLVs (stream
//! OPEN/CLOSE/RESET), lanes ≥ 1 carry application streams. A background reader task decrypts and
//! routes incoming records; a writer task seals and coalesces outgoing records into batches.
//!
//! Flow control: per-stream read channels are unbounded, so the single reader task never blocks
//! handing a record to a slow stream and so never head-of-line-blocks the other streams. Records
//! are never dropped (that would break in-order reliable delivery); buffering is bounded in
//! practice by the inner TCP windows carried over each stream and by authenticated peers.
//! shortcut: no per-stream byte budget — a peer flooding a stream the app never reads grows memory
//! unbounded; upgrade to credit-based flow control (spec §6.3) if that ever matters.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, Mutex as AsyncMutex};
use tokio::task::JoinHandle;

use mistilteinn_core::handshake::{self, Initiator, Psk, Responder, Root};
use mistilteinn_core::record::{Direction, Opener, Sealer, CONTROL_LANE};
use mistilteinn_core::session::{Sid, SidLease, Uid};
use mistilteinn_core::wire::{self, tlv};
use mistilteinn_transport::Link;

pub use mistilteinn_transport::{Error, Result};

const WRITE_QUEUE: usize = 256;
const ACCEPT_QUEUE: usize = 64;
const MIGRATE_QUEUE: usize = 4;

/// Which side of the session this is (sets the send direction and lane parity).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Client,
    Server,
}

fn directions(role: Role) -> (Direction, Direction) {
    match role {
        Role::Client => (Direction::ClientToServer, Direction::ServerToClient),
        Role::Server => (Direction::ServerToClient, Direction::ClientToServer),
    }
}

struct WriteReq {
    lane: u64,
    data: Vec<u8>,
    // Interactive (latency-sensitive) data gets scheduler priority over bulk; control records are
    // false (they are ordering barriers, §scheduler).
    interactive: bool,
}

enum StreamItem {
    Data(Vec<u8>),
    Fin,
}

type Migrate = (Arc<dyn Link>, u32); // new link + the epoch to key it under

struct Inner {
    write_tx: mpsc::Sender<WriteReq>,
    streams: Mutex<HashMap<u64, mpsc::UnboundedSender<StreamItem>>>,
    next_lane: AtomicU64,
    epoch: AtomicU32,
    migrate_w: mpsc::Sender<Migrate>, // → writer task
    migrate_r: mpsc::Sender<Migrate>, // → reader task
    // Application control TLVs received on lane 0 (CONFIG, CARRIER_STATUS_REQ, MAINT_SCHEDULE, …) —
    // everything that is not a mux stream-lifecycle type — surfaced to the session owner.
    control_tx: mpsc::UnboundedSender<(u8, Vec<u8>)>,
}

/// A logical, message-granular stream within a session. `send` queues one record; `recv` yields the
/// peer's records in order, returning `None` at end of stream.
pub struct MuxStream {
    lane: u64,
    interactive: bool,
    write_tx: mpsc::Sender<WriteReq>,
    read_rx: mpsc::UnboundedReceiver<StreamItem>,
}

impl MuxStream {
    /// The stream's lane id.
    pub fn lane(&self) -> u64 {
        self.lane
    }

    /// Whether this stream is interactive (latency-prioritized) rather than bulk.
    pub fn interactive(&self) -> bool {
        self.interactive
    }

    /// Queues `data` as one record on this stream.
    pub async fn send(&self, data: &[u8]) -> Result<()> {
        self.write_tx
            .send(WriteReq {
                lane: self.lane,
                data: data.to_vec(),
                interactive: self.interactive,
            })
            .await
            .map_err(|_| Error::Closed)
    }

    /// Receives the next record, or `None` at end of stream (peer CLOSE/RESET or link closed).
    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        match self.read_rx.recv().await {
            Some(StreamItem::Data(d)) => Some(d),
            _ => None,
        }
    }

    /// Half-closes this stream (sends CLOSE on lane 0).
    pub async fn close(&self) -> Result<()> {
        self.send_control(tlv::CLOSE).await
    }

    /// Aborts this stream in both directions (sends RESET on lane 0).
    pub async fn reset(&self) -> Result<()> {
        self.send_control(tlv::RESET).await
    }

    async fn send_control(&self, typ: u8) -> Result<()> {
        self.write_tx
            .send(WriteReq {
                lane: CONTROL_LANE,
                data: control_tlv(typ, self.lane),
                interactive: false,
            })
            .await
            .map_err(|_| Error::Closed)
    }
}

fn hs_err(_: mistilteinn_core::handshake::Error) -> Error {
    Error::Io(std::io::Error::other("handshake failed"))
}

fn control_tlv(typ: u8, lane: u64) -> Vec<u8> {
    let mut v = Vec::new();
    wire::append_tlv(&mut v, typ, &lane.to_be_bytes()).expect("8-byte value fits u16");
    v
}

/// OPEN carries the lane (8 B) plus a class byte so the peer's accepted stream inherits the flow's
/// class (interactive vs bulk) and prioritizes its own direction to match.
fn open_tlv(lane: u64, interactive: bool) -> Vec<u8> {
    let mut val = lane.to_be_bytes().to_vec();
    val.push(interactive as u8);
    let mut v = Vec::new();
    wire::append_tlv(&mut v, tlv::OPEN, &val).expect("9-byte value fits u16");
    v
}

/// A multiplexed, encrypted session over one link.
pub struct Session {
    uid: Option<Uid>,
    sid: Sid,
    _sid_lease: Option<SidLease<'static>>,
    inner: Arc<Inner>,
    accept_rx: AsyncMutex<mpsc::Receiver<MuxStream>>,
    control_rx: AsyncMutex<mpsc::UnboundedReceiver<(u8, Vec<u8>)>>,
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
}

impl Session {
    /// Builds a pre-keyed session without an assigned SID (test/harness path).
    /// Production callers use `connect` or `accept`.
    pub fn new(link: Box<dyn Link>, root: Root, role: Role) -> Session {
        let (dir_send, dir_recv) = directions(role);
        let link: Arc<dyn Link> = Arc::from(link);

        let (write_tx, write_rx) = mpsc::channel(WRITE_QUEUE);
        let (accept_tx, accept_rx) = mpsc::channel(ACCEPT_QUEUE);
        let (migrate_w, mw_rx) = mpsc::channel(MIGRATE_QUEUE);
        let (migrate_r, mr_rx) = mpsc::channel(MIGRATE_QUEUE);
        let (control_tx, control_rx) = mpsc::unbounded_channel();
        let inner = Arc::new(Inner {
            write_tx: write_tx.clone(),
            streams: Mutex::new(HashMap::new()),
            next_lane: AtomicU64::new(if role == Role::Client { 1 } else { 2 }),
            epoch: AtomicU32::new(0),
            migrate_w,
            migrate_r,
            control_tx,
        });

        let writer = tokio::spawn(writer_loop(root, dir_send, link.clone(), write_rx, mw_rx));
        let reader = tokio::spawn(reader_loop(
            root,
            dir_recv,
            link,
            inner.clone(),
            accept_tx,
            mr_rx,
        ));

        Session {
            uid: None,
            sid: Sid::NONE,
            _sid_lease: None,
            inner,
            accept_rx: AsyncMutex::new(accept_rx),
            control_rx: AsyncMutex::new(control_rx),
            reader,
            writer,
        }
    }

    /// Client side: runs the MT/1 handshake over `link`, derives the root, and starts the session.
    /// Returns the session and the server's handshake payload (`payload2`).
    pub async fn connect(
        link: Box<dyn Link>,
        uid: Uid,
        psk: &Psk,
        server_pub: &[u8; 32],
        payload1: &[u8],
    ) -> Result<(Session, Vec<u8>)> {
        let mut init = Initiator::new(uid, psk, server_pub).map_err(hs_err)?;
        let msg1 = init.write_msg1(payload1).map_err(hs_err)?;
        link.send(&msg1).await?;
        let msg2 = link.recv().await?;
        let (payload2, root) = init.read_msg2(&msg2).map_err(hs_err)?;
        let (sid, payload2) = wire::split_session_response(&payload2)
            .map_err(|_| Error::Io(std::io::Error::other("invalid handshake SID")))?;
        let mut session = Session::new(link, root, Role::Client);
        session.uid = Some(uid);
        session.sid = sid;
        Ok((session, payload2.to_vec()))
    }

    /// Server side: completes the handshake over `link`, sending `payload2`. Returns the session and
    /// the client's handshake payload (`payload1`).
    pub async fn accept(
        link: Box<dyn Link>,
        server_static: &[u8; 32],
        users: &HashMap<Uid, Psk>,
        payload2: &[u8],
    ) -> Result<(Session, Vec<u8>)> {
        let msg1 = link.recv().await?;
        let uid = handshake::peek_uid(&msg1).map_err(hs_err)?;
        let psk = users
            .get(&uid)
            .ok_or_else(|| hs_err(handshake::Error::Credential))?;
        let mut resp = Responder::new(uid, psk, server_static).map_err(hs_err)?;
        let payload1 = resp.read_msg1(&msg1).map_err(hs_err)?;
        handshake::remember_authenticated_msg1(&msg1).map_err(hs_err)?;
        let lease = SidLease::allocate();
        let response = wire::session_response(lease.sid(), payload2)
            .map_err(|_| Error::Io(std::io::Error::other("invalid allocated SID")))?;
        let (msg2, root) = resp.write_msg2(&response).map_err(hs_err)?;
        link.send(&msg2).await?;
        let mut session = Session::new(link, root, Role::Server);
        session.uid = Some(uid);
        session.sid = lease.sid();
        session._sid_lease = Some(lease);
        Ok((session, payload1))
    }

    /// Authenticated registered user, or None for pre-keyed harness sessions.
    pub fn uid(&self) -> Option<Uid> {
        self.uid
    }

    /// The server-assigned logical session ID. Zero is reserved for pre-keyed harness sessions.
    pub fn sid(&self) -> Sid {
        self.sid
    }

    /// Opens a new **bulk** application stream (odd lanes for the client, even for the server).
    pub async fn open_stream(&self) -> Result<MuxStream> {
        self.open_stream_classed(false).await
    }

    /// Opens a new application stream of the given class. Interactive streams get scheduler priority
    /// over bulk on the writer, and the class is carried in OPEN so the peer prioritizes its side too.
    pub async fn open_stream_classed(&self, interactive: bool) -> Result<MuxStream> {
        let lane = self.inner.next_lane.fetch_add(2, Ordering::SeqCst);
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner.streams.lock().unwrap().insert(lane, tx);
        self.inner
            .write_tx
            .send(WriteReq {
                lane: CONTROL_LANE,
                data: open_tlv(lane, interactive),
                interactive: false,
            })
            .await
            .map_err(|_| Error::Closed)?;
        Ok(MuxStream {
            lane,
            interactive,
            write_tx: self.inner.write_tx.clone(),
            read_rx: rx,
        })
    }

    /// Accepts the next stream opened by the peer, or `None` once the link is closed.
    pub async fn accept_stream(&self) -> Option<MuxStream> {
        self.accept_rx.lock().await.recv().await
    }

    /// Moves the session onto a freshly established `link`, advancing the crypto epoch (§3.2) and
    /// keeping the SID, open streams and their buffers (§6.4). Both endpoints MUST migrate onto the
    /// two ends of the *same* new link (the server orchestrates this via the control plane). While
    /// the old link is still up the handover is lossless and in order: the writer drains queued
    /// records onto the old link and a `MIGRATE` barrier marks it fully delivered, so the peer's
    /// reader finishes the old link before switching. If the old link has already failed, records in
    /// flight on it are lost (lossless abrupt-failure replay is the P6 hardening).
    pub async fn migrate(&self, link: Box<dyn Link>) -> Result<()> {
        let link: Arc<dyn Link> = Arc::from(link);
        let epoch = self.inner.epoch.fetch_add(1, Ordering::SeqCst) + 1;
        self.inner
            .migrate_w
            .send((link.clone(), epoch))
            .await
            .map_err(|_| Error::Closed)?;
        self.inner
            .migrate_r
            .send((link, epoch))
            .await
            .map_err(|_| Error::Closed)?;
        Ok(())
    }

    /// Sends one application control TLV on lane 0 (e.g. the control plane's `CONFIG` manifest or a
    /// `CARRIER_STATUS_REQ`). Rides the session's authenticated 16-byte-tag control stream. `value`
    /// must fit the TLV u16 length (≤ 65535 bytes, and in practice one carrier message).
    pub async fn send_control(&self, typ: u8, value: &[u8]) -> Result<()> {
        let mut data = Vec::with_capacity(value.len() + 3);
        wire::append_tlv(&mut data, typ, value)
            .map_err(|_| Error::Io(std::io::Error::other("control value too long")))?;
        self.inner
            .write_tx
            .send(WriteReq {
                lane: CONTROL_LANE,
                data,
                interactive: false,
            })
            .await
            .map_err(|_| Error::Closed)
    }

    /// Receives the next application control TLV `(type, value)` from the peer — the control-plane
    /// types (CONFIG, CARRIER_STATUS_REQ, MAINT_SCHEDULE, REVOKE, PING, PONG), not the mux's own
    /// stream-lifecycle ones. `None` once the session is closed.
    pub async fn recv_control(&self) -> Option<(u8, Vec<u8>)> {
        self.control_rx.lock().await.recv().await
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.reader.abort();
        self.writer.abort();
    }
}

async fn writer_loop(
    root: Root,
    dir: Direction,
    mut link: Arc<dyn Link>,
    mut write_rx: mpsc::Receiver<WriteReq>,
    mut migrate_rx: mpsc::Receiver<Migrate>,
) {
    let mut sealer = Sealer::new(root, 0, dir);
    loop {
        tokio::select! {
            biased;
            // Migration: drain anything queued onto the OLD link, then a MIGRATE barrier tells the
            // peer the old link is fully delivered, then switch to the new link at the new epoch.
            Some((new_link, new_epoch)) = migrate_rx.recv() => {
                let mut drained = Vec::new();
                while let Ok(req) = write_rx.try_recv() {
                    drained.push(req);
                }
                let drained = fair_queue(drained);
                // Try to drain queued records onto the OLD link (lossless when it is still up), then a
                // MIGRATE barrier tells the peer the old link is fully delivered.
                let sent = send_batches(&mut sealer, &link, &drained, max_message(&link)).await;
                if let Ok(barrier) = sealer.seal(CONTROL_LANE, &control_tlv(tlv::MIGRATE, new_epoch as u64)) {
                    let _ = link.send(&wire::batch(&[&barrier])).await;
                }
                link = new_link;
                sealer = Sealer::new(root, new_epoch, dir);
                // Abrupt failure: the old link was already dead, so records it did not carry never
                // reached the peer — re-drive them onto the new link so the handover loses nothing
                // (§6.4 P6 hardening). Re-sealed at the new epoch; the peer saw none of them on the
                // dead link, so there is no duplicate.
                if sent < drained.len() {
                    send_batches(&mut sealer, &link, &drained[sent..], max_message(&link)).await;
                }
            }
            maybe = write_rx.recv() => {
                let Some(first) = maybe else { return }; // session dropped
                let mut reqs = vec![first];
                while let Ok(req) = write_rx.try_recv() {
                    reqs.push(req); // opportunistically coalesce (spec §3.5)
                }
                let reqs = fair_queue(reqs);
                // A failed send means the link died; keep looping so a migrate can swap it. Records
                // sent in that window are lost (abrupt-failure replay is the P6 hardening).
                send_batches(&mut sealer, &link, &reqs, max_message(&link)).await;
            }
        }
    }
}

fn max_message(link: &Arc<dyn Link>) -> usize {
    match link.caps().max_message {
        0 => usize::MAX,
        m => m,
    }
}

/// Reorders one drained batch round-robin across lanes — one record per lane per cycle — so a lane
/// that floods the queue (a saturating bulk transfer) cannot head-of-line-block a latency-sensitive
/// lane sharing the link. Each lane's own records keep their order (stream reliability is per-lane),
/// and interleaving lanes on the wire is what multiplexing already does. Control-lane records
/// (OPEN/FIN/MIGRATE) gate the data lanes and keep their own order — a lane's first data must not
/// overtake its OPEN, nor its FIN overtake its data — so they act as barriers: data is fair-queued
/// only within each run between control records, never moved across one. In steady bulk+interactive
/// traffic a drain carries no control records, so it is one run and a 1-record interactive lane
/// reaches the first cycle instead of trailing the whole bulk backlog (fair queueing).
fn fair_queue(reqs: Vec<WriteReq>) -> Vec<WriteReq> {
    if reqs.len() <= 1 {
        return reqs;
    }
    let mut out = Vec::with_capacity(reqs.len());
    let mut lanes: Vec<(u64, bool, VecDeque<WriteReq>)> = Vec::new();
    for r in reqs {
        if r.lane == CONTROL_LANE {
            drain_round_robin(&mut lanes, &mut out); // flush the buffered run, then the barrier
            out.push(r);
            continue;
        }
        match lanes.iter_mut().find(|(l, _, _)| *l == r.lane) {
            Some((_, _, q)) => q.push_back(r),
            None => {
                let (l, i) = (r.lane, r.interactive);
                lanes.push((l, i, VecDeque::from([r])));
            }
        }
    }
    drain_round_robin(&mut lanes, &mut out);
    out
}

/// Emits the buffered per-lane runs, **interactive lanes first** (round-robin among themselves), then
/// bulk lanes (round-robin) — one record per lane per cycle so each lane keeps its order and no bulk
/// flood starves another bulk lane, while a latency-sensitive lane jumps the whole bulk backlog.
/// Helper for [`fair_queue`].
fn drain_round_robin(lanes: &mut Vec<(u64, bool, VecDeque<WriteReq>)>, out: &mut Vec<WriteReq>) {
    for want_interactive in [true, false] {
        let mut any = true;
        while any {
            any = false;
            for (_, interactive, q) in lanes.iter_mut() {
                if *interactive != want_interactive {
                    continue;
                }
                if let Some(r) = q.pop_front() {
                    out.push(r);
                    any = true;
                }
            }
        }
    }
    lanes.clear();
}

/// Seals each request and sends them as one or more coalesced batches, each capped at the carrier's
/// max message (e.g. JVB's ~16 KiB `EndpointMessage`). A batch is version(1) + Σ(uvarint len +
/// record). Returns the number of leading `reqs` whose records reached the link; a short count means
/// the link failed mid-send and the caller still owns the rest (used to re-drive them onto a new link
/// after an abrupt migrate — §6.4).
/// shortcut: a single record larger than the cap is still sent alone — keep app sends packet-sized;
/// upgrade: fragment oversized records. Assumes sealing succeeds 1:1 with `reqs` (a seal error only
/// on counter exhaustion, which forces a rekey anyway), so the count maps back to `reqs`.
async fn send_batches(
    sealer: &mut Sealer,
    link: &Arc<dyn Link>,
    reqs: &[WriteReq],
    max: usize,
) -> usize {
    let mut sealed: Vec<Vec<u8>> = Vec::with_capacity(reqs.len());
    for req in reqs {
        if let Ok(r) = sealer.seal(req.lane, &req.data) {
            sealed.push(r);
        }
    }
    let mut i = 0;
    while i < sealed.len() {
        let start = i;
        let mut size = 1; // version byte
        while i < sealed.len() {
            let add = uvarint_len(sealed[i].len()) + sealed[i].len();
            if i > start && size + add > max {
                break; // always include at least one record per batch
            }
            size += add;
            i += 1;
        }
        let refs: Vec<&[u8]> = sealed[start..i].iter().map(|v| v.as_slice()).collect();
        if link.send(&wire::batch(&refs)).await.is_err() {
            return start; // reqs[..start] crossed; the dying link dropped the rest
        }
    }
    sealed.len()
}

/// Byte length of `n` as an unsigned LEB128 varint.
fn uvarint_len(mut n: usize) -> usize {
    let mut c = 1;
    while n >= 0x80 {
        c += 1;
        n >>= 7;
    }
    c
}

async fn reader_loop(
    root: Root,
    dir: Direction,
    mut link: Arc<dyn Link>,
    inner: Arc<Inner>,
    accept_tx: mpsc::Sender<MuxStream>,
    mut migrate_rx: mpsc::Receiver<Migrate>,
) {
    let mut opener = Opener::new(root, 0, dir);
    let mut staged: Option<Migrate> = None; // the new link, waiting for the peer's barrier
    loop {
        let current = Arc::clone(&link);
        let msg = tokio::select! {
            biased;
            // Stage our side's new link; we keep reading the old link until the peer's MIGRATE
            // barrier arrives, so nothing in flight on it is dropped.
            Some(m) = migrate_rx.recv() => { staged = Some(m); continue; }
            r = current.recv() => match r {
                Ok(m) => m,
                Err(_) => {
                    // Old link died: switch to the staged link (lossy — see migrate docs), or wait.
                    match take_or_wait(&mut staged, &mut migrate_rx).await {
                        Some((nl, ne)) => { link = nl; opener = Opener::new(root, ne, dir); continue; }
                        None => return, // session dropped
                    }
                }
            },
        };
        let Ok(records) = wire::split_batch(&msg) else {
            continue;
        };
        let mut barrier = false;
        for rec in records {
            let Ok((lane, pt)) = opener.open(rec) else {
                continue; // drop unauthenticated/replayed records
            };
            if lane == CONTROL_LANE {
                if handle_control(&pt, &inner, &accept_tx).await {
                    barrier = true; // old link fully delivered up to here
                    break;
                }
            } else {
                let tx = inner.streams.lock().unwrap().get(&lane).cloned();
                if let Some(tx) = tx {
                    let _ = tx.send(StreamItem::Data(pt)); // unbounded: never blocks the reader
                }
            }
        }
        if barrier {
            match take_or_wait(&mut staged, &mut migrate_rx).await {
                Some((nl, ne)) => {
                    link = nl;
                    opener = Opener::new(root, ne, dir);
                }
                None => return,
            }
        }
    }
}

/// The staged migration link if present, else the next one from the channel (`None` = session gone).
async fn take_or_wait(
    staged: &mut Option<Migrate>,
    rx: &mut mpsc::Receiver<Migrate>,
) -> Option<Migrate> {
    match staged.take() {
        Some(m) => Some(m),
        None => rx.recv().await,
    }
}

/// Applies one control payload to the stream table. Returns `true` if it was a MIGRATE barrier, so
/// the reader switches to the new link.
async fn handle_control(
    pt: &[u8],
    inner: &Arc<Inner>,
    accept_tx: &mpsc::Sender<MuxStream>,
) -> bool {
    let Ok(tlvs) = wire::parse_tlvs(pt, |_| true) else {
        return false;
    };
    for t in tlvs {
        if t.typ == tlv::MIGRATE {
            return true; // barrier (value = new epoch, for cross-check); caller swaps the link
        }
        // Stream lifecycle (OPEN/CLOSE/RESET) carries an 8-byte lane id and is handled here; every
        // other control type is application/control-plane traffic surfaced via recv_control.
        if matches!(t.typ, tlv::OPEN | tlv::CLOSE | tlv::RESET) {
            // OPEN carries lane(8) + class(1); CLOSE/RESET carry lane(8).
            let Some(head) = t.value.get(..8) else {
                continue;
            };
            let lane = u64::from_be_bytes(head.try_into().expect("8 bytes"));
            match t.typ {
                x if x == tlv::OPEN => {
                    let interactive = t.value.get(8).is_some_and(|&b| b != 0);
                    let (tx, rx) = mpsc::unbounded_channel();
                    inner.streams.lock().unwrap().insert(lane, tx);
                    let s = MuxStream {
                        lane,
                        interactive,
                        write_tx: inner.write_tx.clone(),
                        read_rx: rx,
                    };
                    let _ = accept_tx.send(s).await;
                }
                x if x == tlv::CLOSE => {
                    if let Some(tx) = inner.streams.lock().unwrap().remove(&lane) {
                        let _ = tx.send(StreamItem::Fin);
                    }
                }
                _ => {
                    inner.streams.lock().unwrap().remove(&lane); // RESET: drop → read channel EOFs
                }
            }
        } else {
            // CONFIG, CARRIER_STATUS_REQ, MAINT_SCHEDULE, REVOKE, PING, PONG → the session owner.
            let _ = inner.control_tx.send((t.typ, t.value.to_vec()));
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use mistilteinn_transport::loopback;

    fn wr(lane: u64, b: u8, interactive: bool) -> WriteReq {
        WriteReq {
            lane,
            data: vec![b],
            interactive,
        }
    }

    #[test]
    fn fair_queue_prioritizes_interactive_lane() {
        // Lane 7 floods 5 bulk records; lane 3 has 1 interactive record enqueued last.
        let mut reqs: Vec<WriteReq> = (0..5).map(|i| wr(7, i, false)).collect();
        reqs.push(wr(3, 99, true));
        let out = fair_queue(reqs);
        // The interactive record jumps the whole bulk backlog.
        assert_eq!(out[0].lane, 3, "interactive lane did not get priority");
        // Bulk lane 7 keeps its own order.
        let l7: Vec<u8> = out
            .iter()
            .filter(|r| r.lane == 7)
            .map(|r| r.data[0])
            .collect();
        assert_eq!(l7, vec![0, 1, 2, 3, 4]);
        assert_eq!(out.len(), 6);
    }

    #[test]
    fn fair_queue_interleaves_bulk_lanes() {
        // Two bulk lanes: round-robin fairness, each keeps its order, neither starves.
        let reqs = vec![
            wr(7, 0, false),
            wr(7, 1, false),
            wr(9, 10, false),
            wr(7, 2, false),
        ];
        let out = fair_queue(reqs);
        let l7: Vec<u8> = out
            .iter()
            .filter(|r| r.lane == 7)
            .map(|r| r.data[0])
            .collect();
        assert_eq!(l7, vec![0, 1, 2]);
        assert!(out.iter().position(|r| r.lane == 9).unwrap() < 2); // not stuck behind all of lane 7
    }

    #[test]
    fn fair_queue_never_moves_data_across_control() {
        // OPEN must precede its lane's data; FIN must follow it. Barriers keep that order.
        let reqs = vec![
            wr(CONTROL_LANE, 0, false), // some earlier control
            wr(5, 10, false),           // data before OPEN(6)
            wr(CONTROL_LANE, 1, false), // OPEN(6) barrier
            wr(6, 20, false),           // data after OPEN(6)
            wr(CONTROL_LANE, 2, false), // FIN(6) barrier
            wr(6, 21, false),           // (would be a protocol error, but must stay put)
        ];
        let out = fair_queue(reqs);
        let lanes: Vec<u64> = out.iter().map(|r| r.lane).collect();
        // Every data record stays on its original side of each control barrier.
        let open_at = out
            .iter()
            .position(|r| r.lane == CONTROL_LANE && r.data == [1])
            .unwrap();
        let fin_at = out
            .iter()
            .position(|r| r.lane == CONTROL_LANE && r.data == [2])
            .unwrap();
        let d6_first = out
            .iter()
            .position(|r| r.lane == 6 && r.data == [20])
            .unwrap();
        assert!(
            d6_first > open_at && d6_first < fin_at,
            "lane-6 data escaped its OPEN/FIN: {lanes:?}"
        );
    }

    // The flow class set by open_stream_classed crosses to the peer in OPEN, so the accepted stream
    // prioritizes its own direction to match.
    #[tokio::test]
    async fn open_classed_crosses_to_peer() {
        let (c, s) = sessions();
        let _ci = c.open_stream_classed(true).await.unwrap();
        assert!(s.accept_stream().await.unwrap().interactive());
        let _cb = c.open_stream().await.unwrap(); // bulk default
        assert!(!s.accept_stream().await.unwrap().interactive());
    }

    fn sessions() -> (Session, Session) {
        let (la, lb) = loopback::pair();
        let root = [9u8; 32];
        (
            Session::new(la, root, Role::Client),
            Session::new(lb, root, Role::Server),
        )
    }

    #[tokio::test]
    async fn bidirectional_stream() {
        let (client, server) = sessions();
        let cs = client.open_stream().await.unwrap();
        cs.send(b"hello from client").await.unwrap();

        let mut ss = server.accept_stream().await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"hello from client");

        ss.send(b"hi back").await.unwrap();
        let mut cs = cs;
        assert_eq!(cs.recv().await.unwrap(), b"hi back");
    }

    #[tokio::test]
    async fn multiple_streams_isolated() {
        let (client, server) = sessions();
        let s1 = client.open_stream().await.unwrap();
        let s2 = client.open_stream().await.unwrap();
        assert_ne!(s1.lane(), s2.lane());
        s1.send(b"one").await.unwrap();
        s2.send(b"two").await.unwrap();

        let mut a = server.accept_stream().await.unwrap();
        let mut b = server.accept_stream().await.unwrap();
        // accept order follows OPEN order
        assert_eq!(a.lane(), s1.lane());
        assert_eq!(b.lane(), s2.lane());
        assert_eq!(a.recv().await.unwrap(), b"one");
        assert_eq!(b.recv().await.unwrap(), b"two");
    }

    #[tokio::test]
    async fn close_gives_eof() {
        let (client, server) = sessions();
        let cs = client.open_stream().await.unwrap();
        cs.send(b"data").await.unwrap();
        cs.close().await.unwrap();

        let mut ss = server.accept_stream().await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"data");
        assert_eq!(ss.recv().await, None); // CLOSE → EOF
    }

    #[tokio::test]
    async fn connect_accept_then_stream() {
        use mistilteinn_core::handshake::generate_keypair;
        let (la, lb) = loopback::pair();
        let server_kp = generate_keypair();
        let uid = Uid(9);
        let psk = handshake::generate_psk();
        let users = HashMap::from([(uid, psk)]);
        let sp = server_kp.private;
        let srv = tokio::spawn(async move {
            Session::accept(lb, &sp, &users, b"server payload").await
        });
        let (client, server_payload) =
            Session::connect(la, uid, &psk, &server_kp.public, b"client payload")
                .await
                .unwrap();
        let (server, client_payload) = srv.await.unwrap().unwrap();

        assert_eq!(server_payload, b"server payload");
        assert_ne!(client.sid(), Sid::NONE);
        assert_eq!(client.sid(), server.sid());
        assert_eq!(client_payload, b"client payload");
        assert_eq!(client.uid(), Some(uid));
        assert_eq!(server.uid(), Some(uid));

        // full stack: Noise handshake → derived root → encrypted mux stream
        let cs = client.open_stream().await.unwrap();
        cs.send(b"secure hello").await.unwrap();
        let mut ss = server.accept_stream().await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"secure hello");

        let sid = client.sid();
        let (na, nb) = loopback::pair();
        client.migrate(na).await.unwrap();
        server.migrate(nb).await.unwrap();
        assert_eq!(client.sid(), sid);
        assert_eq!(server.sid(), sid);
        cs.send(b"same session").await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"same session");
    }

    #[tokio::test]
    async fn concurrent_session_ids_are_distinct() {
        use mistilteinn_core::handshake::generate_keypair;
        let server_key = generate_keypair();
        let users: HashMap<_, _> = (1..=5)
            .map(|id| (Uid(id), handshake::generate_psk()))
            .collect();
        let mut sessions = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for id in 0..20 {
            let uid = Uid(id % 5 + 1);
            let psk = users.get(&uid).unwrap();
            let (la, lb) = loopback::pair();
            let (client, server) = tokio::join!(
                Session::connect(la, uid, psk, &server_key.public, b""),
                Session::accept(lb, &server_key.private, &users, b""),
            );
            let (client, _) = client.unwrap();
            let (server, _) = server.unwrap();
            assert_ne!(client.sid(), Sid::NONE);
            assert_eq!(client.sid(), server.sid());
            assert_eq!(server.uid(), Some(uid));
            assert!(seen.insert(server.sid()));
            sessions.push((client, server));
        }
    }

    #[tokio::test]
    async fn unknown_user_and_wrong_psk_cannot_establish_session() {
        let sk = handshake::generate_keypair();
        let psk = handshake::generate_psk();
        let users = HashMap::from([(Uid(1), psk)]);
        for (uid, attempted_psk) in [(Uid(2), psk), (Uid(1), [5; 32])] {
            let (la, lb) = loopback::pair();
            let (client, server) = tokio::join!(
                Session::connect(la, uid, &attempted_psk, &sk.public, b""),
                Session::accept(lb, &sk.private, &users, b""),
            );
            assert!(client.is_err());
            assert!(server.is_err());
        }
    }

    #[tokio::test]
    async fn reset_gives_eof() {
        let (client, server) = sessions();
        let cs = client.open_stream().await.unwrap();
        cs.send(b"data").await.unwrap();
        cs.reset().await.unwrap();
        let mut ss = server.accept_stream().await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"data");
        assert_eq!(ss.recv().await, None); // RESET → EOF
    }

    // A burst exceeding the carrier's max_message must split into multiple batches and still deliver
    // every record in order (loopback enforces its 16 KiB cap, so an uncapped writer would error).
    #[tokio::test]
    async fn large_burst_respects_max_message() {
        let (client, server) = sessions();
        let cs = client.open_stream().await.unwrap();
        let chunk = vec![0xABu8; 1024];
        for _ in 0..50 {
            cs.send(&chunk).await.unwrap(); // 50 KiB total > 16 KiB max_message
        }
        let mut ss = server.accept_stream().await.unwrap();
        for _ in 0..50 {
            assert_eq!(ss.recv().await.unwrap(), chunk);
        }
    }

    // A stream the peer opens but never reads must not stall delivery on another stream. With a
    // bounded per-stream channel the reader task would block once s1 filled; unbounded channels
    // let s2 flow regardless of how much backs up on s1.
    #[tokio::test]
    async fn slow_stream_does_not_block_other() {
        let (client, server) = sessions();
        let s1 = client.open_stream().await.unwrap();
        let s2 = client.open_stream().await.unwrap();

        // Flood s1 with far more than any old bounded queue would hold, then send one on s2.
        let chunk = vec![0x11u8; 1024];
        for _ in 0..1000 {
            s1.send(&chunk).await.unwrap();
        }
        s2.send(b"through").await.unwrap();

        // Accept both; read s2 WITHOUT ever reading s1. It must arrive.
        let a = server.accept_stream().await.unwrap();
        let mut b = server.accept_stream().await.unwrap();
        assert_eq!(a.lane(), s1.lane());
        assert_eq!(b.lane(), s2.lane());
        assert_eq!(b.recv().await.unwrap(), b"through");
    }

    #[tokio::test]
    async fn many_records_ordered() {
        let (client, server) = sessions();
        let cs = client.open_stream().await.unwrap();
        for i in 0..100u32 {
            cs.send(&i.to_be_bytes()).await.unwrap();
        }
        let mut ss = server.accept_stream().await.unwrap();
        for i in 0..100u32 {
            assert_eq!(ss.recv().await.unwrap(), i.to_be_bytes());
        }
    }

    // The SID and open streams survive a Link swap (§6.4): after migrating both ends onto a fresh
    // link (new epoch), the same stream handles keep carrying data both ways.
    #[tokio::test]
    async fn migrate_keeps_streams() {
        let (client, server) = sessions();
        let cs = client.open_stream().await.unwrap();
        cs.send(b"before").await.unwrap();
        let mut ss = server.accept_stream().await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"before");

        let (na, nb) = loopback::pair();
        client.migrate(na).await.unwrap();
        server.migrate(nb).await.unwrap();

        cs.send(b"after").await.unwrap(); // same stream, new link/epoch
        assert_eq!(ss.recv().await.unwrap(), b"after");
        ss.send(b"reply").await.unwrap();
        let mut cs = cs;
        assert_eq!(cs.recv().await.unwrap(), b"reply");
    }

    // Graceful migration is lossless and ordered: records queued just before the swap are drained
    // onto the old link ahead of the MIGRATE barrier, so the peer sees every record, in order,
    // across the old→new link boundary.
    #[tokio::test]
    async fn migrate_drains_inflight() {
        let (client, server) = sessions();
        let cs = client.open_stream().await.unwrap();
        cs.send(&0u32.to_be_bytes()).await.unwrap();
        let mut ss = server.accept_stream().await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), 0u32.to_be_bytes());

        // Queue a burst, then migrate immediately WITHOUT reading it first.
        for i in 1..=20u32 {
            cs.send(&i.to_be_bytes()).await.unwrap();
        }
        let (na, nb) = loopback::pair();
        client.migrate(na).await.unwrap();
        server.migrate(nb).await.unwrap();
        cs.send(&21u32.to_be_bytes()).await.unwrap(); // first record on the new link

        for i in 1..=21u32 {
            assert_eq!(
                ss.recv().await.unwrap(),
                i.to_be_bytes(),
                "record {i} lost or out of order across migrate"
            );
        }
    }

    // Application control TLVs (the control plane's CONFIG manifest, CARRIER_STATUS_REQ) cross lane 0
    // and surface via recv_control, not as a stream.
    #[tokio::test]
    async fn control_tlv_roundtrip() {
        let (client, server) = sessions();
        client
            .send_control(tlv::CONFIG, b"manifest v1")
            .await
            .unwrap();
        assert_eq!(
            server.recv_control().await,
            Some((tlv::CONFIG, b"manifest v1".to_vec()))
        );
        server
            .send_control(tlv::CARRIER_STATUS_REQ, &[])
            .await
            .unwrap();
        assert_eq!(
            client.recv_control().await,
            Some((tlv::CARRIER_STATUS_REQ, Vec::new()))
        );
    }
}
