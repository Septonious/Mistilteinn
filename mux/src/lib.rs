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

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, Mutex as AsyncMutex};
use tokio::task::JoinHandle;

use mistilteinn_core::handshake::{Initiator, Responder, Root};
use mistilteinn_core::record::{Direction, Opener, Sealer, CONTROL_LANE};
use mistilteinn_core::wire::{self, tlv};
use mistilteinn_transport::Link;

pub use mistilteinn_transport::{Error, Result};

const WRITE_QUEUE: usize = 256;
const ACCEPT_QUEUE: usize = 64;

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
}

enum StreamItem {
    Data(Vec<u8>),
    Fin,
}

struct Inner {
    write_tx: mpsc::Sender<WriteReq>,
    streams: Mutex<HashMap<u64, mpsc::UnboundedSender<StreamItem>>>,
    next_lane: AtomicU64,
}

/// A logical, message-granular stream within a session. `send` queues one record; `recv` yields the
/// peer's records in order, returning `None` at end of stream.
pub struct MuxStream {
    lane: u64,
    write_tx: mpsc::Sender<WriteReq>,
    read_rx: mpsc::UnboundedReceiver<StreamItem>,
}

impl MuxStream {
    /// The stream's lane id.
    pub fn lane(&self) -> u64 {
        self.lane
    }

    /// Queues `data` as one record on this stream.
    pub async fn send(&self, data: &[u8]) -> Result<()> {
        self.write_tx
            .send(WriteReq {
                lane: self.lane,
                data: data.to_vec(),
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

/// A multiplexed, encrypted session over one link.
pub struct Session {
    inner: Arc<Inner>,
    accept_rx: AsyncMutex<mpsc::Receiver<MuxStream>>,
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
}

impl Session {
    /// Builds a session over `link`, keyed by the handshake `root`, on the given side.
    pub fn new(link: Box<dyn Link>, root: Root, role: Role) -> Session {
        let (dir_send, dir_recv) = directions(role);
        let sealer = Sealer::new(root, 0, dir_send);
        let opener = Opener::new(root, 0, dir_recv);
        let link: Arc<dyn Link> = Arc::from(link);

        let (write_tx, write_rx) = mpsc::channel(WRITE_QUEUE);
        let (accept_tx, accept_rx) = mpsc::channel(ACCEPT_QUEUE);
        let inner = Arc::new(Inner {
            write_tx: write_tx.clone(),
            streams: Mutex::new(HashMap::new()),
            next_lane: AtomicU64::new(if role == Role::Client { 1 } else { 2 }),
        });

        let writer = tokio::spawn(writer_loop(sealer, link.clone(), write_rx));
        let reader = tokio::spawn(reader_loop(opener, link, inner.clone(), accept_tx));

        Session {
            inner,
            accept_rx: AsyncMutex::new(accept_rx),
            reader,
            writer,
        }
    }

    /// Client side: runs the MT/1 handshake over `link`, derives the root, and starts the session.
    /// Returns the session and the server's handshake payload (`payload2`).
    pub async fn connect(
        link: Box<dyn Link>,
        client_static: &[u8; 32],
        server_pub: &[u8; 32],
        payload1: &[u8],
    ) -> Result<(Session, Vec<u8>)> {
        let mut init = Initiator::new(client_static, server_pub).map_err(hs_err)?;
        let msg1 = init.write_msg1(payload1).map_err(hs_err)?;
        link.send(&msg1).await?;
        let msg2 = link.recv().await?;
        let (payload2, root) = init.read_msg2(&msg2).map_err(hs_err)?;
        Ok((Session::new(link, root, Role::Client), payload2))
    }

    /// Server side: completes the handshake over `link`, sending `payload2`. Returns the session and
    /// the client's handshake payload (`payload1`).
    pub async fn accept(
        link: Box<dyn Link>,
        server_static: &[u8; 32],
        payload2: &[u8],
    ) -> Result<(Session, Vec<u8>)> {
        let mut resp = Responder::new(server_static).map_err(hs_err)?;
        let msg1 = link.recv().await?;
        let payload1 = resp.read_msg1(&msg1).map_err(hs_err)?;
        let (msg2, root) = resp.write_msg2(payload2).map_err(hs_err)?;
        link.send(&msg2).await?;
        Ok((Session::new(link, root, Role::Server), payload1))
    }

    /// Opens a new application stream (odd lanes for the client, even for the server).
    pub async fn open_stream(&self) -> Result<MuxStream> {
        let lane = self.inner.next_lane.fetch_add(2, Ordering::SeqCst);
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner.streams.lock().unwrap().insert(lane, tx);
        self.inner
            .write_tx
            .send(WriteReq {
                lane: CONTROL_LANE,
                data: control_tlv(tlv::OPEN, lane),
            })
            .await
            .map_err(|_| Error::Closed)?;
        Ok(MuxStream {
            lane,
            write_tx: self.inner.write_tx.clone(),
            read_rx: rx,
        })
    }

    /// Accepts the next stream opened by the peer, or `None` once the link is closed.
    pub async fn accept_stream(&self) -> Option<MuxStream> {
        self.accept_rx.lock().await.recv().await
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.reader.abort();
        self.writer.abort();
    }
}

async fn writer_loop(mut sealer: Sealer, link: Arc<dyn Link>, mut rx: mpsc::Receiver<WriteReq>) {
    // Each coalesced batch is capped at the carrier's max message (0 = unbounded) so it is never
    // rejected (e.g. JVB's ~16 KiB EndpointMessage). A batch is version(1) + Σ(uvarint len + record).
    // shortcut: a single record larger than the cap is still sent alone — keep app sends
    // packet-sized; upgrade: fragment oversized records.
    let max = match link.caps().max_message {
        0 => usize::MAX,
        m => m,
    };
    while let Some(first) = rx.recv().await {
        let mut sealed: Vec<Vec<u8>> = Vec::new();
        if let Ok(r) = sealer.seal(first.lane, &first.data) {
            sealed.push(r);
        }
        // Opportunistically coalesce anything already queued (spec §3.5).
        while let Ok(req) = rx.try_recv() {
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
                return;
            }
        }
    }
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
    mut opener: Opener,
    link: Arc<dyn Link>,
    inner: Arc<Inner>,
    accept_tx: mpsc::Sender<MuxStream>,
) {
    loop {
        let msg = match link.recv().await {
            Ok(m) => m,
            Err(_) => break,
        };
        let records = match wire::split_batch(&msg) {
            Ok(r) => r,
            Err(_) => continue,
        };
        for rec in records {
            let (lane, pt) = match opener.open(rec) {
                Ok(x) => x,
                Err(_) => continue, // drop unauthenticated/replayed records
            };
            if lane == CONTROL_LANE {
                handle_control(&pt, &inner, &accept_tx).await;
            } else {
                let tx = inner.streams.lock().unwrap().get(&lane).cloned();
                if let Some(tx) = tx {
                    let _ = tx.send(StreamItem::Data(pt)); // unbounded: never blocks the reader
                }
            }
        }
    }
}

async fn handle_control(pt: &[u8], inner: &Arc<Inner>, accept_tx: &mpsc::Sender<MuxStream>) {
    let Ok(tlvs) = wire::parse_tlvs(pt, |_| true) else {
        return;
    };
    for t in tlvs {
        let Ok(bytes) = <[u8; 8]>::try_from(t.value) else {
            continue;
        };
        let lane = u64::from_be_bytes(bytes);
        match t.typ {
            x if x == tlv::OPEN => {
                let (tx, rx) = mpsc::unbounded_channel();
                inner.streams.lock().unwrap().insert(lane, tx);
                let s = MuxStream {
                    lane,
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
            x if x == tlv::RESET => {
                inner.streams.lock().unwrap().remove(&lane); // drop → read channel closes → EOF
            }
            _ => {} // PING/PONG/CREDIT reserved (see wire::tlv); flow control is channel-based
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mistilteinn_transport::loopback;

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
        let client_kp = generate_keypair();

        let sp = server_kp.private;
        let srv = tokio::spawn(async move { Session::accept(lb, &sp, b"SID2").await });
        let (client, server_payload) =
            Session::connect(la, &client_kp.private, &server_kp.public, b"UID1")
                .await
                .unwrap();
        let (server, client_payload) = srv.await.unwrap().unwrap();

        assert_eq!(server_payload, b"SID2");
        assert_eq!(client_payload, b"UID1");

        // full stack: Noise handshake → derived root → encrypted mux stream
        let cs = client.open_stream().await.unwrap();
        cs.send(b"secure hello").await.unwrap();
        let mut ss = server.accept_stream().await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"secure hello");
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
}
