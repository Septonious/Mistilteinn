//! VP8 data plane for the Kontur/Jitsi carrier (spec §7, hybrid mode).
//!
//! Bulk MT/1 batches ride a **VP8 video track**: each RTP packet is shaped as a standalone VP8
//! keyframe (so the bridge forwards it — it drops interframes after a loss, and an all-keyframe
//! stream has no GOP dependency, so each chunk survives loss independently) carrying a slice of a
//! reliable byte stream. The **reliable DataChannel** carries control and doubles as the retransmit
//! path: the receiver cumulatively acks delivered bytes (flow control) and lists any gaps; the
//! sender resends those slices over the DataChannel, which is ordered and lossless. So there is no
//! second ARQ over the lossy video — a lost video packet costs one DataChannel round trip.
//!
//! This is still a NAK-ARQ; only the repair leg moved to the reliable side. The sequencing is the
//! part that must be exact — out-of-order arrival (normal on VP8 even without loss), dedup (a chunk
//! can arrive late on video *and* as a retransmit), and in-order delivery to the mux — so it lives
//! in the pure, unit-tested [`Reasm`].
//!
//! Structural limit: the repair leg (DataChannel, ~5.5 Mbit/s) is far narrower than the bulk leg
//! (VP8, BWE-opened). Retransmit volume ≈ loss% × VP8 rate, and it all funnels through the repair
//! leg; if that exceeds the DataChannel the reorder buffer stalls and throughput collapses. So the
//! sender is **paced** ([`TARGET_BPS`]) to keep loss% × rate well under the repair leg, the plane
//! **measures** its own loss and retransmit volume (logged), and on a lossy path the VP8 rate is
//! capped rather than pushed. In-band (video-side) repair is the fix for genuinely lossy links, but
//! it is deliberately not built until this scheme's measured loss says it is needed.
//!
//! shortcut: DataChannel retransmit, not a video ARQ — correct while loss% × rate < repair capacity;
//! above that, cap [`TARGET_BPS`] or add in-band repair.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use rtc::rtp;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex};
use tokio::time::{interval, Instant};
use webrtc::data_channel::DataChannel;
use webrtc::media_stream::track_local::static_rtp::TrackLocalStaticRTP;

use mistilteinn_transport::{Caps, Error, Link, Result};

use crate::jitsi::Closer;
use crate::p2p::wrtc_err;
use crate::sfu_caps;

/// Data bytes per RTP packet. With the keyframe prefix (11), the sequence (8), the RTP header (12)
/// and the SRTP auth tag (10), the UDP payload is `CHUNK + 41` ≈ 1201 bytes, under a 1280-byte
/// cellular path MTU (plus IP/UDP 28 = 1229), so packets never fragment. Bigger packets = more
/// throughput at the same packet rate, which is our sender's bottleneck.
const CHUNK: usize = 1160;
/// Largest batch the mux may hand us: it is split across packets, so the only cap is flow control.
pub const VP8_MAX_MESSAGE: usize = 256 * 1024;
/// Unacknowledged stream bytes allowed in flight: large enough that one round trip does not cap the
/// rate (1 MiB / ~70 ms ≈ 115 Mbit/s, well above the pacing target), small enough to bound a loss
/// burst. `KONTUR_VP8_WINDOW` (KiB) overrides it. Below ~1 MiB the window, not pacing, is the limit.
const WINDOW_DEFAULT: u64 = 1024 * 1024;
/// The receiver acks at least this often so the sender's window rarely closes.
const ACK_EVERY: u64 = 48 * 1024;
const ACK_IDLE: Duration = Duration::from_millis(200);
/// A gap this old (still unfilled) is re-requested over the DataChannel.
const NEED_RETRY: Duration = Duration::from_millis(80);
/// When idle, a keyframe this often keeps the bridge forwarding our track.
const KEEPALIVE: Duration = Duration::from_millis(100);
/// Target send rate; pacing holds the video just under it so loss and RTT stay flat, and it bounds
/// the retransmit volume on a lossy path: at this rate the repair leg (DataChannel, ~5.5 Mbit/s)
/// does not saturate until loss exceeds ~25%. A clean 2–4x over the DataChannel on a good path;
/// measured ceiling is higher (the bridge's BWE opens under the all-keyframe stream). Not peak rate.
/// Raise/lower with `KONTUR_VP8_BPS` once a path's loss is measured.
const TARGET_BPS: u64 = 20_000_000;

/// `0x10` VP8 payload descriptor (S=1, no extensions) + a 16x16 keyframe header (frame tag, the
/// `9d 01 2a` start code, 16x16 dimensions). Every data packet starts with this so the bridge reads
/// it as a forwardable keyframe; our sequence and data follow.
const PREFIX: [u8; 11] = [
    0x10, 0x10, 0x02, 0x00, 0x9d, 0x01, 0x2a, 0x10, 0x00, 0x10, 0x00,
];
/// The VP8 start code, searched for on receive so we survive any descriptor rewrite by the bridge.
const START_CODE: [u8; 3] = [0x9d, 0x01, 0x2a];
/// Sequence sentinel for an idle keyframe the receiver ignores.
const KEEPALIVE_SEQ: u64 = u64::MAX;

/// Hard ceiling on the VP8 send rate: a tunnel room must never behave like a bulk uplink, and the
/// measured sender tops out well below this anyway. Even an env override is clamped to it.
const MAX_BPS: u64 = 100_000_000;

fn target_bps() -> u64 {
    std::env::var("KONTUR_VP8_BPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(TARGET_BPS)
        .min(MAX_BPS)
}

fn window() -> u64 {
    std::env::var("KONTUR_VP8_WINDOW")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(|kib| kib * 1024)
        .unwrap_or(WINDOW_DEFAULT)
}

/// Builds one packet payload: the keyframe prefix, the 64-bit sequence, then the data slice.
fn pack(seq: u64, data: &[u8]) -> Vec<u8> {
    let mut p = Vec::with_capacity(PREFIX.len() + 8 + data.len());
    p.extend_from_slice(&PREFIX);
    p.extend_from_slice(&seq.to_be_bytes());
    p.extend_from_slice(data);
    p
}

/// Recovers `(seq, data)` from a received payload, locating our header by the VP8 start code so a
/// rewritten payload descriptor does not matter. `None` if it is not one of our packets.
fn unpack(payload: &[u8]) -> Option<(u64, &[u8])> {
    let at = payload
        .windows(START_CODE.len())
        .position(|w| w == START_CODE)?;
    // start code (3) + 16x16 dimensions (4) = 7 bytes, then the sequence, then data.
    let seq_at = at + 7;
    let data_at = seq_at + 8;
    if payload.len() < data_at {
        return None;
    }
    let seq = u64::from_be_bytes(payload[seq_at..data_at].try_into().ok()?);
    Some((seq, &payload[data_at..]))
}

/// Reassembles the in-order byte stream from sequenced packets and splits it back into whole
/// length-prefixed batches. Pure and synchronous, so the ordering logic is unit-tested offline.
struct Reasm {
    /// Next sequence to deliver into the stream.
    next: u64,
    /// Received-but-not-yet-contiguous packets.
    buf: BTreeMap<u64, Vec<u8>>,
    /// Delivered stream bytes not yet split into a whole batch.
    stream: Vec<u8>,
    /// Total stream bytes delivered (what the sender's flow control is acked against).
    delivered: u64,
    /// Packets accepted, and duplicates dropped — for the loss/repair log.
    accepted: u64,
    dups: u64,
}

impl Reasm {
    fn new() -> Reasm {
        Reasm {
            next: 0,
            buf: BTreeMap::new(),
            stream: Vec::new(),
            delivered: 0,
            accepted: 0,
            dups: 0,
        }
    }

    /// Accepts one packet; returns any whole batches it completes. Duplicates and already-delivered
    /// sequences are ignored.
    fn push(&mut self, seq: u64, data: &[u8]) -> Vec<Vec<u8>> {
        if seq < self.next || self.buf.contains_key(&seq) {
            self.dups += 1;
            return Vec::new();
        }
        self.accepted += 1;
        self.buf.insert(seq, data.to_vec());
        while let Some(chunk) = self.buf.remove(&self.next) {
            self.delivered += chunk.len() as u64;
            self.stream.extend_from_slice(&chunk);
            self.next += 1;
        }
        self.deframe()
    }

    /// Splits as many `[u32 len][payload]` batches off the front of the stream as are complete.
    fn deframe(&mut self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let mut pos = 0;
        loop {
            if self.stream.len() < pos + 4 {
                break;
            }
            let len = u32::from_be_bytes(self.stream[pos..pos + 4].try_into().unwrap()) as usize;
            if self.stream.len() < pos + 4 + len {
                break;
            }
            out.push(self.stream[pos + 4..pos + 4 + len].to_vec());
            pos += 4 + len;
        }
        if pos > 0 {
            self.stream.drain(..pos);
        }
        out
    }

    /// Sequences missing before the highest one buffered — the gaps to ask the sender to resend.
    fn missing(&self) -> Vec<u64> {
        let Some(&top) = self.buf.keys().next_back() else {
            return Vec::new();
        };
        (self.next..top)
            .filter(|s| !self.buf.contains_key(s))
            .collect()
    }
}

/// Length-prefixes a batch for the stream.
fn frame(msg: &[u8]) -> Vec<u8> {
    let mut f = Vec::with_capacity(4 + msg.len());
    f.extend_from_slice(&(msg.len() as u32).to_be_bytes());
    f.extend_from_slice(msg);
    f
}

/// An MT/1 [`Link`] whose bulk rides a VP8 track, with control on the DataChannel. Built by
/// [`start`]; `send` pushes framed bytes to the sender task, `recv` pulls reassembled batches.
pub struct Vp8Link {
    out_tx: mpsc::UnboundedSender<Vec<u8>>,
    window: u64,
    /// Stream bytes handed to the sender, and the peer's acked count, for flow control.
    sent: AsyncMutex<u64>,
    acked: watch::Receiver<u64>,
    rx: AsyncMutex<mpsc::UnboundedReceiver<Vec<u8>>>,
    /// Dropping the link notifies the driver to leave the room.
    _closer: Closer,
}

#[async_trait]
impl Link for Vp8Link {
    fn caps(&self) -> Caps {
        Caps {
            max_message: VP8_MAX_MESSAGE,
            ..sfu_caps("kontur-vp8")
        }
    }

    async fn send(&self, msg: &[u8]) -> Result<()> {
        if msg.len() > VP8_MAX_MESSAGE {
            return Err(wrtc_err("message exceeds VP8 max_message"));
        }
        let framed = frame(msg);
        let mut sent = self.sent.lock().await;
        let need = (*sent + framed.len() as u64).saturating_sub(self.window);
        self.acked
            .clone()
            .wait_for(|a| *a >= need)
            .await
            .map_err(|_| Error::Closed)?;
        *sent += framed.len() as u64;
        self.out_tx.send(framed).map_err(|_| Error::Closed)
    }

    async fn recv(&self) -> Result<Vec<u8>> {
        self.rx.lock().await.recv().await.ok_or(Error::Closed)
    }

    async fn close(&self) {
        // Dropping out_tx stops the sender; the driver tears down the room.
    }
}

/// VP8 control off the DataChannel, parsed by the driver and routed by this plane: `Ack`/`Need` to
/// the sender, `Rx` (a resent slice) to the receiver.
pub enum Ctrl {
    /// Cumulative stream bytes the peer has delivered (flow control).
    Ack(u64),
    /// Sequences the peer is missing; resend them over the DataChannel.
    Need(Vec<u64>),
    /// A resent slice: sequence and its data.
    Rx(u64, Vec<u8>),
}

/// Parses a VP8 control payload (the `msgPayload` of an `EndpointMessage`). `None` if not ours.
pub fn parse_ctrl(p: &Value) -> Option<Ctrl> {
    match p["t"].as_str()? {
        "vack" => Some(Ctrl::Ack(p["a"].as_u64()?)),
        "vneed" => Some(Ctrl::Need(
            p["s"].as_array()?.iter().filter_map(Value::as_u64).collect(),
        )),
        "vrx" => Some(Ctrl::Rx(p["q"].as_u64()?, B64.decode(p["d"].as_str()?).ok()?)),
        _ => None,
    }
}

fn envelope(to: &str, payload: Value) -> String {
    json!({"colibriClass": "EndpointMessage", "to": to, "msgPayload": payload}).to_string()
}

/// A VP8 control message (`vack`/`vneed`/`vrx`) off the DataChannel from `peer`; `None` otherwise.
pub fn unwrap_ctrl(raw: &[u8], peer: &str) -> Option<Ctrl> {
    let v: Value = serde_json::from_slice(raw).ok()?;
    if v["colibriClass"] != "EndpointMessage" || v["from"] != peer {
        return None;
    }
    parse_ctrl(&v["msgPayload"])
}

/// The control inlets the driver feeds from the DataChannel: `Ack`/`Need` to the sender, retransmits
/// (`Rx`) to the receiver.
pub struct Ctrls {
    pub to_sender: mpsc::UnboundedSender<Ctrl>,
    pub to_receiver: mpsc::UnboundedSender<(u64, Vec<u8>)>,
}

/// Starts the VP8 data plane. `rtp_rx` carries the peer's forwarded RTP (fed by `on_track`);
/// `closer` is owned by the returned link so dropping it tears the room down. Returns the link and
/// the [`Ctrls`] the driver routes DataChannel control into. The tasks run until their inlets close.
pub fn start(
    track: Arc<TrackLocalStaticRTP>,
    dc: Arc<dyn DataChannel>,
    peer: String,
    ssrc: u32,
    pt: u8,
    rtp_rx: mpsc::UnboundedReceiver<rtp::Packet>,
    closer: Closer,
) -> (Vp8Link, Ctrls) {
    let (out_tx, out_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (msg_tx, msg_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (acked_tx, acked_rx) = watch::channel(0u64);
    let (sender_tx, sender_rx) = mpsc::unbounded_channel::<Ctrl>();
    let (receiver_tx, receiver_rx) = mpsc::unbounded_channel::<(u64, Vec<u8>)>();

    tokio::spawn(sender(track, dc.clone(), peer.clone(), ssrc, pt, out_rx, sender_rx, acked_tx));
    tokio::spawn(receiver(dc, peer, msg_tx, rtp_rx, receiver_rx));

    (
        Vp8Link {
            out_tx,
            window: window(),
            sent: AsyncMutex::new(0),
            acked: acked_rx,
            rx: AsyncMutex::new(msg_rx),
            _closer: closer,
        },
        Ctrls {
            to_sender: sender_tx,
            to_receiver: receiver_tx,
        },
    )
}

/// Cuts the outbound stream into sequenced keyframe packets, paces them under the target rate,
/// caches recent slices for retransmit, opens the window on acks, and resends on needs.
#[allow(clippy::too_many_arguments)]
async fn sender(
    track: Arc<TrackLocalStaticRTP>,
    dc: Arc<dyn DataChannel>,
    peer: String,
    ssrc: u32,
    pt: u8,
    mut out_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    mut ctrl_rx: mpsc::UnboundedReceiver<Ctrl>,
    acked_tx: watch::Sender<u64>,
) {
    let target = target_bps();
    let mut seq = 0u64;
    let mut rtp_seq = rand::random::<u16>();
    let mut ts = rand::random::<u32>();
    let mut cache: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let mut pending: Vec<u8> = Vec::new();
    let mut keepalive = interval(KEEPALIVE);
    let mut pace = Instant::now();
    let mut repaired_bytes = 0u64; // retransmit volume, for the loss log
    let mut sent_bytes = 0u64;
    let started = Instant::now();

    let mut emit = |payload: Vec<u8>, rtp_seq: &mut u16, ts: &mut u32| {
        let pkt = rtp::Packet {
            header: rtp::header::Header {
                version: 2,
                payload_type: pt,
                sequence_number: *rtp_seq,
                timestamp: *ts,
                ssrc,
                marker: true,
                ..Default::default()
            },
            payload: payload.into(),
        };
        *rtp_seq = rtp_seq.wrapping_add(1);
        *ts = ts.wrapping_add(3600);
        pkt
    };

    loop {
        // Drain control without blocking: acks open the window, needs trigger resends.
        while let Ok(c) = ctrl_rx.try_recv() {
            match c {
                Ctrl::Ack(a) => {
                    acked_tx.send_if_modified(|v| {
                        let newer = a > *v;
                        *v = (*v).max(a);
                        newer
                    });
                }
                Ctrl::Need(seqs) => {
                    for s in seqs {
                        if let Some(data) = cache.get(&s) {
                            repaired_bytes += data.len() as u64;
                            let m = json!({"t":"vrx","q":s,"d":B64.encode(data)});
                            let _ = dc.send_text(&envelope(&peer, m)).await;
                        }
                    }
                    log::info!("vp8 sender: repaired {repaired_bytes} bytes over the DataChannel");
                }
                Ctrl::Rx(..) => {}
            }
        }

        if pending.len() < CHUNK {
            let got = if pending.is_empty() {
                tokio::select! {
                    m = out_rx.recv() => m,
                    c = ctrl_rx.recv() => {
                        match c {
                            Some(Ctrl::Ack(a)) => { acked_tx.send_if_modified(|v| { let n = a > *v; *v = (*v).max(a); n }); }
                            Some(Ctrl::Need(seqs)) => for s in seqs {
                                if let Some(d) = cache.get(&s) {
                                    repaired_bytes += d.len() as u64;
                                    let _ = dc.send_text(&envelope(&peer, json!({"t":"vrx","q":s,"d":B64.encode(d)}))).await;
                                }
                            },
                            _ => {}
                        }
                        continue;
                    }
                    _ = keepalive.tick() => {
                        let p = emit(pack(KEEPALIVE_SEQ, &[]), &mut rtp_seq, &mut ts);
                        let _ = track.write_rtp_with_extensions(p, &[]).await;
                        continue;
                    }
                }
            } else {
                out_rx.try_recv().ok()
            };
            match got {
                Some(bytes) => pending.extend_from_slice(&bytes),
                None if pending.is_empty() => return, // link dropped
                None => {}
            }
        }

        let take = pending.len().min(CHUNK);
        let data: Vec<u8> = pending.drain(..take).collect();
        cache.insert(seq, data.clone());
        // Keep roughly two windows of history for repair; drop the oldest beyond that.
        while cache.len() > (window() as usize / CHUNK) * 2 {
            let old = *cache.keys().next().unwrap();
            cache.remove(&old);
        }
        let pkt = emit(pack(seq, &data), &mut rtp_seq, &mut ts);
        if track.write_rtp_with_extensions(pkt, &[]).await.is_err() {
            return;
        }
        sent_bytes += take as u64;
        if seq % 2000 == 0 && seq > 0 {
            let mbps = sent_bytes as f64 * 8.0 / 1e6 / started.elapsed().as_secs_f64();
            log::info!(
                "vp8 sender: {seq} packets, {mbps:.1} Mbit/s sent, {repaired_bytes} repair bytes"
            );
        }
        seq += 1;
        keepalive.reset();

        // Pace to the target rate, but sleep only once the lead reaches a few ms: a sub-ms sleep
        // rounds up to tokio's ~1ms timer granularity, which would cap the packet rate far below
        // the sender's real throughput. Accumulate the debt and sleep it in one go instead.
        let bits = (PREFIX.len() + 8 + take) as u64 * 8;
        pace += Duration::from_secs_f64(bits as f64 / target as f64);
        match pace.checked_duration_since(Instant::now()) {
            Some(d) if d >= Duration::from_millis(4) => tokio::time::sleep(d).await,
            Some(_) => {}                  // small lead: keep sending, no sub-ms sleep
            None => pace = Instant::now(), // fell behind; do not bank credit
        }
    }
}

/// Reassembles the stream from inbound RTP and DataChannel retransmits, delivers whole batches to
/// the mux, and acks / requests gaps over the DataChannel.
async fn receiver(
    dc: Arc<dyn DataChannel>,
    peer: String,
    msg_tx: mpsc::UnboundedSender<Vec<u8>>,
    mut rtp_rx: mpsc::UnboundedReceiver<rtp::Packet>,
    mut rx_rx: mpsc::UnboundedReceiver<(u64, Vec<u8>)>,
) {
    let mut reasm = Reasm::new();
    let mut acked = 0u64;
    let mut ack_idle = interval(ACK_IDLE);
    let mut need_retry = interval(NEED_RETRY);

    loop {
        let msgs = tokio::select! {
            pkt = rtp_rx.recv() => match pkt {
                Some(pkt) => match unpack(&pkt.payload) {
                    Some((KEEPALIVE_SEQ, _)) | None => continue,
                    Some((seq, data)) => reasm.push(seq, data),
                },
                None => return,
            },
            rx = rx_rx.recv() => match rx {
                Some((seq, data)) => reasm.push(seq, &data),
                None => return,
            },
            _ = ack_idle.tick() => {
                if reasm.delivered > acked {
                    acked = reasm.delivered;
                    let _ = dc.send_text(&envelope(&peer, json!({"t":"vack","a":acked}))).await;
                }
                continue;
            }
            _ = need_retry.tick() => {
                let miss = reasm.missing();
                if !miss.is_empty() {
                    log::info!(
                        "vp8 receiver: {} gaps, {} accepted, {} dups",
                        miss.len(), reasm.accepted, reasm.dups
                    );
                    let _ = dc.send_text(&envelope(&peer, json!({"t":"vneed","s":miss}))).await;
                }
                continue;
            }
        };
        for m in msgs {
            if msg_tx.send(m).is_err() {
                return; // link dropped
            }
        }
        if reasm.delivered - acked >= ACK_EVERY {
            acked = reasm.delivered;
            let _ = dc.send_text(&envelope(&peer, json!({"t":"vack","a":acked}))).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packet_roundtrips_through_a_rewritten_descriptor() {
        let p = pack(0x0102030405060708, b"hello");
        let (seq, data) = unpack(&p).unwrap();
        assert_eq!(seq, 0x0102030405060708);
        assert_eq!(data, b"hello");
        // The bridge may rewrite the leading descriptor byte(s); we still locate the start code.
        let mut rewritten = p.clone();
        rewritten[0] = 0x90;
        assert_eq!(unpack(&rewritten).unwrap().0, 0x0102030405060708);
        assert!(unpack(b"not a vp8 packet").is_none());
        // A keyframe payload with no data after the sequence parses as an empty slice.
        assert_eq!(unpack(&pack(KEEPALIVE_SEQ, &[])).unwrap(), (KEEPALIVE_SEQ, &[][..]));
    }

    #[test]
    fn reassembles_in_order_and_deframes_batches() {
        let mut r = Reasm::new();
        // Two batches "AB" and "CDE" split across three packets at CHUNK boundaries.
        let stream = [frame(b"AB"), frame(b"CDE")].concat();
        assert_eq!(r.push(0, &stream[..4]), Vec::<Vec<u8>>::new());
        let mut out = r.push(1, &stream[4..7]);
        out.extend(r.push(2, &stream[7..]));
        assert_eq!(out, vec![b"AB".to_vec(), b"CDE".to_vec()]);
        assert_eq!(r.delivered, stream.len() as u64);
    }

    #[test]
    fn buffers_out_of_order_and_reports_the_gap() {
        let mut r = Reasm::new();
        let stream = frame(b"hello world"); // 4 + 11 = 15 bytes, 2 packets
        let (a, b) = stream.split_at(8);
        // Packet 1 arrives before 0: nothing delivers, the gap is seq 0.
        assert!(r.push(1, b).is_empty());
        assert_eq!(r.missing(), vec![0]);
        // Packet 0 (the retransmit) fills it; the whole batch comes out.
        assert_eq!(r.push(0, a), vec![b"hello world".to_vec()]);
        assert!(r.missing().is_empty());
        // A duplicate of an already-delivered sequence is ignored (dedup video vs. retransmit).
        assert!(r.push(0, a).is_empty());
        assert_eq!(r.dups, 1);
    }
}
