//! SFU carrier data path (spec §7): an MT/1 [`Link`] over a WebRTC **DataChannel**.
//!
//! Every SFU carrier — Jitsi, Kontur, and their kin — ultimately moves our opaque MT/1 batches over
//! an SCTP DataChannel negotiated inside a WebRTC `PeerConnection` (the `EndpointMessage` path on a
//! Jitsi bridge). This module is the SFU-**agnostic** half: [`DataChannelLink`] adapts an open
//! [`webrtc::data_channel::DataChannel`] to the [`Link`] trait — `send`/`recv` of whole messages,
//! reporting [`Caps`], and close — driving the channel's poll loop on a background task.
//!
//! The SFU-**specific** half — joining a room and negotiating the `PeerConnection` (Jitsi's
//! XMPP/Jingle/Colibri2 signaling, Kontur's variant, ICE/DTLS to the bridge) — is a separate slice:
//! it needs live servers and real accounts, so it is exercised on-device, not here.
//!
//! The [`p2p`] module provides the simpler sibling: a direct peer-to-peer connector (two
//! `PeerConnection`s exchanging SDP over a pluggable [`Signaling`](p2p::Signaling) channel, with a
//! TCP rendezvous), used to bring up and validate a real WebRTC link between two hosts. Both paths
//! yield a [`DataChannelLink`]. This module is proven in-process by a localhost loopback pair
//! driven through [`p2p::connect`] (see `p2p` tests), which needs no external network.
//!
//! shortcut: stock webrtc-rs DTLS; the ANet-audited BoringSSL (`boring`) swap for exact Kontur/Jitsi
//! cipher/fingerprint interop belongs with the on-device signaling slice, not this data path.

use std::io;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::BytesMut;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};
use tokio::task::JoinHandle;

use mistilteinn_transport::{BandwidthClass, Caps, Error, LatencyClass, Link, Result};
use webrtc::data_channel::{DataChannel, DataChannelEvent};
use webrtc::peer_connection::PeerConnection;

pub mod jitsi;
pub mod kontur;
pub mod names;
pub mod p2p;
pub mod vp8;

/// The SFU relay message cap. A Jitsi `EndpointMessage` and this webrtc build's DataChannel receive
/// path both top out at 16 KiB, so the mux must keep each coalesced batch within it.
pub const SFU_MAX_MESSAGE: usize = 16 * 1024;

/// Builds [`Caps`] for an SFU DataChannel link. `bridge` names the SFU family (e.g. "jitsi",
/// "kontur"). Latency/bandwidth are left `Unknown` — the passive estimator fills them from live
/// traffic; nothing here is assumed.
pub fn sfu_caps(bridge: &str) -> Caps {
    Caps {
        ordered: true, // a default DataChannel is reliable and ordered
        max_message: SFU_MAX_MESSAGE,
        rtt_ms: 0,
        tier: "sfu".to_string(),
        bridge: bridge.to_string(),
        latency: LatencyClass::Unknown,
        bandwidth: BandwidthClass::Unknown,
    }
}

/// An MT/1 [`Link`] over one open WebRTC DataChannel. A background task owns the channel's `poll`
/// loop: it feeds inbound binary messages to `recv` and ends the link on close/error. Dropping the
/// link aborts that task.
pub struct DataChannelLink {
    dc: Arc<dyn DataChannel>,
    rx: AsyncMutex<mpsc::UnboundedReceiver<Vec<u8>>>,
    caps: Caps,
    pump: JoinHandle<()>,
    // Keeps the owning PeerConnection (and its driver) alive for the link's lifetime, when the link
    // created it. `None` when the caller owns the PeerConnection itself.
    _owner: Option<Arc<dyn PeerConnection>>,
}

impl DataChannelLink {
    /// Wraps an already-negotiated DataChannel, waiting for it to open. Returns [`Error::Closed`] if
    /// it closes or errors before opening. The caller must keep the owning `PeerConnection` alive.
    pub async fn new(dc: Arc<dyn DataChannel>, caps: Caps) -> Result<DataChannelLink> {
        Self::build(dc, caps, None).await
    }

    /// Like [`new`](Self::new) but the link takes ownership of `owner` (its `PeerConnection`), so the
    /// caller need not keep it alive.
    pub(crate) async fn new_owned(
        dc: Arc<dyn DataChannel>,
        caps: Caps,
        owner: Arc<dyn PeerConnection>,
    ) -> Result<DataChannelLink> {
        Self::build(dc, caps, Some(owner)).await
    }

    async fn build(
        dc: Arc<dyn DataChannel>,
        caps: Caps,
        owner: Option<Arc<dyn PeerConnection>>,
    ) -> Result<DataChannelLink> {
        let (msg_tx, msg_rx) = mpsc::unbounded_channel();
        let (open_tx, open_rx) = oneshot::channel();
        let pump = tokio::spawn(pump(dc.clone(), msg_tx, open_tx));
        match open_rx.await {
            Ok(true) => Ok(DataChannelLink {
                dc,
                rx: AsyncMutex::new(msg_rx),
                caps,
                pump,
                _owner: owner,
            }),
            _ => {
                pump.abort();
                Err(Error::Closed)
            }
        }
    }
}

impl Drop for DataChannelLink {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

/// Drives one DataChannel's event stream: signal open once, forward inbound binary messages, end on
/// close/error. Text messages are dropped — MT/1 batches are always binary.
async fn pump(
    dc: Arc<dyn DataChannel>,
    msg_tx: mpsc::UnboundedSender<Vec<u8>>,
    open_tx: oneshot::Sender<bool>,
) {
    let mut open_tx = Some(open_tx);
    loop {
        match dc.poll().await {
            Some(DataChannelEvent::OnOpen) => {
                if let Some(t) = open_tx.take() {
                    let _ = t.send(true);
                }
            }
            Some(DataChannelEvent::OnMessage(m)) => {
                if !m.is_string && msg_tx.send(m.data.to_vec()).is_err() {
                    break; // the Link was dropped
                }
            }
            Some(DataChannelEvent::OnClose) | Some(DataChannelEvent::OnError) | None => {
                if let Some(t) = open_tx.take() {
                    let _ = t.send(false); // closed before opening
                }
                break;
            }
            _ => {} // OnBufferedAmountLow and future events
        }
    }
}

#[async_trait]
impl Link for DataChannelLink {
    fn caps(&self) -> Caps {
        self.caps.clone()
    }

    async fn send(&self, msg: &[u8]) -> Result<()> {
        if msg.len() > self.caps.max_message {
            return Err(Error::Io(io::Error::other(
                "message exceeds SFU max_message",
            )));
        }
        let mut b = BytesMut::with_capacity(msg.len());
        b.extend_from_slice(msg);
        self.dc.send(b).await.map_err(|_| Error::Closed)
    }

    async fn recv(&self) -> Result<Vec<u8>> {
        self.rx.lock().await.recv().await.ok_or(Error::Closed)
    }

    async fn close(&self) {
        let _ = self.dc.close().await;
    }
}
