//! Direct peer-to-peer WebRTC carrier: bring up a [`DataChannelLink`] between two hosts with **no
//! SFU in the data path** — the highest-priority transport on an open (non-whitelist) network, where
//! a direct client↔server path is fastest (router [`Direct`](mistilteinn_router::CarrierScope::Direct)).
//!
//! The data path is **direct and never relayed**: ICE uses **STUN only, never TURN**
//! (the relay crate's `upgrade_to_p2p` rejects TURN URLs), so the chosen candidate pair is host/srflx
//! (hole-punched) — a `relay` candidate can never form. A native SFU carrier (Kontur/Jitsi) is used
//! **only to exchange the SDP offer/answer** (the relay crate's `MuxSignaling` rides one session stream),
//! then the session migrates onto the direct link (§6.4), keeping the SID and open streams; the SFU
//! carries no P2P data. Symmetric-NAT pairs that cannot hole-punch simply fail the upgrade and stay
//! on their native carrier — never silently relayed.
//!
//! Both peers build a `PeerConnection`, exchange a full (non-trickle) SDP offer/answer over a
//! pluggable [`Signaling`] channel, and open one reliable/ordered DataChannel. [`TcpSignaling`] is a
//! minimal rendezvous for two hosts you control; the relay crate's `MuxSignaling` rides the session.
//!
//! shortcut: non-trickle ICE (gather fully, then exchange) — simplest and fine between two hosts you
//! control; add trickle if gathering latency ever matters. shortcut: `TcpSignaling` is a plaintext
//! rendezvous for your own hosts; the SDP it carries is not secret, but run it over a trusted path.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Notify};

use mistilteinn_transport::{Caps, Error, Result};
use rtc::rtp;
use webrtc::data_channel::DataChannel;
use webrtc::media_stream::track_remote::{TrackRemote, TrackRemoteEvent};
use webrtc::peer_connection::{
    PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler, RTCConfiguration,
    RTCConfigurationBuilder, RTCIceConnectionState, RTCIceGatheringState, RTCIceServer,
    RTCPeerConnectionState, RTCSessionDescription,
};

use crate::DataChannelLink;

/// Which side of the negotiation this peer plays. The offerer creates the DataChannel; the answerer
/// receives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerRole {
    Offerer,
    Answerer,
}

/// Exchanges one SDP each way with the remote peer. `connect` calls these in the order its
/// [`PeerRole`] requires (offerer sends then receives; answerer receives then sends).
#[async_trait]
pub trait Signaling: Send {
    /// Deliver this peer's local SDP to the remote.
    async fn send_local(&mut self, sdp: String) -> Result<()>;
    /// Receive the remote peer's SDP.
    async fn recv_remote(&mut self) -> Result<String>;
}

pub(crate) fn wrtc_err<E: std::fmt::Display>(e: E) -> Error {
    Error::Io(std::io::Error::other(e.to_string()))
}

pub(crate) struct ConnHandler {
    pub(crate) gathered: Arc<Notify>,
    pub(crate) dc_tx: mpsc::UnboundedSender<Arc<dyn DataChannel>>,
    /// Set in VP8 mode: where the peer's forwarded RTP packets go (the data plane's receiver).
    pub(crate) rtp_tx: Option<mpsc::UnboundedSender<rtp::Packet>>,
}

#[async_trait]
impl PeerConnectionEventHandler for ConnHandler {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            self.gathered.notify_one();
        }
    }
    async fn on_ice_connection_state_change(&self, state: RTCIceConnectionState) {
        log::info!("ICE {state:?}");
    }
    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        log::info!("peer connection {state:?}");
    }
    async fn on_track(&self, track: Arc<dyn TrackRemote>) {
        log::info!("remote track opened");
        let Some(rtp_tx) = self.rtp_tx.clone() else {
            return; // not in VP8 mode (p2p / DataChannel)
        };
        tokio::spawn(async move {
            while let Some(event) = track.poll().await {
                if let TrackRemoteEvent::OnRtpPacket(p) = event {
                    if rtp_tx.send(p).is_err() {
                        return; // the plane's receiver went away
                    }
                }
            }
        });
    }
    async fn on_data_channel(&self, dc: Arc<dyn DataChannel>) {
        log::info!("data channel announced by the remote");
        let _ = self.dc_tx.send(dc);
    }
}

pub(crate) fn configuration(ice_servers: &[String]) -> RTCConfiguration {
    let builder = RTCConfigurationBuilder::new();
    if ice_servers.is_empty() {
        builder.build()
    } else {
        builder
            .with_ice_servers(vec![RTCIceServer {
                urls: ice_servers.to_vec(),
                ..Default::default()
            }])
            .build()
    }
}

/// Establishes a direct peer-to-peer [`DataChannelLink`].
///
/// `bind_addr` is the local UDP bind for ICE (e.g. `"0.0.0.0:0"` on a server, `"127.0.0.1:0"` in a
/// test). `ice_servers` are STUN/TURN URLs (empty for hosts with public addresses / on a LAN). The
/// returned link owns its `PeerConnection`, so the caller need not keep anything else alive.
pub async fn connect(
    role: PeerRole,
    bind_addr: &str,
    ice_servers: &[String],
    caps: Caps,
    sig: &mut dyn Signaling,
) -> Result<DataChannelLink> {
    let gathered = Arc::new(Notify::new());
    let (dc_tx, mut dc_rx) = mpsc::unbounded_channel();
    let handler = Arc::new(ConnHandler {
        gathered: gathered.clone(),
        dc_tx,
        rtp_tx: None,
    });
    let pc = PeerConnectionBuilder::new()
        .with_configuration(configuration(ice_servers))
        .with_handler(handler)
        .with_udp_addrs(vec![bind_addr.to_string()])
        .build()
        .await
        .map_err(wrtc_err)?;

    // Gather ICE fully, then hand the complete SDP to the peer (non-trickle).
    let dc = match role {
        PeerRole::Offerer => {
            let dc = pc
                .create_data_channel("mt1", None)
                .await
                .map_err(wrtc_err)?;
            let offer = pc.create_offer(None).await.map_err(wrtc_err)?;
            pc.set_local_description(offer).await.map_err(wrtc_err)?;
            gathered.notified().await;
            let local = pc.local_description().await.ok_or(Error::Closed)?;
            sig.send_local(local.sdp).await?;
            let remote = sig.recv_remote().await?;
            let answer = RTCSessionDescription::answer(remote).map_err(wrtc_err)?;
            pc.set_remote_description(answer).await.map_err(wrtc_err)?;
            dc
        }
        PeerRole::Answerer => {
            let remote = sig.recv_remote().await?;
            let offer = RTCSessionDescription::offer(remote).map_err(wrtc_err)?;
            pc.set_remote_description(offer).await.map_err(wrtc_err)?;
            let answer = pc.create_answer(None).await.map_err(wrtc_err)?;
            pc.set_local_description(answer).await.map_err(wrtc_err)?;
            gathered.notified().await;
            let local = pc.local_description().await.ok_or(Error::Closed)?;
            sig.send_local(local.sdp).await?;
            dc_rx.recv().await.ok_or(Error::Closed)?
        }
    };

    let owner: Arc<dyn PeerConnection> = Arc::new(pc);
    DataChannelLink::new_owned(dc, caps, owner).await
}

/// A minimal SDP rendezvous over one TCP connection: each side writes its SDP as a 4-byte big-endian
/// length followed by the UTF-8 bytes. Pair one [`accept`](Self::accept) with one
/// [`dial`](Self::dial).
pub struct TcpSignaling {
    stream: TcpStream,
}

/// Cap on a single SDP blob, guarding against a bogus length prefix.
const MAX_SDP: usize = 1 << 20;

impl TcpSignaling {
    /// Connects to a listening peer's rendezvous address.
    pub async fn dial(addr: &str) -> Result<TcpSignaling> {
        let stream = TcpStream::connect(addr).await.map_err(Error::Io)?;
        Ok(TcpSignaling { stream })
    }

    /// Accepts one incoming rendezvous connection from `listener`.
    pub async fn accept(listener: &TcpListener) -> Result<TcpSignaling> {
        let (stream, _) = listener.accept().await.map_err(Error::Io)?;
        Ok(TcpSignaling { stream })
    }
}

#[async_trait]
impl Signaling for TcpSignaling {
    async fn send_local(&mut self, sdp: String) -> Result<()> {
        let bytes = sdp.into_bytes();
        let len = u32::try_from(bytes.len()).map_err(|_| Error::Closed)?;
        self.stream
            .write_all(&len.to_be_bytes())
            .await
            .map_err(Error::Io)?;
        self.stream.write_all(&bytes).await.map_err(Error::Io)?;
        self.stream.flush().await.map_err(Error::Io)?;
        Ok(())
    }

    async fn recv_remote(&mut self) -> Result<String> {
        let mut len_buf = [0u8; 4];
        self.stream
            .read_exact(&mut len_buf)
            .await
            .map_err(Error::Io)?;
        let n = u32::from_be_bytes(len_buf) as usize;
        if n > MAX_SDP {
            return Err(Error::Closed);
        }
        let mut buf = vec![0u8; n];
        self.stream.read_exact(&mut buf).await.map_err(Error::Io)?;
        String::from_utf8(buf).map_err(|_| Error::Closed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{sfu_caps, SFU_MAX_MESSAGE};
    use mistilteinn_transport::Link;

    // Two real PeerConnections on loopback, negotiated through connect() and TcpSignaling over a
    // 127.0.0.1 rendezvous: a genuine DTLS/SCTP DataChannel with no SFU or external network.
    #[tokio::test]
    async fn p2p_over_tcp_signaling_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rendezvous = listener.local_addr().unwrap().to_string();

        let answerer = tokio::spawn(async move {
            let mut sig = TcpSignaling::accept(&listener).await.unwrap();
            connect(
                PeerRole::Answerer,
                "127.0.0.1:0",
                &[],
                sfu_caps("p2p"),
                &mut sig,
            )
            .await
        });

        let mut sig = TcpSignaling::dial(&rendezvous).await.unwrap();
        let link_o = connect(
            PeerRole::Offerer,
            "127.0.0.1:0",
            &[],
            sfu_caps("p2p"),
            &mut sig,
        )
        .await
        .unwrap();
        let link_a = answerer.await.unwrap().unwrap();

        // Data flows both ways over the real link.
        link_o.send(b"\x01p2p is up").await.unwrap();
        assert_eq!(link_a.recv().await.unwrap(), b"\x01p2p is up");
        link_a.send(b"\x01and back").await.unwrap();
        assert_eq!(link_o.recv().await.unwrap(), b"\x01and back");

        // Oversized sends are refused.
        assert!(link_o.send(&vec![0u8; SFU_MAX_MESSAGE + 1]).await.is_err());

        // Closing one side ends the other's recv.
        link_o.close().await;
        assert!(link_a.recv().await.is_err());
    }

    #[tokio::test]
    async fn tcp_signaling_exchanges_sdp() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let srv = tokio::spawn(async move {
            let mut s = TcpSignaling::accept(&listener).await.unwrap();
            let got = s.recv_remote().await.unwrap();
            s.send_local(format!("answer-to:{got}")).await.unwrap();
        });
        let mut c = TcpSignaling::dial(&addr).await.unwrap();
        c.send_local("my-offer".to_string()).await.unwrap();
        assert_eq!(c.recv_remote().await.unwrap(), "answer-to:my-offer");
        srv.await.unwrap();
    }
}
