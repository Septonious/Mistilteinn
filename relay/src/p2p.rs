//! Upgrade a live session to a direct peer-to-peer link — the top-priority carrier
//! ([`Direct`](mistilteinn_router::CarrierScope::Direct)) on an open (non-whitelist) network.
//!
//! The P2P transport is the carrier-sfu direct WebRTC DataChannel (ICE hole-punching + ephemeral UDP
//! ports, SCTP/DTLS reliable encrypted streams). This module ties it to a running [`Session`]:
//! [`MuxSignaling`] carries the SDP offer/answer over one stream of that session — so the native SFU
//! carrier relays only signaling, never data — then [`upgrade_to_p2p`] migrates the session onto the
//! direct link (§6.4), keeping the SID and open streams. **STUN only, never TURN**, so the data path
//! can never be relayed through a third party; a symmetric-NAT pair that cannot hole-punch simply
//! fails the upgrade and stays on its native carrier.

use async_trait::async_trait;

use mistilteinn_carrier_sfu::p2p::{connect, PeerRole, Signaling};
use mistilteinn_carrier_sfu::sfu_caps;
use mistilteinn_mux::{MuxStream, Session};
use mistilteinn_transport::{Error, Result};

/// [`Signaling`] over one [`MuxStream`] of the live session: one SDP blob is one mux record (SDP is a
/// few KB, under a carrier message), so the native SFU relays only the offer/answer, never P2P data.
/// The offerer opens the stream; the answerer accepts it.
pub struct MuxSignaling(pub MuxStream);

#[async_trait]
impl Signaling for MuxSignaling {
    async fn send_local(&mut self, sdp: String) -> Result<()> {
        self.0.send(sdp.as_bytes()).await
    }

    async fn recv_remote(&mut self) -> Result<String> {
        let msg = self.0.recv().await.ok_or(Error::Closed)?;
        String::from_utf8(msg).map_err(|_| Error::Closed)
    }
}

/// Upgrades `session` (running over a native SFU carrier) to a **direct** P2P link: exchanges SDP
/// over `signaling` (a stream of that same session), brings up a direct WebRTC DataChannel, then
/// migrates the session onto it (§6.4). `stun` are STUN URLs (empty on a LAN / in tests); **TURN is
/// rejected** so the media path can never be relayed through a third party. On any failure (e.g. a
/// symmetric-NAT pair that cannot hole-punch) the error is returned and the caller leaves the session
/// on its native carrier. Both endpoints call this — one [`PeerRole::Offerer`], one
/// [`PeerRole::Answerer`], as the control plane assigns.
pub async fn upgrade_to_p2p(
    session: &Session,
    role: PeerRole,
    bind_addr: &str,
    stun: &[String],
    signaling: &mut dyn Signaling,
) -> Result<()> {
    if stun.iter().any(|u| {
        let u = u.trim().to_ascii_lowercase();
        u.starts_with("turn:") || u.starts_with("turns:")
    }) {
        // Direct-only guarantee: a TURN server would relay the data path through a third party.
        return Err(Error::Io(std::io::Error::other(
            "p2p is direct-only: TURN relay servers are not allowed",
        )));
    }
    let link = connect(role, bind_addr, stun, sfu_caps("p2p"), signaling).await?;
    session.migrate(Box::new(link)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use mistilteinn_mux::Role;
    use mistilteinn_transport::loopback;

    // A live session over a loopback "SFU" link upgrades to a real direct WebRTC DataChannel
    // (signalled over the session itself), then the session's app stream keeps flowing on the direct
    // link — proving the SFU carried only signaling and the data path moved off it.
    #[tokio::test]
    async fn upgrade_live_session_to_p2p() {
        let (la, lb) = loopback::pair();
        let root = [11u8; 32];
        let client = Session::new(la, root, Role::Client);
        let server = Session::new(lb, root, Role::Server);

        let app = client.open_stream().await.unwrap();
        app.send(b"pre-upgrade").await.unwrap();
        let mut app_srv = server.accept_stream().await.unwrap();
        assert_eq!(app_srv.recv().await.unwrap(), b"pre-upgrade");

        // Signaling rides a dedicated stream of the same session (opened after the app stream).
        let client_sig = client.open_stream().await.unwrap();
        let server_sig = server.accept_stream().await.unwrap();

        let srv = tokio::spawn(async move {
            let mut sig = MuxSignaling(server_sig);
            upgrade_to_p2p(&server, PeerRole::Answerer, "127.0.0.1:0", &[], &mut sig)
                .await
                .unwrap();
            server // keep the session alive
        });
        let mut sig = MuxSignaling(client_sig);
        upgrade_to_p2p(&client, PeerRole::Offerer, "127.0.0.1:0", &[], &mut sig)
            .await
            .unwrap();
        let _server = srv.await.unwrap();

        // Same app stream, now over the direct P2P link.
        app.send(b"post-upgrade over p2p").await.unwrap();
        assert_eq!(app_srv.recv().await.unwrap(), b"post-upgrade over p2p");
        let _client = client;
    }

    // The direct-only guarantee: a TURN URL is refused before any connection is attempted.
    #[tokio::test]
    async fn turn_servers_are_rejected() {
        let (c, _s) = loopback::pair();
        let session = Session::new(c, [0u8; 32], Role::Client);
        let stream = session.open_stream().await.unwrap();
        let mut sig = MuxSignaling(stream);
        let turn = vec!["turn:relay.example.com:3478".to_string()];
        assert!(
            upgrade_to_p2p(&session, PeerRole::Offerer, "127.0.0.1:0", &turn, &mut sig)
                .await
                .is_err()
        );
    }
}
