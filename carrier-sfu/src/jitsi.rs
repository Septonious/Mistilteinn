//! Jitsi carrier (spec §7): joins one Jitsi room anonymously and relays MT/1 batches to the other
//! occupant through the room's bridge.
//!
//! Signaling is what a Jitsi web client does: XMPP over WebSocket, anonymous SASL, a focus
//! `conference` request, MUC presence, then Jingle `session-initiate`/`session-accept`. The bridge
//! opens an SCTP DataChannel; each batch travels on it as a base64 `EndpointMessage` addressed to the
//! peer. Jicofo only starts a session once two occupants are present, so connecting waits for the
//! peer.
//!
//! The bridge silently drops a message whose target has no open channel yet, so both ends exchange
//! `syn`/`ack` before the link is returned, and every batch is numbered so that a later drop closes
//! the link instead of corrupting the stream.
//!
//! shortcut: one peer per room (the first other occupant); use one room per client, or add
//! per-endpoint links when a server must share a room.

use std::net::{IpAddr, SocketAddrV4, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use futures_util::{SinkExt, StreamExt};
use roxmltree::{Document, Node};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex, Notify};
use tokio::time::{interval, sleep, timeout, Instant};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

use mistilteinn_manager::Carrier;
use mistilteinn_router::CarrierDesc;
use mistilteinn_transport::{Caps, Error, Link, Result};
use webrtc::data_channel::{DataChannel, DataChannelEvent};
use webrtc::peer_connection::{PeerConnection, PeerConnectionBuilder, RTCSessionDescription};

use rtc::interceptor::Registry;
use rtc::media_stream::MediaStreamTrack;
use rtc::peer_connection::configuration::interceptor_registry::{
    configure_nack, configure_twcc, register_default_interceptors,
};
use rtc::peer_connection::configuration::media_engine::{MediaEngine, MIME_TYPE_VP8};
use rtc::rtp_transceiver::rtp_sender::{
    RTCRtpCodec, RTCRtpCodecParameters, RTCRtpCodingParameters, RTCRtpEncodingParameters,
    RtpCodecKind,
};
use webrtc::media_stream::track_local::static_rtp::TrackLocalStaticRTP;

use crate::p2p::{configuration, wrtc_err, ConnHandler};
use crate::vp8;
use crate::{sfu_caps, SFU_MAX_MESSAGE};

/// Largest MT/1 batch whose base64 `EndpointMessage` (with up to 256 bytes of envelope) still fits
/// [`SFU_MAX_MESSAGE`].
pub const JITSI_MAX_MESSAGE: usize = (SFU_MAX_MESSAGE - 256) / 4 * 3;

const SEND_BUFFER: usize = 256 * 1024;
const PING_EVERY: Duration = Duration::from_secs(10);
const SIGNALING_DEAD: Duration = Duration::from_secs(30);
const SYN_EVERY: Duration = Duration::from_millis(500);
/// Most unacknowledged payload bytes in flight: the bridge drops messages it cannot queue
/// (first drop seen after 210-330 KB unpaced). 128 KiB measured best; 512 KiB drops again.
const WINDOW: u64 = 128 * 1024;
/// The receiver acknowledges at least this often, so the sender rarely waits on a full window.
const ACK_EVERY: u64 = 32 * 1024;
/// Acks bytes received since the last ack, so a dropped ack costs at most this long.
const ACK_SOON: Duration = Duration::from_millis(200);
/// Repeats the latest ack while idle, in case the bridge dropped the last one.
const ACK_IDLE: Duration = Duration::from_secs(1);
const CONFERENCE_RETRY: Duration = Duration::from_millis(500);

const FEATURES: [&str; 12] = [
    "http://jitsi.org/source-name",
    "http://jabber.org/protocol/disco#info",
    "urn:xmpp:jingle:1",
    "urn:xmpp:jingle:apps:rtp:1",
    "urn:xmpp:jingle:apps:rtp:audio",
    "urn:xmpp:jingle:apps:rtp:video",
    "urn:xmpp:jingle:transports:ice-udp:1",
    "urn:xmpp:jingle:apps:dtls:0",
    "urn:xmpp:jingle:transports:dtls-sctp:1",
    "urn:ietf:rfc:5761",
    "urn:ietf:rfc:5888",
    "http://jitsi.org/json-encoded-sources",
];

/// Where and how to join.
#[derive(Clone, Debug)]
pub struct JitsiConfig {
    /// Public hostname of the deployment.
    pub host: String,
    /// XMPP domain (often, but not always, `host`).
    pub domain: String,
    /// MUC component that hosts the rooms.
    pub muc: String,
    /// Room name; both endpoints use the same one.
    pub room: String,
    /// How long `connect` may take, including waiting for the peer to join.
    pub wait: Duration,
}

/// How batches cross the bridge.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DataMode {
    /// `EndpointMessage`s on the bridge's SCTP DataChannel.
    #[default]
    DataChannel,
    /// Bulk inside a VP8 video track, control on the DataChannel. Higher per-room bandwidth, and the
    /// camouflage of a real video call.
    Vp8,
}

/// The SFU-agnostic join target: the WebSocket URL to open, the XMPP domain/MUC the signaling
/// addresses, the room (MUC) name, and any ICE servers. Both carriers build one of these and hand it
/// to [`join_room`]; only how they fill it differs (Jitsi from a [`JitsiConfig`], Kontur from its
/// REST bootstrap).
#[derive(Clone, Debug)]
pub struct Join {
    /// Full signaling WebSocket URL, including any query (Kontur appends `&token=…`).
    pub ws_url: String,
    /// XMPP domain used in `to=` and to derive `focus.{domain}`.
    pub domain: String,
    /// MUC component that hosts the rooms.
    pub muc: String,
    /// MUC room name; both endpoints use the same one (Kontur: the `conferenceId`).
    pub room: String,
    /// STUN/TURN URLs for the PeerConnection (empty = rely on the bridge's own candidates).
    pub ice: Vec<String>,
    /// How long [`join_room`] may take, including waiting for the peer to join.
    pub wait: Duration,
    /// How bulk data crosses the bridge.
    pub mode: DataMode,
    /// Display name announced in MUC presence (for camouflage); `None` leaves presence nameless.
    pub name: Option<String>,
}

impl JitsiConfig {
    /// The join target for this Jitsi deployment: the anonymous `xmpp-websocket` URL, no ICE servers.
    pub fn to_join(&self) -> Join {
        Join {
            ws_url: format!("wss://{}/xmpp-websocket?room={}", self.host, self.room),
            domain: self.domain.clone(),
            muc: self.muc.clone(),
            room: self.room.clone(),
            ice: vec![],
            wait: self.wait,
            mode: DataMode::DataChannel,
            name: None,
        }
    }

    /// A package-installed deployment: the XMPP domain is the public hostname.
    pub fn standard(host: &str, room: &str, wait: Duration) -> JitsiConfig {
        JitsiConfig {
            host: host.to_string(),
            domain: host.to_string(),
            muc: format!("conference.{host}"),
            room: room.to_lowercase(),
            wait,
        }
    }

    /// A `docker-jitsi-meet` deployment: the XMPP domain is the internal `meet.jitsi`.
    pub fn docker(host: &str, room: &str, wait: Duration) -> JitsiConfig {
        JitsiConfig {
            domain: "meet.jitsi".to_string(),
            muc: "muc.meet.jitsi".to_string(),
            ..Self::standard(host, room, wait)
        }
    }
}

/// A Jitsi room as a manager [`Carrier`].
pub struct JitsiCarrier {
    pub desc: CarrierDesc,
    pub config: JitsiConfig,
}

#[async_trait]
impl Carrier for JitsiCarrier {
    fn desc(&self) -> CarrierDesc {
        self.desc
    }
    async fn connect(&self) -> Result<Box<dyn Link>> {
        connect(&self.config).await
    }
}

/// Joins the room, waits for the peer, and returns a link to it through the bridge.
pub async fn connect(cfg: &JitsiConfig) -> Result<Box<dyn Link>> {
    join_room(&cfg.to_join()).await
}

/// Joins any Jitsi-family room described by a [`Join`], waits for the peer, and returns the link
/// (a DataChannel [`JitsiLink`] or, in VP8 mode, a [`vp8::Vp8Link`]). The shared entry point: the
/// Kontur carrier reaches the same signaling through this.
pub async fn join_room(j: &Join) -> Result<Box<dyn Link>> {
    timeout(j.wait, establish(j))
        .await
        .map_err(|_| wrtc_err("timed out joining the room"))?
}

async fn establish(j: &Join) -> Result<Box<dyn Link>> {
    let nick = format!("{:08x}", rand::random::<u32>());
    let mut xmpp = Xmpp::login(j).await?;
    xmpp.join(j, &nick).await?;

    // Wait for the focus's session offer. The peer is NOT taken from MUC presence: a ghost occupant
    // left by a crashed session (common on a reused room) looks identical in presence and races the
    // offer. The live peer is discovered later, over the data channel (see `discover_peer`).
    let (focus, sid, offer) = loop {
        let frame = xmpp.recv().await?;
        match parse(&frame) {
            Event::Offer {
                id,
                from,
                sid,
                offer,
                video,
            } => {
                xmpp.ack(&id, &from).await?;
                let offer = match (j.mode, video) {
                    (DataMode::DataChannel, _) => offer,
                    (DataMode::Vp8, Some(video)) => with_video(&offer, &video),
                    (DataMode::Vp8, None) => return Err(wrtc_err("bridge offered no VP8 video")),
                };
                break (from, sid, offer);
            }
            Event::JoinRefused => return Err(wrtc_err("room refused the join")),
            other => xmpp.answer(other).await?,
        }
    };

    let video = j.mode == DataMode::Vp8;
    let local_ip = route_to_bridge(&offer)?;
    let gathered = Arc::new(Notify::new());
    let (dc_tx, _dc_rx) = mpsc::unbounded_channel();
    // In VP8 mode the bridge forwards the peer's track to on_track; route those RTP packets to the
    // data plane's receiver.
    let (rtp_tx, rtp_rx) = mpsc::unbounded_channel();
    let mut builder = PeerConnectionBuilder::new()
        .with_configuration(configuration(&j.ice))
        .with_handler(Arc::new(ConnHandler {
            gathered: gathered.clone(),
            dc_tx,
            rtp_tx: video.then_some(rtp_tx),
        }))
        .with_udp_addrs(vec![format!("{local_ip}:0")])
        .with_data_channel_send_buffer_limit(SEND_BUFFER);
    if video {
        let mut engine = MediaEngine::default();
        engine
            .register_codec(vp8_codec(), RtpCodecKind::Video)
            .map_err(wrtc_err)?;
        // Lever 3 (KONTUR_VP8_TWCC=1): full transport-cc — NACK + TWCC sender & receiver + the
        // transport-wide-cc header extension — so JVB's bandwidth estimate can climb. Default is the
        // standard set (NACK + reports + TWCC receiver only).
        let registry = if std::env::var("KONTUR_VP8_TWCC").as_deref() == Ok("1") {
            let r = configure_nack(Registry::new(), &mut engine);
            configure_twcc(r, &mut engine).map_err(wrtc_err)?
        } else {
            register_default_interceptors(Registry::new(), &mut engine).map_err(wrtc_err)?
        };
        builder = builder
            .with_media_engine(engine)
            .with_interceptor_registry(registry);
    }
    let pc = builder.build().await.map_err(wrtc_err)?;
    let offer = RTCSessionDescription::offer(offer).map_err(wrtc_err)?;
    pc.set_remote_description(offer).await.map_err(wrtc_err)?;
    let track = if video {
        let ssrc = rand::random::<u32>();
        let track = Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
            format!("{nick}-stream"),
            format!("{nick}-v0"),
            format!("{nick}-v0"),
            RtpCodecKind::Video,
            vec![RTCRtpEncodingParameters {
                rtp_coding_parameters: RTCRtpCodingParameters {
                    ssrc: Some(ssrc),
                    ..Default::default()
                },
                codec: vp8_codec().rtp_codec,
                ..Default::default()
            }],
        )));
        let sender = pc.add_track(track.clone()).await.map_err(wrtc_err)?;
        Some((track, sender, ssrc))
    } else {
        None
    };
    let answer = pc.create_answer(None).await.map_err(wrtc_err)?;
    pc.set_local_description(answer).await.map_err(wrtc_err)?;
    // The bridge does not open the channel itself, so we do; the label is the one Jitsi web uses.
    let dc = pc
        .create_data_channel("JVB data channel", None)
        .await
        .map_err(wrtc_err)?;
    gathered.notified().await;
    let local = pc.local_description().await.ok_or(Error::Closed)?;
    let source = format!("{nick}-v0");
    let accept = session_accept(&local.sdp, &sid, &xmpp.jid, video.then_some(&*source))
        .ok_or_else(|| wrtc_err("incomplete local SDP"))?;
    xmpp.iq("set", &focus, &accept).await?;

    log::info!("session accepted from {local_ip}; opening the bridge channel");

    // Discover the live peer over the data channel: broadcast syn, and take the occupant that
    // answers. A ghost occupant never answers, so it is never picked, and the offer/presence race
    // is gone. Returns once the channel is open and both ends have the handshake.
    let peer = discover_peer(&mut xmpp, &dc).await?;
    log::info!("live peer is {peer}");

    let closer = Closer(Arc::new(Notify::new()));
    let close = closer.0.clone();

    // VP8 data plane: bulk on the track, control + repair on the DataChannel.
    if let Some((track, sender, ssrc)) = track {
        let pt = sender
            .get_parameters()
            .await
            .map_err(wrtc_err)?
            .rtp_parameters
            .codecs
            .first()
            .map(|c| c.payload_type)
            .ok_or_else(|| wrtc_err("VP8 was not negotiated"))?;
        // Now that the peer is known, ask the bridge for its video. Lever 2 (KONTUR_VP8_DESKTOP=1):
        // claim a 100 Mbps assumed bandwidth so JVB does not throttle the allocation.
        let c = if desktop() {
            json!({"maxHeight": 2160, "assumedBandwidthBps": 100_000_000i64})
        } else {
            json!({"maxHeight": 2160})
        };
        let want = json!({
            "colibriClass": "ReceiverVideoConstraints",
            "lastN": -1,
            "defaultConstraints": c.clone(),
            "constraints": {format!("{peer}-v0"): c},
        });
        dc.send_text(&want.to_string()).await.map_err(wrtc_err)?;
        let (link, ctrls) = vp8::start(track, dc.clone(), peer.clone(), ssrc, pt, rtp_rx, closer);
        tokio::spawn(driver(xmpp, dc, Arc::new(pc), peer, Some(ctrls)).run(close));
        return Ok(Box::new(link));
    }

    // DataChannel data plane.
    let (msg_tx, msg_rx) = mpsc::unbounded_channel();
    let (acked_tx, acked) = watch::channel(0);
    let mut d = driver(xmpp, dc.clone(), Arc::new(pc), peer.clone(), None);
    d.msg_tx = Some(msg_tx);
    d.acked_tx = Some(acked_tx);
    tokio::spawn(d.run(close));
    Ok(Box::new(JitsiLink {
        dc,
        peer,
        sent: AsyncMutex::new((0, 0)),
        acked,
        rx: AsyncMutex::new(msg_rx),
        closer,
    }))
}

/// Discovers the live peer over the open data channel: broadcast `syn` until an occupant answers
/// `ack` (only a live endpoint does), acking any `syn` we receive so the peer discovers us too.
/// Keeps XMPP alive meanwhile. Returns the peer's occupant id.
async fn discover_peer(xmpp: &mut Xmpp, dc: &Arc<dyn DataChannel>) -> Result<String> {
    let mut open = false;
    let mut syn = interval(SYN_EVERY);
    let mut ping = interval(PING_EVERY);
    let mut heard = Instant::now();
    loop {
        tokio::select! {
            event = dc.poll() => match event {
                Some(DataChannelEvent::OnOpen) => open = true,
                Some(DataChannelEvent::OnMessage(m)) => match unwrap(&m.data) {
                    Some((from, Payload::Syn)) => {
                        let ack = envelope(&from, json!({"t": "ack"}));
                        dc.send_text(&ack).await.map_err(wrtc_err)?;
                    }
                    Some((from, Payload::Ack)) => return Ok(from),
                    _ => {}
                },
                Some(DataChannelEvent::OnClose | DataChannelEvent::OnError) | None => {
                    return Err(Error::Closed);
                }
                _ => {}
            },
            _ = syn.tick(), if open => {
                dc.send_text(&envelope("", json!({"t": "syn"}))).await.map_err(wrtc_err)?;
            }
            _ = ping.tick() => {
                if heard.elapsed() > SIGNALING_DEAD {
                    return Err(wrtc_err("signaling went silent before the peer appeared"));
                }
                let domain = xmpp.domain.clone();
                xmpp.iq("get", &domain, "<ping xmlns='urn:xmpp:ping'/>").await?;
            }
            frame = xmpp.recv() => {
                heard = Instant::now();
                match parse(&frame?) {
                    Event::Terminated { .. } => return Err(Error::Closed),
                    other => xmpp.answer(other).await?,
                }
            }
        }
    }
}

/// A driver for one room, in either data mode. `vp8` present means bulk rides the VP8 track and the
/// DataChannel carries only control; absent means the DataChannel carries the data itself (and
/// `msg_tx`/`acked_tx` must be set).
fn driver(
    xmpp: Xmpp,
    dc: Arc<dyn DataChannel>,
    pc: Arc<dyn PeerConnection>,
    peer: String,
    vp8: Option<vp8::Ctrls>,
) -> Driver {
    Driver {
        xmpp,
        dc,
        pc,
        peer,
        vp8,
        msg_tx: None,
        acked_tx: None,
        next: 0,
        received: 0,
        acked_up_to: 0,
    }
}

/// Tells the driver to leave the room, also when a half-built or live link is simply dropped.
pub(crate) struct Closer(pub(crate) Arc<Notify>);

impl Drop for Closer {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

/// An MT/1 [`Link`] to one other occupant of a Jitsi room, relayed by the bridge.
pub struct JitsiLink {
    dc: Arc<dyn DataChannel>,
    peer: String,
    /// Messages and payload bytes sent so far.
    sent: AsyncMutex<(u64, u64)>,
    /// Payload bytes the peer has acknowledged.
    acked: watch::Receiver<u64>,
    rx: AsyncMutex<mpsc::UnboundedReceiver<Vec<u8>>>,
    closer: Closer,
}

#[async_trait]
impl Link for JitsiLink {
    fn caps(&self) -> Caps {
        Caps {
            max_message: JITSI_MAX_MESSAGE,
            ..sfu_caps("jitsi")
        }
    }

    async fn send(&self, msg: &[u8]) -> Result<()> {
        if msg.len() > JITSI_MAX_MESSAGE {
            return Err(wrtc_err("message exceeds Jitsi max_message"));
        }
        // Held across the send so numbering matches wire order.
        let mut sent = self.sent.lock().await;
        let (n, bytes) = *sent;
        let need = (bytes + msg.len() as u64).saturating_sub(WINDOW);
        // Blocking here backpressures the mux and, through it, the relayed TCP connections.
        self.acked
            .clone()
            .wait_for(|acked| *acked >= need)
            .await
            .map_err(|_| Error::Closed)?;
        let text = envelope(&self.peer, json!({"n": n, "d": B64.encode(msg)}));
        self.dc.send_text(&text).await.map_err(|_| Error::Closed)?;
        *sent = (n + 1, bytes + msg.len() as u64);
        Ok(())
    }

    async fn recv(&self) -> Result<Vec<u8>> {
        self.rx.lock().await.recv().await.ok_or(Error::Closed)
    }

    async fn close(&self) {
        self.closer.0.notify_one();
    }
}

/// Owns the room membership for a link's lifetime: signaling keepalive plus the channel's events.
struct Driver {
    xmpp: Xmpp,
    dc: Arc<dyn DataChannel>,
    pc: Arc<dyn PeerConnection>,
    peer: String,
    /// Present in VP8 mode: route the DataChannel's control (acks, needs, retransmits) to the plane.
    vp8: Option<vp8::Ctrls>,
    /// Set in DataChannel mode: where received data and the peer's byte-acks go.
    msg_tx: Option<mpsc::UnboundedSender<Vec<u8>>>,
    acked_tx: Option<watch::Sender<u64>>,
    next: u64,
    received: u64,
    acked_up_to: u64,
}

impl Driver {
    async fn run(mut self, close: Arc<Notify>) {
        tokio::select! {
            _ = close.notified() => log::info!("link closed locally"),
            r = self.drive() => log::info!("link ended: {:?}", r.err()),
        }
        let _ = self.dc.close().await;
        let _ = self.pc.close().await;
        self.xmpp.leave().await;
    }

    /// Runs until anything makes the link unusable. The peer is already discovered and the channel
    /// open; this only pumps data, acks, and the signaling keepalive.
    async fn drive(&mut self) -> Result<()> {
        let mut ping = interval(PING_EVERY);
        let mut ack_soon = interval(ACK_SOON);
        let mut ack_idle = interval(ACK_IDLE);
        let mut heard = Instant::now();
        let dc = self.dc.clone();
        loop {
            tokio::select! {
                event = dc.poll() => match event {
                    Some(DataChannelEvent::OnMessage(m)) => match unwrap(&m.data) {
                        // A peer still finishing its own discovery; ack so it completes.
                        Some((from, Payload::Syn)) => {
                            let ack = envelope(&from, json!({"t": "ack"}));
                            self.dc.send_text(&ack).await.map_err(wrtc_err)?;
                        }
                        Some((from, Payload::Acked(bytes))) if from == self.peer => {
                            if let Some(tx) = &self.acked_tx {
                                tx.send_if_modified(|a| {
                                    let newer = bytes > *a;
                                    *a = (*a).max(bytes);
                                    newer
                                });
                            }
                        }
                        Some((from, Payload::Data(n, data))) if from == self.peer => {
                            let Some(msg_tx) = self.msg_tx.clone() else {
                                continue; // not in DataChannel mode
                            };
                            if n != self.next {
                                return Err(wrtc_err(format!(
                                    "the bridge dropped a message: expected {}, got {n}, \
                                     after {} bytes",
                                    self.next, self.received
                                )));
                            }
                            self.next += 1;
                            self.received += data.len() as u64;
                            msg_tx.send(data).map_err(|_| Error::Closed)?;
                            if self.received - self.acked_up_to >= ACK_EVERY {
                                self.ack_bytes().await?;
                            }
                        }
                        // A leftover ack from discovery, or a message from a non-peer occupant.
                        Some(_) => {}
                        // In VP8 mode the DataChannel carries only control; route it to the plane.
                        None => if let Some(ctrls) = &self.vp8 {
                            match vp8::unwrap_ctrl(&m.data, &self.peer) {
                                // The sender's high-water mark and retransmits go to the receiver.
                                Some(c @ (vp8::Ctrl::Rx(..) | vp8::Ctrl::High(_))) => {
                                    let _ = ctrls.to_receiver.send(c);
                                }
                                Some(c) => {
                                    let _ = ctrls.to_sender.send(c);
                                }
                                None => {} // the bridge's own notifications
                            }
                        },
                    },
                    Some(DataChannelEvent::OnClose | DataChannelEvent::OnError) | None => {
                        return Err(Error::Closed);
                    }
                    _ => {}
                },
                _ = ack_soon.tick(), if self.received > self.acked_up_to => self.ack_bytes().await?,
                _ = ack_idle.tick(), if self.msg_tx.is_some() => self.ack_bytes().await?,
                _ = ping.tick() => {
                    if heard.elapsed() > SIGNALING_DEAD {
                        return Err(wrtc_err("signaling went silent"));
                    }
                    let domain = self.xmpp.domain.clone();
                    self.xmpp.iq("get", &domain, "<ping xmlns='urn:xmpp:ping'/>").await?;
                },
                frame = self.xmpp.recv() => {
                    heard = Instant::now();
                    match parse(&frame?) {
                        Event::Left(n) if n == self.peer => return Err(Error::Closed),
                        Event::Terminated { .. } => return Err(Error::Closed),
                        other => self.xmpp.answer(other).await?,
                    }
                }
            }
        }
    }

    /// Cumulative ack of the payload bytes received, which reopens the sender's window.
    async fn ack_bytes(&mut self) -> Result<()> {
        let text = envelope(&self.peer, json!({"t": "ack", "a": self.received}));
        self.dc.send_text(&text).await.map_err(wrtc_err)?;
        self.acked_up_to = self.received;
        Ok(())
    }
}

// ---- EndpointMessage framing ----

#[derive(Debug, PartialEq)]
enum Payload {
    Syn,
    Ack,
    /// Cumulative payload bytes the peer has received.
    Acked(u64),
    Data(u64, Vec<u8>),
}

fn envelope(to: &str, payload: Value) -> String {
    json!({"colibriClass": "EndpointMessage", "to": to, "msgPayload": payload}).to_string()
}

/// The sender and payload of an `EndpointMessage`; `None` for anything else (including VP8 control,
/// which the caller re-parses). The caller decides whether the sender is the peer.
fn unwrap(raw: &[u8]) -> Option<(String, Payload)> {
    let v: Value = serde_json::from_slice(raw).ok()?;
    if v["colibriClass"] != "EndpointMessage" {
        return None;
    }
    let from = v["from"].as_str()?.to_string();
    let p = &v["msgPayload"];
    let payload = match p["t"].as_str() {
        Some("syn") => Payload::Syn,
        Some("ack") => p["a"].as_u64().map_or(Payload::Ack, Payload::Acked),
        _ => Payload::Data(p["n"].as_u64()?, B64.decode(p["d"].as_str()?).ok()?),
    };
    Some((from, payload))
}

// ---- XMPP ----

struct Xmpp {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    domain: String,
    jid: String,
    occupant: String,
    next_id: u64,
}

impl Xmpp {
    async fn login(j: &Join) -> Result<Xmpp> {
        let mut req = j.ws_url.clone().into_client_request().map_err(wrtc_err)?;
        req.headers_mut()
            .insert("Sec-WebSocket-Protocol", HeaderValue::from_static("xmpp"));
        let (ws, _) = connect_async(req).await.map_err(wrtc_err)?;
        let mut x = Xmpp {
            ws,
            domain: j.domain.clone(),
            jid: String::new(),
            occupant: String::new(),
            next_id: 0,
        };
        let open = format!(
            "<open xmlns='urn:ietf:params:xml:ns:xmpp-framing' to='{}' version='1.0'/>",
            esc(&j.domain)
        );
        x.send(open.clone()).await?;
        x.until(|e| matches!(e, Event::Features)).await?;
        x.send(
            "<auth xmlns='urn:ietf:params:xml:ns:xmpp-sasl' mechanism='ANONYMOUS'/>".to_string(),
        )
        .await?;
        x.until(|e| matches!(e, Event::LoggedIn)).await?;
        x.send(open).await?;
        x.until(|e| matches!(e, Event::Features)).await?;
        x.send(
            "<iq xmlns='jabber:client' type='set' id='bind'>\
             <bind xmlns='urn:ietf:params:xml:ns:xmpp-bind'/></iq>"
                .to_string(),
        )
        .await?;
        if let Event::Bound(jid) = x.until(|e| matches!(e, Event::Bound(_))).await? {
            x.jid = jid;
        }
        Ok(x)
    }

    async fn join(&mut self, j: &Join, nick: &str) -> Result<()> {
        let media = if j.mode == DataMode::Vp8 {
            format!(
                "<SourceInfo>{{\"{nick}-v0\":{{\"muted\":false,\"videoType\":\"{vt}\"}}}}</SourceInfo>\
                 <videomuted>false</videomuted>",
                vt = video_type()
            )
        } else {
            String::new()
        };
        // A natural display name in the participant list; the resource stays a random id, as Jitsi's
        // own web client does.
        let name = j.name.as_deref().map_or(String::new(), |n| {
            format!(
                "<nick xmlns='http://jabber.org/protocol/nick'>{}</nick>",
                esc(n)
            )
        });
        let room = format!("{}@{}", j.room, j.muc);
        let ask = format!(
            "<conference xmlns='http://jitsi.org/protocol/focus' room='{}' machine-uid='{:032x}'/>",
            esc(&room),
            rand::random::<u128>()
        );
        let focus = format!("focus.{}", j.domain);
        loop {
            self.iq("set", &focus, &ask).await?;
            let reply = self
                .until(|e| matches!(e, Event::Conference { .. }))
                .await?;
            if reply == (Event::Conference { ready: true }) {
                break;
            }
            // The focus is still setting the room up, e.g. because the peer asked just before us.
            sleep(CONFERENCE_RETRY).await;
        }
        self.occupant = format!("{room}/{nick}");
        self.send(format!(
            "<presence xmlns='jabber:client' to='{}'>\
             <x xmlns='http://jabber.org/protocol/muc'/>{media}{name}</presence>",
            esc(&self.occupant)
        ))
        .await
    }

    async fn leave(&mut self) {
        let bye = format!(
            "<presence xmlns='jabber:client' type='unavailable' to='{}'/>",
            esc(&self.occupant)
        );
        let _ = self.send(bye).await;
        let _ = self.ws.close(None).await;
    }

    async fn send(&mut self, stanza: String) -> Result<()> {
        self.ws
            .send(Message::text(stanza))
            .await
            .map_err(|_| Error::Closed)
    }

    async fn iq(&mut self, kind: &str, to: &str, body: &str) -> Result<()> {
        self.next_id += 1;
        let iq = format!(
            "<iq xmlns='jabber:client' type='{kind}' id='q{}' to='{}'>{body}</iq>",
            self.next_id,
            esc(to)
        );
        self.send(iq).await
    }

    async fn ack(&mut self, id: &str, to: &str) -> Result<()> {
        self.reply(id, to, "").await
    }

    async fn reply(&mut self, id: &str, to: &str, body: &str) -> Result<()> {
        self.send(format!(
            "<iq xmlns='jabber:client' type='result' id='{}' to='{}'>{body}</iq>",
            esc(id),
            esc(to)
        ))
        .await
    }

    async fn recv(&mut self) -> Result<String> {
        loop {
            match self.ws.next().await {
                Some(Ok(Message::Text(t))) => return Ok(t.to_string()),
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return Err(Error::Closed),
                Some(Ok(_)) => {}
            }
        }
    }

    /// Reads until `want`, failing on any refusal.
    async fn until(&mut self, want: fn(&Event) -> bool) -> Result<Event> {
        loop {
            let frame = self.recv().await?;
            match parse(&frame) {
                e if want(&e) => return Ok(e),
                Event::Refused(why) => return Err(wrtc_err(format!("Jitsi refused: {why}"))),
                other => self.answer(other).await?,
            }
        }
    }

    /// Gives the server the reply it expects to requests that do not otherwise concern us.
    async fn answer(&mut self, event: Event) -> Result<()> {
        match event {
            Event::Disco { id, from, node } => {
                let node = node.map_or(String::new(), |n| format!(" node='{}'", esc(&n)));
                let features: String = FEATURES
                    .iter()
                    .map(|f| format!("<feature var='{f}'/>"))
                    .collect();
                let body = format!(
                    "<query xmlns='http://jabber.org/protocol/disco#info'{node}>\
                     <identity category='client' type='web'/>{features}</query>"
                );
                self.reply(&id, &from, &body).await
            }
            Event::Request { id, from }
            | Event::Terminated { id, from }
            | Event::Offer { id, from, .. } => self.ack(&id, &from).await,
            _ => Ok(()),
        }
    }
}

#[derive(Debug, PartialEq)]
enum Event {
    Features,
    LoggedIn,
    Bound(String),
    Conference {
        ready: bool,
    },
    Refused(String),
    JoinRefused,
    Joined(String),
    Left(String),
    Offer {
        id: String,
        from: String,
        sid: String,
        offer: String,
        /// The offered VP8 video section, without transport lines.
        video: Option<String>,
    },
    Terminated {
        id: String,
        from: String,
    },
    Disco {
        id: String,
        from: String,
        node: Option<String>,
    },
    Request {
        id: String,
        from: String,
    },
    Other,
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('\'', "&apos;")
        .replace('"', "&quot;")
}

fn child<'a>(n: Node<'a, 'a>, name: &str) -> Option<Node<'a, 'a>> {
    n.children().find(|c| c.tag_name().name() == name)
}

fn parse(frame: &str) -> Event {
    let Ok(doc) = Document::parse(frame) else {
        return Event::Other;
    };
    let root = doc.root_element();
    let attr = |name: &str| root.attribute(name).unwrap_or_default().to_string();
    let (id, from) = (attr("id"), attr("from"));
    match (root.tag_name().name(), root.attribute("type")) {
        ("features", _) => Event::Features,
        ("success", _) => Event::LoggedIn,
        ("failure" | "error" | "close", _) | ("iq", Some("error")) => {
            let why = root.descendants().rfind(Node::is_element);
            Event::Refused(why.map_or(String::new(), |n| n.tag_name().name().to_string()))
        }
        ("presence", Some("error")) => Event::JoinRefused,
        ("presence", kind) => match from.split_once('/') {
            Some((_, nick)) if kind == Some("unavailable") => Event::Left(nick.to_string()),
            Some((_, nick)) => Event::Joined(nick.to_string()),
            None => Event::Other,
        },
        ("iq", Some("result")) => {
            let jid = root.descendants().find(|n| n.tag_name().name() == "jid");
            if let Some(jid) = jid.and_then(|n| n.text()) {
                Event::Bound(jid.to_string())
            } else if let Some(c) = child(root, "conference") {
                Event::Conference {
                    ready: c.attribute("ready") == Some("true"),
                }
            } else {
                Event::Other
            }
        }
        ("iq", Some("get" | "set")) => {
            if let Some(q) = child(root, "query") {
                let node = q.attribute("node").map(str::to_string);
                return Event::Disco { id, from, node };
            }
            let Some(jingle) = child(root, "jingle") else {
                return Event::Request { id, from };
            };
            match jingle.attribute("action") {
                Some("session-initiate") => match offer_sdp(jingle) {
                    Some(offer) => Event::Offer {
                        id,
                        from,
                        sid: jingle.attribute("sid").unwrap_or_default().to_string(),
                        offer,
                        video: video_section(jingle),
                    },
                    None => Event::Request { id, from },
                },
                Some("session-terminate") => Event::Terminated { id, from },
                _ => Event::Request { id, from },
            }
        }
        _ => Event::Other,
    }
}

// ---- Jingle <-> SDP (data channel only) ----

/// An attribute safe to splice into an SDP line.
fn token<'a>(n: Node<'a, 'a>, name: &str) -> Option<&'a str> {
    n.attribute(name)
        .filter(|v| !v.is_empty() && !v.contains(|c: char| c.is_whitespace() || c.is_control()))
}

/// Builds a data-only SDP offer from the `data` content of a `session-initiate`.
fn offer_sdp(jingle: Node) -> Option<String> {
    let t = jingle
        .children()
        .filter(|c| c.tag_name().name() == "content")
        .filter_map(|c| child(c, "transport"))
        .find(|t| child(*t, "sctpmap").is_some())?;
    let fp = child(t, "fingerprint")?;
    let digest = fp.text()?.trim();
    if digest.contains(char::is_whitespace) {
        return None;
    }
    let mut sdp = format!(
        "v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\na=group:BUNDLE data\r\n\
         m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\nc=IN IP4 0.0.0.0\r\na=mid:data\r\n\
         a=ice-ufrag:{}\r\na=ice-pwd:{}\r\na=fingerprint:{} {digest}\r\na=setup:{}\r\n\
         a=sctp-port:{}\r\n",
        token(t, "ufrag")?,
        token(t, "pwd")?,
        token(fp, "hash")?,
        token(fp, "setup")?,
        token(child(t, "sctpmap")?, "number")?,
    );
    for c in t.children().filter(|c| c.tag_name().name() == "candidate") {
        if token(c, "protocol") != Some("udp") {
            continue;
        }
        sdp += &format!(
            "a=candidate:{} {} udp {} {} {} typ {}",
            token(c, "foundation")?,
            token(c, "component")?,
            token(c, "priority")?,
            token(c, "ip")?,
            token(c, "port")?,
            token(c, "type")?,
        );
        if let (Some(addr), Some(port)) = (token(c, "rel-addr"), token(c, "rel-port")) {
            sdp += &format!(" raddr {addr} rport {port}");
        }
        sdp += "\r\n";
    }
    Some(sdp)
}

/// The bridge media address in an offer: its public (srflx) candidate if listed, else the first.
fn bridge_addr(offer: &str) -> Option<SocketAddrV4> {
    let candidates: Vec<(bool, SocketAddrV4)> = offer
        .lines()
        .filter_map(|l| l.strip_prefix("a=candidate:"))
        .filter_map(|l| {
            let f: Vec<&str> = l.split(' ').collect();
            let addr = SocketAddrV4::new(f.get(4)?.parse().ok()?, f.get(5)?.parse().ok()?);
            Some((f.get(7) == Some(&"srflx"), addr))
        })
        // Routable only: Kontur's JVB advertises a bogus 127.0.0.1 srflx next to the real host one.
        .filter(|(_, addr)| !addr.ip().is_loopback() && !addr.ip().is_unspecified())
        .collect();
    let public = candidates.iter().find(|(srflx, _)| *srflx);
    public.or(candidates.first()).map(|(_, addr)| *addr)
}

/// The local address the OS routes to the bridge from, so ICE offers no tunnel or other dead
/// interface. Connecting a UDP socket sends nothing.
fn route_to_bridge(offer: &str) -> Result<IpAddr> {
    let bridge = bridge_addr(offer).ok_or_else(|| wrtc_err("bridge offered no IPv4 candidate"))?;
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.connect(bridge)?;
    Ok(socket.local_addr()?.ip())
}

/// Builds the `session-accept` carrying our transport from the local SDP answer. With `video`
/// (the VP8 source name), adds a `video` content sharing the bundled transport.
fn session_accept(sdp: &str, sid: &str, jid: &str, video: Option<&str>) -> Option<String> {
    let field = |name: &str| sdp.lines().find_map(|l| l.strip_prefix(name));
    let (hash, digest) = field("a=fingerprint:")?.split_once(' ')?;
    let mut candidates = String::new();
    for (i, line) in sdp
        .lines()
        .filter_map(|l| l.strip_prefix("a=candidate:"))
        .enumerate()
    {
        let f: Vec<&str> = line.split_whitespace().collect();
        // The bridge muxes RTCP, so only component 1 exists.
        let [foundation, "1", protocol, priority, ip, port, "typ", kind, ..] = f[..] else {
            continue;
        };
        candidates += &format!(
            "<candidate id='c{i}' generation='0' network='0' foundation='{}' component='1' \
             protocol='{}' priority='{}' ip='{}' port='{}' type='{}'/>",
            esc(foundation),
            esc(&protocol.to_lowercase()),
            esc(priority),
            esc(ip),
            esc(port),
            esc(kind)
        );
    }
    let transport = |sctp: &str| -> Option<String> {
        Some(format!(
            "<transport xmlns='urn:xmpp:jingle:transports:ice-udp:1' ufrag='{}' pwd='{}'>\
             <rtcp-mux/><fingerprint xmlns='urn:xmpp:jingle:apps:dtls:0' hash='{}' setup='{}'>{}\
             </fingerprint>{sctp}{candidates}</transport>",
            esc(field("a=ice-ufrag:")?),
            esc(field("a=ice-pwd:")?),
            esc(hash),
            esc(field("a=setup:")?),
            esc(digest),
        ))
    };
    let mut contents = String::new();
    let mut group = String::new();
    if let Some(name) = video {
        let pt = sdp.lines().find_map(|l| {
            let (pt, codec) = l.strip_prefix("a=rtpmap:")?.split_once(' ')?;
            codec.eq_ignore_ascii_case("VP8/90000").then_some(pt)
        })?;
        let (ssrc, msid) = sdp.lines().find_map(|l| {
            let (ssrc, rest) = l.strip_prefix("a=ssrc:")?.split_once(' ')?;
            Some((ssrc, rest.strip_prefix("msid:")?))
        })?;
        contents += &format!(
            "<content name='video' creator='initiator' senders='both'>\
             <description xmlns='urn:xmpp:jingle:apps:rtp:1' media='video' ssrc='{ssrc}'>\
             <payload-type id='{pt}' name='VP8' clockrate='90000'/>\
             <source xmlns='urn:xmpp:jingle:apps:rtp:ssma:0' ssrc='{ssrc}' name='{}' \
             videoType='{vt}'><parameter name='msid' value='{}'/></source><rtcp-mux/>\
             </description>{}</content>",
            esc(name),
            esc(msid),
            transport("")?,
            vt = video_type(),
        );
        group = "<group xmlns='urn:xmpp:jingle:apps:grouping:0' semantics='BUNDLE'>\
                 <content name='video'/><content name='data'/></group>"
            .to_string();
    }
    contents += &format!(
        "<content name='data' creator='initiator' senders='both'>\
         <description xmlns='urn:xmpp:jingle:apps:rtp:1' media='application'/>{}</content>",
        transport(
            "<sctpmap xmlns='urn:xmpp:jingle:transports:dtls-sctp:1' number='5000' \
             protocol='webrtc-datachannel' streams='1024'/>"
        )?,
    );
    Some(format!(
        "<jingle xmlns='urn:xmpp:jingle:1' action='session-accept' sid='{}' responder='{}'>\
         {contents}{group}</jingle>",
        esc(sid),
        esc(jid),
    ))
}

/// Lever 2: `desktop` source type (vs `camera`) tells JVB to treat the track as a screen-share and
/// not throttle it to a camera's bitrate. Gated by `KONTUR_VP8_DESKTOP=1`.
fn desktop() -> bool {
    std::env::var("KONTUR_VP8_DESKTOP").as_deref() == Ok("1")
}

fn video_type() -> &'static str {
    if desktop() {
        "desktop"
    } else {
        "camera"
    }
}

/// The only video codec we offer; 100 is the payload type Jitsi uses for VP8.
fn vp8_codec() -> RTCRtpCodecParameters {
    RTCRtpCodecParameters {
        rtp_codec: RTCRtpCodec {
            mime_type: MIME_TYPE_VP8.to_owned(),
            clock_rate: 90000,
            channels: 0,
            sdp_fmtp_line: String::new(),
            rtcp_feedback: vec![],
        },
        payload_type: 100,
    }
}

/// The VP8 video section of a `session-initiate`, as SDP lines without transport attributes.
fn video_section(jingle: Node) -> Option<String> {
    let content = jingle
        .children()
        .find(|c| c.tag_name().name() == "content" && c.attribute("name") == Some("video"))?;
    let desc = child(content, "description")?;
    let vp8 = desc.children().find(|p| {
        p.tag_name().name() == "payload-type"
            && p.attribute("name")
                .is_some_and(|n| n.eq_ignore_ascii_case("VP8"))
    })?;
    let pt = token(vp8, "id")?;
    let mut sdp = format!(
        "m=video 9 UDP/TLS/RTP/SAVPF {pt}\r\nc=IN IP4 0.0.0.0\r\na=mid:video\r\na=sendrecv\r\n\
         a=rtcp-mux\r\na=rtpmap:{pt} VP8/90000\r\n"
    );
    for fb in vp8.children().filter(|c| c.tag_name().name() == "rtcp-fb") {
        sdp += &format!("a=rtcp-fb:{pt} {}", token(fb, "type")?);
        if let Some(sub) = token(fb, "subtype") {
            sdp += &format!(" {sub}");
        }
        sdp += "\r\n";
    }
    for ext in desc
        .children()
        .filter(|c| c.tag_name().name() == "rtp-hdrext")
    {
        sdp += &format!("a=extmap:{} {}\r\n", token(ext, "id")?, token(ext, "uri")?);
    }
    Some(sdp)
}

/// Adds the video section to a data-only offer, sharing the data section's bundled transport.
fn with_video(offer: &str, video: &str) -> String {
    let transport: String = offer
        .lines()
        .filter(|l| {
            ["a=ice-", "a=fingerprint:", "a=setup:", "a=candidate:"]
                .iter()
                .any(|p| l.starts_with(p))
        })
        .map(|l| format!("{l}\r\n"))
        .collect();
    offer
        .replacen("a=group:BUNDLE data", "a=group:BUNDLE video data", 1)
        .replacen(
            "m=application",
            &format!("{video}{transport}m=application"),
            1,
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    const INITIATE: &str = "<iq xmlns='jabber:client' type='set' id='i&amp;1' from='r@muc/focus'>\
        <jingle xmlns='urn:xmpp:jingle:1' action='session-initiate' sid='s1'>\
        <content name='audio'><transport xmlns='urn:xmpp:jingle:transports:ice-udp:1' ufrag='no' pwd='no'/></content>\
        <content name='data'><transport xmlns='urn:xmpp:jingle:transports:ice-udp:1' ufrag='uf' pwd='pw'>\
        <fingerprint xmlns='urn:xmpp:jingle:apps:dtls:0' hash='sha-256' setup='actpass'>AA:BB</fingerprint>\
        <sctpmap xmlns='urn:xmpp:jingle:transports:dtls-sctp:1' number='5000'/>\
        <candidate protocol='udp' priority='9' ip='192.0.2.1' port='10000' component='1' foundation='2' type='srflx' rel-addr='10.0.0.1' rel-port='10000'/>\
        <candidate protocol='tcp' priority='9' ip='192.0.2.1' port='443' component='1' foundation='3' type='host'/>\
        </transport></content></jingle></iq>";

    #[test]
    fn session_initiate_becomes_data_only_offer() {
        let Event::Offer {
            id,
            from,
            sid,
            offer,
            ..
        } = parse(INITIATE)
        else {
            panic!("not an offer");
        };
        assert_eq!((&*id, &*from, &*sid), ("i&1", "r@muc/focus", "s1"));
        assert!(offer.contains("a=ice-ufrag:uf\r\na=ice-pwd:pw\r\na=fingerprint:sha-256 AA:BB\r\n"));
        assert!(offer.contains(
            "a=candidate:2 1 udp 9 192.0.2.1 10000 typ srflx raddr 10.0.0.1 rport 10000\r\n"
        ));
        assert_eq!(offer.matches("a=candidate").count(), 1); // tcp is skipped
        assert_eq!(offer.matches("m=").count(), 1);
        let private_first = offer.replace(
            "a=candidate:2",
            "a=candidate:1 1 udp 9 10.0.0.1 10000 typ host\r\na=candidate:2",
        );
        assert_eq!(
            bridge_addr(&private_first),
            Some("192.0.2.1:10000".parse().unwrap())
        );
        // Kontur's JVB pairs the real host candidate with a bogus 127.0.0.1 srflx: take the host one.
        let kontur = "a=candidate:1 1 udp 2130706431 89.169.18.11 10002 typ host\r\n\
                      a=candidate:2 1 udp 1694498815 127.0.0.1 10002 typ srflx raddr 89.169.18.11 rport 10002\r\n";
        assert_eq!(
            bridge_addr(kontur),
            Some("89.169.18.11:10002".parse().unwrap())
        );
    }

    #[test]
    fn sdp_injection_is_rejected() {
        let evil = INITIATE.replace("ufrag='uf'", "ufrag='uf&#13;&#10;a=x'");
        assert!(matches!(parse(&evil), Event::Request { .. }));
    }

    #[test]
    fn answer_becomes_session_accept() {
        let sdp = "v=0\r\na=ice-ufrag:u<1\r\na=ice-pwd:p\r\na=fingerprint:sha-256 CC:DD\r\n\
                   a=setup:active\r\na=candidate:7 1 UDP 5 192.0.2.9 4000 typ host\r\n";
        let xml = session_accept(sdp, "s1", "me@x/y", None).unwrap();
        let doc = Document::parse(&xml).unwrap();
        let get = |name: &str| {
            doc.descendants()
                .find(|n| n.tag_name().name() == name)
                .unwrap()
        };
        assert_eq!(get("transport").attribute("ufrag"), Some("u<1"));
        assert_eq!(get("fingerprint").text(), Some("CC:DD"));
        assert_eq!(get("candidate").attribute("protocol"), Some("udp"));
        assert_eq!(get("candidate").attribute("ip"), Some("192.0.2.9"));
        assert!(session_accept("v=0\r\n", "s", "j", None).is_none());
    }

    #[test]
    fn presence_and_refusals() {
        let p = |t: &str| {
            parse(&format!(
                "<presence xmlns='jabber:client' from='r@m/ab'{t}/>"
            ))
        };
        assert_eq!(p(""), Event::Joined("ab".into()));
        assert_eq!(p(" type='unavailable'"), Event::Left("ab".into()));
        assert_eq!(p(" type='error'"), Event::JoinRefused);
        let pending = "<iq xmlns='jabber:client' type='result'><conference ready='false'/></iq>";
        assert_eq!(parse(pending), Event::Conference { ready: false });
        assert_eq!(
            parse("<failure xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><not-authorized/></failure>"),
            Event::Refused("not-authorized".into())
        );
    }

    #[test]
    fn endpoint_message_roundtrip_fits_the_bridge() {
        let batch = vec![0xA5; JITSI_MAX_MESSAGE];
        let sent = envelope("aabbccdd", json!({"n": u64::MAX, "d": B64.encode(&batch)}));
        let mut v: Value = serde_json::from_str(&sent).unwrap();
        v["from"] = "11223344".into(); // the bridge stamps the sender
        let relayed = v.to_string();
        assert!(relayed.len() <= SFU_MAX_MESSAGE);
        assert_eq!(
            unwrap(relayed.as_bytes()),
            Some(("11223344".into(), Payload::Data(u64::MAX, batch)))
        );
        let acked = |p: &str| {
            let v = format!(r#"{{"colibriClass":"EndpointMessage","from":"x","msgPayload":{p}}}"#);
            unwrap(v.as_bytes()).map(|(_, p)| p)
        };
        assert_eq!(acked(r#"{"t":"ack"}"#), Some(Payload::Ack));
        assert_eq!(acked(r#"{"t":"ack","a":42}"#), Some(Payload::Acked(42)));
        assert_eq!(acked(r#"{"t":"syn"}"#), Some(Payload::Syn));
        assert_eq!(unwrap(br#"{"colibriClass":"ServerHello"}"#), None);
    }
}
