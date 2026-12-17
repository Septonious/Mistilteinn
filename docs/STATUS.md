# Mistilteinn — build status & next steps

Carrier-agnostic transport framework. User traffic rides **legitimate** carriers (WebRTC SFU
conferences — Jitsi, Kontur — plus IMAP signaling and, later, MultiDNS / VK-TURN), never a custom
fingerprintable protocol. Everything is framed in the unified **MT/1** format with minimal overhead.

## Workspace (all offline-buildable, built and tested)

| Crate | What it is |
|---|---|
| `core` | MT/1 crypto record layer (ChaCha20-Poly1305, 8-byte data tag / 16-byte control tag, sliding replay window), wire framing (batch + control TLVs), Noise-IK handshake, session ids. |
| `transport` | `Link` trait (carrier-agnostic reliable message channel) + loopback; **passive estimator** (latency/capacity, ported from ITOM `engine/estimate`); **active probe/classifier** (Healthy/Filtered/DnsOnly/Offline). |
| `mux` | MT/1 stream multiplexer over one Link (OPEN/CLOSE/RESET, coalescing writer, HOL-free reader). |
| `router` | Carrier selection (hierarchy + hardening: filtered drops foreign, UDP-blocked drops UDP carriers, MultiDNS failure-mode-only with an IMAP-feedback exception) + health (simplified ITOM conductor). |
| `carrier-sfu` | `DataChannelLink`: an MT/1 Link over a WebRTC DataChannel (webrtc-rs 0.21). `p2p` module = local loopback test harness only (direct IP links are impossible under ASN whitelisting). |
| `relay` | TCP-over-MT/1: client `forward()` + server `serve()`, one connection = one mux stream. |
| `manager` | `Carrier` trait + `Manager::establish()` — ranks carriers via the router, connects the best that connects. |
| `worker/` | Kontur Chromium provisioning worker (Node/Playwright): hands the server stable room URLs over a stdin/stdout JSON control protocol. `baseline-oneshot.cjs` is the proven flow; `roomcache.cjs` the pure lifecycle logic. |

Data-path flow: `probe` → `router.select` → `manager.establish` → `Carrier` → `Link` → `mux.Session`
→ `relay`.

**Tests:** 84 Rust + 5 Node passing; `clippy -D warnings` clean; `cargo fmt --check` clean; `unsafe`
forbidden in every crate. Run: `cargo test --workspace` and `cd worker && node --test`.

## Proven in-process (no live servers)

Real DTLS/SCTP DataChannel over a localhost PeerConnection pair carrying MT/1 both ways; TCP tunnels
end-to-end through the mux over a Link; router selection + failover; estimator KATs.

## Next milestone — Jitsi SFU carrier (live, on the VPS)

Simplest first real end-to-end test: **two endpoints join one Jitsi room and relay MT/1 data through
the bridge** (no account, no worker). Steps:

1. Native webrtc-rs + **Jitsi signaling** (XMPP-over-WebSocket, anonymous SASL, MUC presence,
   Jingle `session-initiate`/`accept` ↔ `RTCSessionDescription`, Colibri2) to join a room and open
   the DataChannel to the JVB bridge → a `DataChannelLink`.
2. Wrap sends in a Jitsi **`EndpointMessage`** envelope (addressed to the peer endpoint) and unwrap
   on receive, so the bridge relays MT/1 batches between the two endpoints.
3. Implement the `manager::Carrier` trait for Jitsi (connect = join room → Link).
4. Run two endpoints (both on this VPS) in one room; drive `relay` across them and confirm a TCP
   stream round-trips through the bridge.

### Progress (2026-12-17): link works through both bridges; ~5.5 Mbit/s per room

Steps 1-3 are written in `carrier-sfu/src/jitsi.rs` (unit-tested offline); step 4 is the ignored test
`carrier-sfu/tests/jitsi_live.rs` (run command in its header); it passes on both servers.

- Confirmed live on both: anonymous login, focus request, MUC join, `session-initiate`. Both bridges
  offer SCTP DataChannels and no bridge WebSocket.
- Fixed: advertising ICE `component=2` candidates made Jicofo end the session with "moving" right
  after `session-accept`. Only component 1 is sent now.
- Fixed: two endpoints joining at once could hang, because the focus answers one of them
  `ready='false'` while it creates the room. The request is now repeated until ready.
- ICE binds only the interface that routes to the bridge (no tunnel candidates). ICE also connected
  with the old `0.0.0.0` bind on server 2, so that was not the cause of the timeout.
- Fixed: the bridge never opens the DataChannel; the client must. We now create
  `"JVB data channel"` ourselves. On both servers: join in ~1.2 s, MT/1 handshake and TCP ping
  through the relay work.
- Last live run (commit `e7dcef2`), same sequence on both servers: ICE Checking → Connected; peer
  connection (DTLS) Connecting → Connected; SCTP Established; our channel opens; `syn`/`ack` done;
  MT/1 handshake; 20 TCP ping/pong round trips; then a numbering gap during the 8 MiB upload closes
  the link.

  | | join | TCP round trip, median (max) |
  |---|---|---|
  | server 1 (`JITSI_DOMAIN1`, docker) | 1.2 s | 49 ms (51 ms) |
  | server 2 (`JITSI_DOMAIN2`, standard) | 1.3 s | 91 ms (93 ms) |
- Fixed: bulk transfer. Unpaced, the bridge drops a message after 210-330 KB (47-63 messages) on
  both servers. `JitsiLink` now keeps at most `WINDOW` = 128 KiB of payload unacknowledged; the
  receiver acks cumulatively (`{"t":"ack","a":bytes}`) every 32 KiB and once a second when idle.
  The JVB logs were not read (no shell access to the servers from the dev VPS), so the drop side is
  inferred from our numbering, not confirmed in JVB.

  Steady state for one room: 8 MiB each way through the relay, release build.

  | window | server 1 up / down | server 2 up / down |
  |---|---|---|
  | none | drop after ~240-280 KB | drop after ~300-330 KB |
  | 64 KiB (debug build) | 2.9 / 2.9 Mbit/s | 2.5 / 2.4 Mbit/s |
  | 128 KiB | 5.5 / 5.6 Mbit/s | 5.2 / 5.3 Mbit/s |
  | 256 KiB | 5.0 / 5.5 Mbit/s | 4.7 / 4.9 Mbit/s |
  | 512 KiB | drop after 212 KB | drop after 263 KB |

  So one room carries about **5.5 Mbit/s (0.7 MB/s)**. The ceiling is the same at 49 ms and 91 ms
  round trips and does not rise with the window, so it looks like a rate cap, cause not yet known.
- Multi-room (ignored test `multi_room`, release build): both ends join N rooms at once, one MT/1
  session per room, 2 parallel 4 MiB uploads per room, flows assigned to rooms round-robin (each
  flow stays on one room, so no resequencing). Upload direction only.

  | rooms (server 1 + server 2) | all joined in | per room, Mbit/s (s1 / s2) | aggregate |
  |---|---|---|---|
  | 1 + 1 | 1.3 s | 5.6 / 5.1 | 10.2 Mbit/s |
  | 2 + 2 | 2.0 s | 5.6 / 5.1 | 20.4 Mbit/s |
  | 3 + 3 | 2.3 s | 5.6 / 5.0 | 29.6 Mbit/s |
  | 4 + 4 | 2.1-2.3 s | 5.6 / 5.2 | 41.2-41.4 Mbit/s (one run: 19.6, see below) |
  | 8 + 8 | 2.9 s | 5.5 / 4.8 | 75.8 Mbit/s |

  Capacity scales linearly with rooms; no room stalled or dropped. One misbehaving room in 1 of 3
  runs at 4 + 4: server 1 room 2 ran at 2.4 Mbit/s (27.4 s instead of 12 s), which halved that run's
  aggregate. Likely a lost ack leaving the window shut until the 1 s idle ack, so the receiver now
  also acks every 200 ms whenever it has unacknowledged bytes. Since then: three 4 + 4 runs at
  38.4-41.0 Mbit/s and one 8 + 8 run at 62.2 Mbit/s, no room stalled (in the 8 + 8 run all of
  server 2's rooms ran at 3.9-4.3 Mbit/s together, i.e. that server was slower, not one room).
- Design consequence: one flow is capped at one room's ~5.5 Mbit/s. Exceeding that needs striping a
  flow across rooms, which needs resequencing in the mux (not built; to be designed).
- Unanswered: what sets the ~5.5 Mbit/s per-room ceiling (the JVB logs were not read; check them
  with `docker logs` for the JVB container on server 1 and `/var/log/jitsi/jvb.log` on server 2), and
  whether JVB treats a data-only endpoint (no audio track) differently.
- VP8 mode, gate passed (`JitsiConfig::mode = DataMode::Vp8`; `JITSI_MODE=vp8` in the live tests).
  The endpoint negotiates the offered `video` content (VP8 only, Unified Plan, one video m-line)
  next to the data channel, announces its video source to Jicofo as `<nick>-v0` in
  `session-accept` and unmuted in presence, sends a 16x16 black VP8 keyframe every 100 ms, and asks
  the bridge for the peer's video (`ReceiverVideoConstraints`). On both servers the peer's
  `on_track` fires and receives that RTP (payload type 100, ~10 packets/s, 34 bytes each) while
  DataChannel traffic runs unchanged. The data plane inside VP8 is not built yet.
  Limits: no audio transceiver, because webrtc-rs maps an RTP SSRC the SDP did not declare to a track
  only when there is exactly one media transceiver; audio would need Jicofo's `source-add` applied by
  renegotiation. No TWCC yet.
- To see the stages: `RUST_LOG=warn,mistilteinn_carrier_sfu=info,rtc_sctp=debug` with the live test.

Then **Kontur**: the `worker/` provisions/reuses rooms (needs credentials via `KONTUR_*` env, never
committed), and native webrtc-rs + **ktalk** signaling joins them anonymously for the data path.

Validate on live servers (not determinable offline): the Jitsi/ktalk signaling, the `EndpointMessage`
framing, and the worker's `VALIDATE-LIVE` flows. Measure real RTT/throughput via the estimator.

## Secrets policy

No credentials, space ids, Jitsi/Kontur domains, VPS addresses, or emails in the repo — all live in
environment variables / local config on the machine. `worker/profiles/` (browser auth) is gitignored.
