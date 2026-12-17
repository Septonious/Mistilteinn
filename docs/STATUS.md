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

### Progress (2026-12-17): link relays through both bridges; bulk transfer fails

Steps 1-3 are written in `carrier-sfu/src/jitsi.rs` (unit-tested offline); step 4 is the ignored test
`carrier-sfu/tests/jitsi_live.rs` (run command in its header), which **still fails** on both servers.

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
- **Open:** under bulk load the bridge drops `EndpointMessage`s; the link sees the gap in its
  numbering and closes ("the bridge dropped a message"). Next: windowed flow control in `JitsiLink`
  (cap unacknowledged bytes, peer acks cumulatively), then measure throughput.
- Questions for analysis: how many bytes or messages pass before the first drop; whether the drop
  is at the bridge's receive or send side (the JVB log at that moment was not captured: no shell
  access to the servers from the dev VPS; read it on the hosts via `docker logs` for the JVB
  container on server 1, `/var/log/jitsi/jvb.log` on server 2); whether JVB treats a data-only
  endpoint (no audio track) differently under load.
- To see the stages: `RUST_LOG=warn,mistilteinn_carrier_sfu=info,rtc_sctp=debug` with the live test.

Then **Kontur**: the `worker/` provisions/reuses rooms (needs credentials via `KONTUR_*` env, never
committed), and native webrtc-rs + **ktalk** signaling joins them anonymously for the data path.

Validate on live servers (not determinable offline): the Jitsi/ktalk signaling, the `EndpointMessage`
framing, and the worker's `VALIDATE-LIVE` flows. Measure real RTT/throughput via the estimator.

## Secrets policy

No credentials, space ids, Jitsi/Kontur domains, VPS addresses, or emails in the repo — all live in
environment variables / local config on the machine. `worker/profiles/` (browser auth) is gitignored.
