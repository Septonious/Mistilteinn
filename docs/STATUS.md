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

### Progress (2026-12-17): in progress, no live link yet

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
- **Open:** on both servers ICE, DTLS and SCTP (`Established`) come up, then the bridge never
  announces a DataChannel and `connect` times out after 40 s. Two untested explanations: the bridge
  expects the client to open the channel (one `create_data_channel` call), or it does not activate an
  endpoint without media (ANet negotiates audio and sends Opus silence every 20 ms).
- To see the stages: `RUST_LOG=warn,mistilteinn_carrier_sfu=info,rtc_sctp=debug` with the live test.
- Not measured yet: whether the bridge drops messages under bulk load. The link closes on a gap; if
  that happens, add windowed flow control.

Then **Kontur**: the `worker/` provisions/reuses rooms (needs credentials via `KONTUR_*` env, never
committed), and native webrtc-rs + **ktalk** signaling joins them anonymously for the data path.

Validate on live servers (not determinable offline): the Jitsi/ktalk signaling, the `EndpointMessage`
framing, and the worker's `VALIDATE-LIVE` flows. Measure real RTT/throughput via the estimator.

## Secrets policy

No credentials, space ids, Jitsi/Kontur domains, VPS addresses, or emails in the repo — all live in
environment variables / local config on the machine. `worker/profiles/` (browser auth) is gitignored.
