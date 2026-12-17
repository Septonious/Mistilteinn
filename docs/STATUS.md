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
- **Open:** the session now stays up but `connect` times out after 40 s. Not yet known whether ICE,
  DTLS, SCTP, the bridge opening the channel, or the `syn`/`ack` exchange stalls. Next: log
  `on_ice_connection_state_change` / `on_connection_state_change` and whether `on_data_channel` fires.
  If it connects but no channel arrives, try creating the channel from our side. Dropping `sctpmap`
  from the accept did not help (tried on server 1 only).
- Not measured yet: whether the bridge drops messages under bulk load. The link closes on a gap; if
  that happens, add windowed flow control.

Then **Kontur**: the `worker/` provisions/reuses rooms (needs credentials via `KONTUR_*` env, never
committed), and native webrtc-rs + **ktalk** signaling joins them anonymously for the data path.

Validate on live servers (not determinable offline): the Jitsi/ktalk signaling, the `EndpointMessage`
framing, and the worker's `VALIDATE-LIVE` flows. Measure real RTT/throughput via the estimator.

## Secrets policy

No credentials, space ids, Jitsi/Kontur domains, VPS addresses, or emails in the repo — all live in
environment variables / local config on the machine. `worker/profiles/` (browser auth) is gitignored.
