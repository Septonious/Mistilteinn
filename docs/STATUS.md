# Mistilteinn — build status & next steps

Carrier-agnostic transport framework. User traffic rides **legitimate** carriers (WebRTC SFU
conferences — Jitsi, Kontur — plus IMAP signaling and, later, MultiDNS / VK-TURN), never a custom
fingerprintable protocol. Everything is framed in the unified **MT/1** format with minimal overhead.

## Workspace (all offline-buildable, built and tested)

| Crate | What it is |
|---|---|
| `core` | MT/1 crypto record layer (ChaCha20-Poly1305, 8-byte data tag / 16-byte control tag, sliding replay window), wire framing (batch + control TLVs), Noise NKpsk0 handshake, secret-derived record roots, UID32/SID32. |
| `transport` | `Link` trait (carrier-agnostic reliable message channel) + loopback; **passive estimator** (latency/capacity, ported from ITOM `engine/estimate`); **active probe/classifier** (Healthy/Filtered/DnsOnly/Offline). |
| `mux` | MT/1 stream multiplexer over one Link (OPEN/CLOSE/RESET, coalescing writer, HOL-free reader). |
| `router` | Carrier selection (hierarchy + hardening: filtered drops foreign, UDP-blocked drops UDP carriers, MultiDNS failure-mode-only with an IMAP-feedback exception) + health (simplified ITOM conductor). |
| `carrier-sfu` | `DataChannelLink`: an MT/1 Link over a WebRTC DataChannel (webrtc-rs 0.21). `jitsi` = the Jitsi carrier (see below). `p2p` module = local loopback test harness only (direct IP links are impossible under ASN whitelisting). |
| `relay` | TCP-over-MT/1: client `forward()` + server `serve()`, one connection = one mux stream. |
| `manager` | `Carrier` trait + `Manager::establish()` — ranks carriers via the router, connects the best that connects. |
| `worker/` | Kontur Chromium provisioning worker (Node/Playwright): hands the server stable room URLs over a stdin/stdout JSON control protocol. `baseline-oneshot.cjs` is the proven flow; `roomcache.cjs` the pure lifecycle logic. |

Data-path flow: `probe` → `router.select` → `manager.establish` → `Carrier` → `Link` → `mux.Session`
→ `relay`.

**Tests (2026-12-19, merged SID32 revision):** 147 Rust passed (7 ignored) + 11 Node passed;
`clippy -D warnings` clean; `cargo fmt --check` clean after formatting cleanup; `unsafe`
forbidden in every crate. CPU handshake benchmark and standalone local TCP/SOCKS5 smoke test also passed.
Run: `cargo test --workspace --locked` and `cd worker && node --test`.

## MT/1 authenticated handshake and SID32 revision

The logical session ID is a server-assigned, nonzero 32-bit unsigned integer.
The client authenticates with a unique random per-user PSK and pins the server X25519 public key.
See [MT/1 handshake and SID32 wire](MT1-SID32.md) for the format, compatibility,
credential configuration, and qualification results. Separate-host carrier testing remains pending.

## Proven in-process (no live servers)

Real DTLS/SCTP DataChannel over a localhost PeerConnection pair carrying MT/1 both ways; TCP tunnels
end-to-end through the mux over a Link; router selection + failover; estimator KATs.

## Done — Jitsi SFU carrier (DataChannel)

`carrier-sfu/src/jitsi.rs`: joins a Jitsi room anonymously (XMPP over WebSocket, focus, MUC,
Jingle), opens the bridge DataChannel itself, and relays MT/1 batches to the other occupant as
`EndpointMessage`s with a 128 KiB acknowledged window. Implements `manager::Carrier`. Live on two
self-hosted deployments: ~5.5 Mbit/s per room, scaling linearly with rooms (75.8 Mbit/s with 16).
Details, measurements and the stopped VP8 investigation: [`JITSI_RESULTS.md`](JITSI_RESULTS.md).

Open: what sets the per-room ceiling (read the JVB logs); a single TCP flow is capped at one room's
rate, so going faster per flow needs striping across rooms with resequencing in the mux.

## Next milestone — Kontur

The `worker/` provisions/reuses rooms (needs credentials via `KONTUR_*` env, never
committed), and native webrtc-rs + **ktalk** signaling joins them anonymously for the data path.

Validate on live servers (not determinable offline): the ktalk signaling and the worker's
`VALIDATE-LIVE` flows. Measure real RTT/throughput via the estimator.

## Secrets policy

No credentials, space ids, Jitsi/Kontur domains, VPS addresses, or emails in the repo — all live in
environment variables / local config on the machine. `worker/profiles/` (browser auth) is gitignored.
