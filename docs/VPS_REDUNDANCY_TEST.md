# VPS stage — real carrier tests + reliability/redundancy proof

This is the live-execution handoff. The core, all three Phase-1 carriers, continuity, failover,
restoration and the network probe are on `main` and gate-green (fmt, clippy `-D warnings`,
`cargo test --workspace`). Your job: **prove the architecture's capabilities, reliability and
redundancy with real traffic and simulated adversity** — no real room reprovisioning, only simulation.

## Ground rules (do not skip)

- **Never publish private data.** No real Kontur spaces/subdomains, domains, VPS addresses, accounts
  or emails in the repo. Use placeholders in committed docs/tests (`{space}.ktalk.ru`, `{domain}`).
  Real values go in env / local config only; `worker/profiles/` stays gitignored.
- **Commit author** neutral: `Mistilteinn Dev <noreply@mistilteinn.local>` (keep the owner's email out
  of history). End commits with the Co-Authored-By / Claude-Session lines this session uses.
- **No real reprovisioning.** Do **not** create/destroy/renew real Kontur or Jitsi rooms to simulate
  death. Simulate at the transport layer (below).
- Requalify after each step: `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D
  warnings`, `cargo fmt --all -- --check`.

## What's on main to build on

- Carriers (all implement `manager::Carrier`): `carrier_sfu::KonturCarrier`, `carrier_sfu::JitsiCarrier`.
  P2P is an upgrade, not a `Carrier`: `relay::p2p::upgrade_to_p2p` + `MuxSignaling`.
- Selection/health: `router::{select, CarrierDesc, CarrierHealth, CarrierScope, Conditions}`.
- Orchestration: `manager::orchestrator::Orchestrator` — `failover()` (down), `try_restore()` (up),
  `run_restoration()` (1→2→3→then-5min backoff). Reuses `mux::Session::migrate` (SID + streams
  survive a Link swap).
- Data path: `relay::{serve, forward}` (TCP-over-MT/1), `mux::Session`.
- Network probe: `transport::probe::assess` — 6 concurrent TLS handshakes (google/yahoo/microsoft vs
  dzen/vk/mail), 500 ms, DNS fallback → `NetworkState` {Healthy, Filtered, DnsOnly, Offline}.
- Existing Kontur VP8 knobs (env): `KONTUR_MODE=datachannel|vp8`, `KONTUR_VP8_BPS`,
  `KONTUR_VP8_WINDOW`, `KONTUR_VP8_LOSS`, `KONTUR_VP8_JITTER`.

## Step 1 — a fault-injection Link wrapper (simulation primitive)

Add a `Link` wrapper that wraps any inner `Link` and injects, controllable at runtime:
- **packet/message loss** (drop a fraction of sends/recvs),
- **added latency / jitter** (delay before forward),
- **bandwidth cap** (token-bucket on bytes/s),
- **hard death** (from a flip, every `send`/`recv` returns `Err(Closed)` — simulates a carrier dying
  with no room teardown),
- **degradation** (raise loss + latency to a configured level).

Drive it from a shared handle (e.g. `Arc<FaultState>` with atomics / a watch channel) so a test can
flip conditions mid-session. Keep it loopback-testable; unit-test each fault. This is the one piece
that lets you simulate death/degradation **without** touching real rooms.

## Step 2 — a test harness binary

A client+server harness wiring real carriers through the fault wrapper into `Orchestrator` + `relay`:
- Build `KonturCarrier` / `JitsiCarrier` from env/local config (real creds, never committed).
- Wrap each carrier's Link in the fault wrapper.
- Client and server each run an `Orchestrator`; drive transitions on injected events (the harness is
  the stand-in for the not-yet-built control-plane coordination — it signals both ends to migrate
  together). Move real TCP through `relay::forward`/`serve` and verify bytes end-to-end.

## Step 3 — scenarios to measure (all modes)

Per carrier, record throughput (down/up), idle + loaded RTT (p50/p95), loss survived, byte-exactness:

1. **Kontur** — VP8 mode (default) and `KONTUR_MODE=datachannel`; single room and the multi-room
   fleet (aggregate throughput). Re-confirm the earlier ~110 Mbit/s fleet figure.
2. **Jitsi** — DataChannel mode and VP8 mode; one instance and multiple instances.
3. **P2P** — real two-NAT hole-punch with STUN. **Prove it is direct**: assert the selected ICE
   candidate pair is host/srflx, **never relay**, and that the SFU carries only the SDP (no data
   bytes). Confirm a symmetric-NAT pair fails the upgrade and stays on the native carrier (no relay).

Then the reliability/redundancy scenarios (fault wrapper):

4. **Degradation → proactive failover.** Degrade the active carrier (rising loss/RTT); confirm the
   orchestrator fails over before it dies; measure the interruption and that the inner TCP survives.
5. **Hard death → failover.** Flip the active carrier to dead mid-transfer; confirm failover to the
   next-best, session + open streams survive, bytes resume (measure gap). Repeat across the order
   P2P→Kontur→Jitsi.
6. **Restoration.** Force start on a less-preferred carrier (preferred flipped dead at startup), then
   recover the preferred; confirm `run_restoration` migrates up on the backoff and tears down the
   worse carrier. Verify the 1→2→3→5 min cadence (use a shortened schedule for the test run).
7. **Redundancy floor.** With N carriers live, kill one at a time; confirm ≥N−1 keep the tunnel up
   and throughput degrades gracefully, never a full outage until the last dies.
8. **Fluctuating network.** Sweep bandwidth/RTT/loss over a session (netem on the real NIC and/or the
   fault wrapper); record latency distributions and goodput, not just peak.
9. **Probe classification (live).** Confirm `assess` returns Healthy on the open VPS; simulate a
   whitelist by blocking the foreign hosts (iptables) → expect Filtered; block all six → DnsOnly.

## Deliverable

`docs/VPS_REDUNDANCY_RESULTS.md` (placeholders only): a table per carrier/mode with the metrics above,
failover/restoration interruption times, the redundancy-floor result, the P2P direct-path proof, and
any bugs found (open issues, with the smallest repro). Keep raw logs out of the repo.
