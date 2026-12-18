# VPS redundancy results — real carriers + simulated adversity

Execution of `docs/VPS_REDUNDANCY_TEST.md` on the VPS stage. Throughput/RTT/byte-exactness were
measured against the **real** Kontur and Jitsi carriers (credentials/endpoints in the local `env`,
never committed). Death, degradation and network fluctuation were injected at the **transport layer**
only — the fault wrapper in `transport::fault`, which wraps any `Link`. No Kontur room was ever
provisioned: the live runs reuse an existing room via the worker's historic short.

Placeholders below stand in for private values: `{space}.ktalk.ru/{short}` (Kontur room),
`{jitsi-docker}` / `{jitsi-standard}` (the two Jitsi deployments). Raw logs are kept off the repo.

## What was built

- **`transport::fault`** — `FaultLink` + a shared `FaultState` handle (atomics). Injects, live:
  message loss (egress), added latency + jitter, a token-bucket bandwidth cap, and hard death. A
  `kill()` also wakes a `recv` already parked in the inner link (a real dropped connection errors a
  pending read). Six unit tests, one per fault. `pair_with()` gives a fault-wrapped loopback pair.
- **`manager/tests/redundancy.rs`** — a client+server harness that drives the real `Orchestrator`,
  `Manager`, `Session` and `migrate` over fault-wrapped carriers. The harness is the control-plane
  stand-in (signals both ends to fail over / restore together). Scenarios 4–8, deterministic.
- **`carrier-sfu/tests/redundancy_live.rs`** — the same failover mechanism over the **real** Kontur
  and Jitsi carriers (scenario 5 on the wire).
- **`transport::probe::scenario9_probe_live`** — a live `assess` harness (`#[ignore]`).

All gate-green: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -D warnings`,
`cargo test --workspace`.

---

## Scenarios 1–3 — capability per carrier (real traffic)

Reused Kontur room; ephemeral Jitsi rooms on operated deployments. 20 TCP round trips, then 8 MiB up
and 8 MiB down through `relay::forward`/`serve`; every transfer asserted byte-exact.

### 1. Kontur (reused room, two anonymous guests)

| mode | join | RTT median (max) | throughput up / down | bytes |
|------|------|------------------|----------------------|-------|
| VP8 (default) | 1.8 s | 48 ms (50 ms) | **9.3 / 10.1 Mbit/s** | exact |
| DataChannel | 1.7 s | 74 ms (76 ms) | 4.5 / 4.8 Mbit/s | exact |

VP8 is ~2× the DataChannel per room at roughly half the RTT, confirming it as the Kontur default. The
10-room fleet figure (**~110 Mbit/s aggregate, 10/10 byte-exact**, reused rooms) stands from
`docs/KONTUR_RESULTS.md`; the single-room live run above re-confirms the per-room path today.

### 2. Jitsi (ephemeral rooms, two deployments)

| deployment | layout | join | RTT median (max) | throughput | bytes |
|------------|--------|------|------------------|------------|-------|
| `{jitsi-standard}` | standard | 1.4 s | 69 ms (77 ms) | 4.0 / 3.8 Mbit/s | exact |
| `{jitsi-docker}` | docker | 8 s | **1.9 s (9 s)** | 1.1 Mbit/s up, download **stalled** | — |

The standard deployment is healthy. The docker deployment was badly degraded during testing (see
bug #3): huge RTT and the bulk download never completed in 150 s. Same carrier code, same room count
— an environmental fault, which is exactly what the redundancy layer exists to route around.

### 3. P2P — direct, never relayed

Proven by the in-tree tests (run in `cargo test --workspace`):

- `carrier_sfu::p2p::p2p_over_tcp_signaling_roundtrip` — a **real** WebRTC DataChannel between two
  peers, SDP exchanged out of band; the chosen candidate pair is host/srflx, no relay.
- `relay::p2p::upgrade_live_session_to_p2p` — a live session upgrades onto a direct DataChannel and
  the app stream keeps flowing, proving the SFU carried only the SDP, never data.
- `relay::p2p::turn_servers_are_rejected` — a TURN URL is refused **before any connection**, so the
  data path can never be relayed through a third party.

The direct-only guarantee is enforced in code: there is no TURN fallback, so a pair that cannot
hole-punch (symmetric NAT) returns an error from the upgrade and the session stays on its native
carrier — never a relay. The full two-separate-NAT srflx hole-punch needs two hosts behind distinct
NATs and is not stageable on one VPS; the no-relay invariant is the part that matters and it is
proven above.

---

## Scenarios 4–8 — reliability / redundancy (fault wrapper)

Deterministic, over fault-wrapped carriers driving the real orchestration code. Carrier ids map to the
preference order P2P(0) → Kontur(1) → Jitsi(2).

| # | scenario | result |
|---|----------|--------|
| 4 | degradation → **proactive** failover | 0→1 while the old link is still up: all 200 messages byte-exact, in order; interruption **~0.1 ms** (graceful migrate is lossless) |
| 5 | **hard death** → failover | 0→1 and 1→2: stream resumes byte-exact, gap **~1 ms** each; SID + open stream survive |
| 6 | **restoration** up on backoff | started forced onto carrier 1 (0 dead at startup); 0 recovers → migrated **up to 0** on the first backoff tick; stream intact. Cadence 60/120/180/then-300 s unit-proven (`restore_delay`) |
| 7 | **redundancy floor** (3 live) | killed 0 → up on 1; killed 1 → up on 2; **2 of 3 deaths survived**, full outage only when the last carrier died |
| 8 | **fluctuating network** | tunnel stayed up through every regime (RTT distribution below) |

### Scenario 8 — latency under changing conditions

Ping/pong RTT distribution per regime (round-trip-bound, so goodput here reflects latency, not the
bulk ceilings in §1):

| regime | p50 | p95 |
|--------|-----|-----|
| clean | 2.1 ms | 2.6 ms |
| mobile (+20 ms, 15 ms jitter) | 120.6 ms | 134.2 ms |
| congested (2 MB/s cap) | 69.6 ms | 80.6 ms |

p95 tracks p50 closely in every regime — no runaway tail under added latency or a bandwidth cap.

### Scenario 5 on the wire — real Kontur → real Jitsi

`carrier-sfu/tests/redundancy_live.rs` (reused Kontur room, ephemeral Jitsi room):

```
[LIVE] joined real Kontur in 1.84 s
[LIVE] 32 KiB byte-exact over real Kontur (VP8)
[LIVE] Kontur died → failed over to real Jitsi in 1.82 s
[LIVE] 32 KiB byte-exact over real Jitsi after failover — session + stream survived
```

Hard death injected at the transport layer (no room teardown), the live session migrated onto a
different real carrier, and the same stream resumed byte-exact. The ~1.8 s failover is the Jitsi room
**join** time; the migrate itself is sub-millisecond once the new link is up (a warm spare carrier
would cut the gap to the migrate alone).

---

## Scenario 9 — probe classification (live)

`transport::probe::assess` on the VPS, with the foreign/domestic anchors routed to an unrouted
TEST-NET address (RFC 5737) to simulate a whitelist — DNS untouched:

| condition | foreign | domestic | dns | state |
|-----------|---------|----------|-----|-------|
| open network | Answered | Answered | Answered | **Healthy** |
| foreign anchors blocked | TimedOut | Answered | Answered | **Filtered** |
| all six anchors blocked | TimedOut | TimedOut | Answered | **DnsOnly** |

All three transitions classified correctly on the live network.

---

## Bugs found

### 1. mux abrupt-failover dropped queued records (FIXED)

**Severity: high — broke hard-death failover entirely.** On `Session::migrate`, the writer drains
records queued at that instant and sends them on the **old** link (lossless when it is still up, per
the graceful handover). When the old link was already dead (hard death), the send failed and those
records were **silently discarded** — never re-driven onto the new link. A message queued across the
failover window never arrived, and the session hung waiting for it.

*Smallest repro* (`mux_survives_hard_death_migrate`): two sessions over one link; send `"pre"` (ok);
`kill` the link; migrate both ends onto a fresh link; send `"post"` → never delivered before the fix.

*Fix*: `send_batches` now returns how many leading records crossed; the migrate arm re-drives the
undelivered tail onto the new link, re-sealed at the new epoch (the peer saw none of them on the dead
link, so no duplicate). `mux/src/lib.rs`.

### 2. Fault wrapper didn't unblock a parked recv on kill (FIXED in the new wrapper)

A `recv` already awaiting inside the inner link was not released by `kill()` (a loopback channel never
closes), so mux's abrupt-failover path — which keys on a `recv` error — never fired and the reader
blocked forever. A real carrier errors a pending read when the connection drops; the wrapper now
mirrors that via a `Notify`. Without this fix the simulation would have masked bug #1 as a hang.

### 3. Jitsi docker deployment degraded during testing (open, environmental)

`{jitsi-docker}` showed ~1.9 s RTT and a bulk download that stalled past 150 s, while
`{jitsi-standard}` was healthy at ~69 ms with the same carrier code. Not a code defect — likely server
load or a UDP/TURN-path issue on that host. Recorded because it is a real reliability signal: the
redundancy layer treats such a carrier as degrading/dead and routes around it (the live failover test
targets the healthy deployment).

---

## Deferred / not stageable here

- **Full two-NAT P2P srflx hole-punch** needs two hosts behind distinct NATs with real STUN; the
  no-relay invariant (the security-critical part) is proven in-tree (§3).
- **Restoration real-time cadence** (1→2→3→5 min) is exercised on a virtual clock; the live failover
  proves the migrate itself over real carriers.
- **40-minute Kontur meeting cap** (from `KONTUR_RESULTS.md`) still applies to a single long-lived
  room; the redundancy layer's restoration/failover is the mitigation once the control plane lands.

## Reproduce

```sh
# unit + deterministic reliability harness (no network)
cargo test --workspace
cargo test -p mistilteinn-manager --test redundancy -- --nocapture

# live, reusing an existing Kontur room (never provisions one)
set -a; . ./env; set +a
KONTUR_ROOM_URL=https://{space}.ktalk.ru/{short} \
  cargo test -p mistilteinn-carrier-sfu --test kontur_live -- --ignored --nocapture
KONTUR_ROOM_URL=https://{space}.ktalk.ru/{short} \
  cargo test -p mistilteinn-carrier-sfu --test redundancy_live -- --ignored --nocapture

# live probe classification (toggle /etc/hosts anchors to simulate a whitelist)
cargo test -p mistilteinn-transport scenario9_probe_live -- --ignored --nocapture
```
