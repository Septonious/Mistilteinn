# VP8 bandwidth-lift results

Execution of `docs/VPS_VP8_BANDWIDTH.md`: a VP8 baseline, the six ANet-derived levers applied
cumulatively, and a mux fair-queueing change, measured on the real Kontur and Jitsi carriers (reused
rooms, no reprovisioning). All values are byte-exact round trips over a full MT/1 session (relay →
mux → VP8 carrier → SFU → back); every row below passed the byte-exact asserts unless marked.

Placeholders only: `{space}.ktalk.ru/{short}` for Kontur rooms, `{jitsi-standard}`/`{jitsi-docker}`
for the two Jitsi deployments. Real endpoints/credentials live in the gitignored `env` and
`worker/profiles/`.

## Method

- `carrier-sfu/tests/common/mod.rs::measure` drives one room: 40 idle ping/pong round trips, then a
  `BULK_MIB`-each-way upload+download through the relay **while a second connection keeps pinging**
  (loaded RTT). It prints `up`/`down` Mbit/s and idle + loaded RTT p50/p95. Byte-exactness is asserted
  on every transfer; a numbering gap closes the link and fails the test.
- Levers are env-gated so the whole cumulative curve is one build:
  `KONTUR_VP8_HD` (1), `KONTUR_VP8_DESKTOP` (2), `KONTUR_VP8_TWCC` (3), `KONTUR_VP8_BPS` (4),
  `KONTUR_VP8_PACER=edt` (5). Lever 6 (8 MiB socket buffers) is a host `net.core.*mem` sysctl, not an
  app knob — this webrtc fork exposes no UDP `SO_RCVBUF`/`SO_SNDBUF` setter (see "Not done").
- Keyframe-only, no P-frames (unchanged). Send rate hard-capped at `MAX_BPS = 100 Mbit/s`.

## Single room — Kontur (JVB), 32 MiB each way

| Config | up Mbit/s | down | idle p50/p95 ms | loaded p50/p95 ms | byte-exact |
|---|---|---|---|---|---|
| baseline (12 M, all off) | 11.0 | 11.2 | 44 / 45 | **4449 / 4494** | ✓ |
| + lever 1 (HD 1080p claim) | 11.1 | 11.2 | 45 / 46 | 4314 / 4461 | ✓ |
| **lever 4 only: rate → 100 M** | **79.8** | **82.4** | 45 / 46 | 587 / 604 | ✓ |
| + levers 1+2 (HD + desktop/assumedBW) | 80.4 | 80.8 | 45 / 46 | 588 / 618 | ✓ |
| + lever 3 (TWCC) | 80.0 | 81.6 | 45 / 45 | 597 / 613 | ✓ |
| + lever 5 (EDT pacer) | 69.1 | 72.2 | 45 / 46 | 673 / 707 | ✓ |
| 100 M + 5 % injected loss | 52.2 | 52.0 | 45 / 46 | 823 / 955 | ✓ |

**Only lever 4 (raise `TARGET_BPS` 12 → 100 M) moves throughput here: 11 → 80 Mbit/s.** On this JVB,
HD, desktop/assumedBandwidth and TWCC add ~0 — the bridge already forwards ~80 Mbit/s with the 16×16
keyframe claim and default BWE, so the ANet hypotheses (claimed-resolution throttle, BWE conservatism)
do **not** bind on this deployment; the limiter was our self-imposed pace cap. The EDT pacer (lever 5)
slightly *lowers* throughput and does not help latency. 5 % loss survives byte-exact (≈52 Mbit/s
effective; repair over the DataChannel).

## Single room — Jitsi standard (`{jitsi-standard}`), 12–24 MiB

| Config | up Mbit/s | down | byte-exact |
|---|---|---|---|
| rate → 100 M | 5.3 | 5.4 | ✓ |
| + HD | 5.3 | 5.4 | ✓ |
| + HD + desktop | 5.3 | 5.4 | ✓ |
| + HD + desktop + TWCC | 4.8 | 5.4 | ✓ |

**This Jitsi hard-caps VP8 at ~5 Mbit/s and no lever lifts it** (consistent with the earlier clean
qualification: standard ~3.7–3.8, docker ~5.3 Mbit/s). The bridge throttles the VP8 allocation
regardless of the resolution claim or transport-cc signalling; TWCC slightly *hurts*. So lever 4 is
the only one that matters where the bridge is permissive (Kontur), and *nothing* helps where the
bridge throttles (this Jitsi).

## Fleet — Kontur, 10 rooms (5 + 5 spaces, both accounts), concurrent

Capped to 50 Mbit/s/room to stay under the 500 Mbit/s aggregate limit; 16 MiB each way; fair-queue on.

- **10 / 10 rooms byte-exact.** ~40 Mbit/s/room achieved (bounded by host CPU + 10 concurrent bulks).
- **Aggregate ≈ 402 Mbit/s up / 411 Mbit/s down.**
- Idle RTT 44 ms/room; loaded RTT ≈ 785 ms/room (each room's bulk loaded *and* the host shared).

## Mux fair-queueing (the loaded-RTT work)

The baseline loaded RTT (4449 ms, and ~590 ms even at 100 M) is **head-of-line blocking**: the relay
dumps the whole bulk into the mux writer's queue ahead of an interactive ping, and the writer drained
it FIFO. Lowering the rate or the flow-control window made it *worse* (256 KiB window → 1616 ms),
because a smaller window just drains the FIFO backlog slower.

Fix (`mux/src/lib.rs::fair_queue`): reorder each drained batch **round-robin across lanes**, one record
per lane per cycle, so a flooding bulk lane cannot block a latency-sensitive lane. Per-lane order is
preserved (stream reliability is per-lane), and control-lane records (OPEN/FIN/MIGRATE) act as
**barriers** so a lane's first data never overtakes its OPEN nor its FIN overtakes its data. Covered by
two unit tests; all 13 mux tests pass.

Measured effect (single room, 100 M): **loaded RTT 587 → 396 ms**, and interactive round-trips per bulk
**13 → 19** (starvation gone). At 12 M: 4449 → 2958 ms.

### Loaded RTT: before this session vs now

Loaded RTT (RTT while a saturating bulk shares the tunnel) was **not instrumented before this
session** — the redundancy and qualification runs recorded only *idle* ping/pong RTT (~44 ms median),
so bulk-contention latency was invisible. This session added the concurrent loaded-pinger to
`common::measure`. The "before" column below is the transport exactly as it stood before this session
(the pre-fair-queue FIFO mux writer; the mux change is this session's only transport change that
affects loaded RTT), measured with the new instrument.

| scenario (Kontur, single room) | idle p50 | loaded p50 — before (FIFO) | loaded p50 — now (fair-queue) |
|---|---|---|---|
| 12 Mbit/s (old default rate) | 44 ms | 4449 ms | 2958 ms |
| 100 Mbit/s | 45 ms | 587 ms | 396 ms |
| 100 Mbit/s + 5 % loss | 45 ms | 823 ms | 593 ms |

Idle RTT is unchanged (~44 ms) throughout — the win is entirely under load. Fair-queueing removes the
FIFO head-of-line backlog; the residual (396 ms) is the shared window/pacing, addressed only by the
future packet classifier below.

### Why it does not reach sub-100 ms

Fair-queueing removes *starvation* but not the *shared flow-control window*: the interactive ping and
the bulk share one carrier-level window (the VP8 track's aggregate in-flight cap) and one paced send
queue, so each ping round trip still traverses the full windowed/paced pipe (≈ window/rate + base RTT,
doubled for the echo). The floor is ~380 ms at 100 M, and it is *best* at the largest window/rate —
there is no throughput↔latency window trade to exploit downward.

Sub-100 ms under a saturating bulk needs the interactive lane to **bypass the bulk's window and
pacing** — i.e. per-stream *priority*, not just fairness.

This priority is **not carrier-specific** (it is not a Jitsi thing): it is the same mux/carrier (Link)
layer for every carrier — Kontur, Jitsi and p2p alike. Classifying which packets are
fast/interactive/lightweight (by protocol, type, size and timing) is the job of the **universal packet
estimator** (`transport::estimate::{Estimator, Kind, Phase}`) feeding the **router**, not of any one
carrier. So per the design it is left as future work for the packet classifier/router rather than
implemented here:

- The estimator classifies each packet/flow (interactive vs bulk) across all Links.
- The mux writer grants the interactive class priority (it already fair-queues lanes; this adds a
  priority tier) **and** a reserved slice of the carrier's send budget.
- The carrier's aggregate flow-control window (which caps bytes onto the one lossy VP8 track, acked at
  the track level, not per mux-lane) exposes a small reserved share for the interactive class so it is
  not gated behind the bulk's in-flight bytes — or interactive rides a separate track.

Fair-queueing (this session) is the fairness half and lives correctly in the mux (carrier-agnostic).
The priority half belongs with the estimator/router and is deferred there.

## Recommended production config

Goal per the owner: **minimise loaded RTT, do not chase per-room throughput.** The counterintuitive
result is that the loaded-RTT-minimising config is also the highest-rate one — lowering rate/window
only makes loaded RTT worse. So:

- `KONTUR_VP8_BPS=100000000` (lever 4) — the one lever that helps, where the bridge permits it.
- Keep the default window (1 MiB); do **not** shrink it.
- Levers 1, 2, 3, 5 **off** — no measured benefit on Kontur, none on Jitsi; EDT and TWCC slightly hurt.
- Fair-queueing is always on (now unconditional in the mux).

Result on Kontur: **~80 Mbit/s single room, idle 44 ms, loaded ~396 ms, survives 5 % loss byte-exact**;
fleet ~40 Mbit/s/room at ~400 Mbit/s aggregate. On a throttling bridge (this Jitsi) VP8 is ~5 Mbit/s
regardless and the rate lever is moot.

**Latency cost of the rate:** idle RTT is unchanged at ~44 ms. Loaded RTT is ~396 ms single room
(down from 4449 ms before fair-queueing) and ~785 ms/room in the 10-room fleet. Sub-100 ms is **not**
reachable with the current single-window/paced carrier — it needs per-stream priority (follow-up).

## Not done / risks

- **Sub-100 ms loaded RTT**: needs per-stream priority / reserved carrier capacity. This is universal
  (all carriers/Links), so it is deferred to the **packet classifier/router** over the
  `transport::estimate` estimator, not implemented here. Fair-queue is the fairness half and lives in
  the mux; the priority half belongs with the estimator/router.
- **Lever 6 (socket buffers)**: the webrtc fork exposes no UDP `SO_RCVBUF`/`SO_SNDBUF` setter; it would
  have to be a host sysctl (`net.core.rmem_default`/`wmem_default`), which was not exercised since the
  bottleneck is HOL/window, not socket buffering — it would not move these numbers.
- **Levers 1/2/3/5 kept in the tree** (env-gated, default off) as measured negatives, not deleted, in
  case another bridge behaves like the ANet one; none is recommended on the two bridges tested.
- Loaded-RTT figures are a worst case: two maxed streams (bulk + continuous ping) on one tunnel. A
  tunnel carrying a single TCP flow, or light interactive traffic, sees idle-level RTT.
- Kontur single-room/fleet throughput is partly host-bound (CPU across 10 concurrent sessions), so the
  per-room fleet number understates a dedicated room.
