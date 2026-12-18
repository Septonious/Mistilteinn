# Kontur: results and status

Kontur Talk (`*.ktalk.ru`) is a Jitsi fork. Two parts: the **provisioning worker** (Playwright,
drives the web UI to hand out room URLs) and the **native carrier** (webrtc-rs joins the room and
carries traffic). Credentials and space subdomains live in the local `env` file, never in the repo.
Measured against the user's two Kontur accounts (5 spaces each, 10 total).

## Provisioning worker — working

`worker/worker.cjs`:

- **Dynamic space discovery.** After login the account lands on a "choose a space to enter" chooser
  listing every space (`<sub>.ktalk.ru`). The worker reads all of them; a single-space account that
  lands straight on its space works too.
- **Deterministic stable rooms, no UI creation.** A Kontur room short is just a free-form path —
  `GET /api/rooms/{anything}` resolves any name anonymously (`conferenceId = {short}_{hash}`,
  `allowAnonymous: true`), even a short that was never "created", and the 40-minute cap ends a
  *meeting*, not the room name. So the worker no longer clicks "Start quick call": it derives one
  **stable short per space** (`mt1` + a hash of the space host) and hands out
  `https://{space}.ktalk.ru/{short}`. The URL is identical across restarts, so the worker never
  breeds a new room and client and server always target the same one. Room creation and the
  dead/recycle dance are gone (a named room is never dead).
- **Multiple accounts.** `KONTUR_ACC<N>_MAIL` + `KONTUR_COMMON_PASSWORD`, one persistent Chromium
  context per account; login persists under `profiles/<account>`.

Live: account 1 logged in, discovered its **5 spaces**, and `list` returned the same 5 stable room
URLs on every restart (verified identical across two runs). Login still needs the browser only to
discover spaces, not to make rooms.

## Native carrier — DataChannel, working and measured

`carrier-sfu/src/kontur.rs`. Kontur is a Jitsi fork, so the carrier is the Jitsi carrier
(`carrier-sfu/src/jitsi.rs`, DataChannel) plus a small anonymous REST bootstrap. The shared join
path is factored into `jitsi::join_room(&Join)`; the Kontur carrier only builds the `Join`
differently. Live test: `carrier-sfu/tests/kontur_live.rs` (`KONTUR_ROOM_URL=… cargo test … --test
kontur_live -- --ignored`).

### What was wrong in the plan, and the fixes (all found live)

- **The WebSocket endpoint.** `GET /xmpp-websocket?room=…&token=…&lists=true` returns **HTTP 200,
  not a 101 upgrade — even with the token** (this was the earlier dead-end). The form that upgrades
  is the priority one: `wss://{space}.ktalk.ru/jitsi/xmpp-websocket?room={conferenceId}&sessionToken={token}`
  → **101 Switching Protocols**. (The REST prefix was already known-good: `POST /api/authorize/session`
  with a 15-char `anonymousSecret` → token, then `GET /api/rooms/{short}` → `conferenceId`.)
- **Bogus `srflx` candidate.** Kontur's JVB advertises the real bridge as a `typ host` candidate and,
  next to it, a `typ srflx` candidate whose *mapped* address is `127.0.0.1` (its `raddr` is the true
  public IP — a misconfigured STUN mapping). The Jitsi carrier preferred `srflx`, so it bound ICE to
  loopback and every packet to the public bridge failed `EINVAL`. Fixed in `bridge_addr`: ignore
  non-routable (loopback / unspecified) candidates when choosing the address to route to. Jitsi is
  unaffected (its `srflx` is the public address). Regression-tested in `jitsi::tests`.
- **XMPP domains.** `meet.jitsi` / `muc.meet.jitsi` / `focus.meet.jitsi` (the docker-jitsi internal
  domains) are correct — the join did **not** stall after the upgrade; focus, MUC and
  `session-initiate` all worked on the first try. Overridable in `KonturConfig` if a deployment
  differs.
- **Kontur STUN** (`stun:stun1.ktalk.host:34788`, `stun:stun3.ktalk.host:34788`) is passed to the
  PeerConnection.

### Measured (two anonymous endpoints, one room, through the relay)

One room, DataChannel, 128 KiB window, 8 MiB each way, release build:

| | join | TCP round trip, median (max) | bulk up / down |
|---|---|---|---|
| Kontur, one room | 1.2–2.7 s | ~48 ms (50 ms) | **5.8 / 5.9 Mbit/s** |

So one Kontur room carries ~5.8 Mbit/s — essentially the same ceiling as self-hosted Jitsi
(~5.5 Mbit/s), so the per-room cap is not lower on Kontur and the DataChannel path is sufficient.
Aggregate scales with rooms (10 available), as on Jitsi.

Known limitation (not fixed; a test artifact of reusing a room): if a prior endpoint crashed without
leaving cleanly, its presence lingers in the MUC for a few seconds, and a new join can get
`session-initiate` before it sees the real peer — the carrier errors "session offered without a
peer". On a clean room it joins first try; the higher layer can retry. Not worth handling until it
proves to be a real problem.

## VP8 bulk + DataChannel control (in progress)

The hybrid the Jitsi VP8 investigation pointed to: a VP8 video track carries the bulk for higher
per-room throughput while the DataChannel carries control (`ReceiverVideoConstraints`, handshake,
acks/retransmits). Target is *stable* extra bandwidth — tuned conservatively to avoid packet loss
and RTT spikes, not peak rate. Selected with `KonturConfig.mode = DataMode::Vp8` (restored from the
Jitsi gate at commit `8297fdf`, adapted to the factored join path).

### Forwarding gate — passed on Kontur

`KONTUR_MODE=vp8` live: both endpoints negotiated the VP8 video next to the DataChannel, announced
their source to Jicofo, sent a 16×16 keyframe every 100 ms, and asked the bridge for the peer's
video over the DataChannel. **Both peers' `on_track` received the forwarded RTP** (payload type 100,
~10 packets/s, matching ssrc) — so Kontur forwards our VP8 exactly as self-hosted Jitsi did, and the
DataChannel comes up alongside it (control channel for the hybrid is in place). This is the
feasibility proof; no data rides the VP8 track yet.

### VP8 data plane — working and measured

`carrier-sfu/src/vp8.rs`. Bulk MT/1 batches ride the VP8 track; the DataChannel carries control and
doubles as the **repair path** (no second ARQ over the video — a lost video packet costs one
DataChannel round trip). Design per the mid-build review: it is still a NAK-ARQ, so the sequencing
(out-of-order arrival, dedup of a chunk that arrives both on video and as a retransmit, in-order
delivery) lives in a pure, unit-tested reassembler.

- **Framing.** Each RTP packet = a 16×16 VP8 keyframe prefix (so the bridge forwards it; the receiver
  finds our header by the `9d 01 2a` start code, surviving any descriptor rewrite) + a 64-bit
  sequence + ≤1000 data bytes. `send` length-prefixes each batch into one byte stream, cut into
  sequenced packets; the receiver reassembles in order and splits the batches back out.
- **Repair.** Receiver cumulatively acks delivered bytes (flow control) and lists gaps over the
  DataChannel; the sender resends those slices over the DataChannel (ordered, lossless).
- **Pacing.** Token-paced to a target rate, **hard-capped at 100 Mbit/s** (`MAX_BPS`), so on a lossy
  path `loss% × rate` stays under the repair leg's ~5.5 Mbit/s. Default 12 Mbit/s (latency-first; see
  the retune below), 1 MiB window. Tunable with `KONTUR_VP8_BPS` / `KONTUR_VP8_WINDOW` (window in KiB).

Measured live, two anonymous endpoints, one room, through the relay (datacenter path, <1% loss),
64 MiB each way to reach steady state:

| tuning | bulk up / down | repair bytes | RTT |
|---|---|---|---|
| 100 Mbit cap, 16 MiB window, CHUNK 1000, per-packet pacing | 13.7 / 14.9 Mbit/s | 0 | flat |
| + CHUNK 1160 + batched pacing (**current**) | **19.9 / 21.6 Mbit/s** | **0** | flat |

Findings:

- **The bridge's BWE opens under the all-keyframe stream** — it does *not* throttle the abnormal
  shape. The earlier ~5 Mbit/s was our over-small flow-control window, not JVB.
- **~3.7× the DataChannel** (21.6 vs 5.5 Mbit/s per room), zero loss, flat RTT. Nothing broke pushing
  toward the 100 Mbit/s cap: the ceiling is **our sender** (one `write_rtp` per packet), not the
  bridge and not loss. Two cheap wins took it from ~15 to ~21 Mbit/s: larger packets (CHUNK 1160,
  still MTU-safe) and batching the pacing sleeps (a sub-ms `tokio::sleep` rounds up to ~1 ms, which
  had capped the packet rate). Past ~21 Mbit/s would need parallel tracks or a webrtc-driver change
  — not worth it for a tunnel, and the 100 Mbit/s hard cap stands regardless.
## Cellular model: packet loss and unstable RTT

Loss and latency spikes are injected at the sender, per direction, by env knobs (both default off):
`KONTUR_VP8_LOSS` (forward-path drop rate, %) and `KONTUR_VP8_JITTER` (occasional latency-spike
ceiling, ms). A dropped packet is still cached, so it takes the exact repair path a real loss would.

The first sweep exposed a hard failure, since fixed:

- **Tail-loss deadlock (fixed).** Below 5% loss the transport *died* — both peers connected, then
  zero bytes moved. The receiver only saw a gap when a packet was buffered *above* it, so a loss with
  nothing after it (the mux's request→reply handshake pauses after its first packet) was never
  detected or repaired. Bulk streaming hid it; the startup handshake did not. Fix: when idle the
  sender sends its **high-water mark** (`vhigh`) over the reliable DataChannel, so the receiver always
  sees a missing tail — including a lost first packet. It also unblocks a full window faster.
- **Repair-storm guard (fixed).** Each gap is now re-requested at most once per 250 ms (> RTT) and
  capped per retry, so repairs already in flight are not re-sent in a storm that floods the repair
  leg and starves flow-control acks.

With both fixes, measured live (two anonymous endpoints, one room, 8 MiB each way, **loss applied in
both directions**):

| loss | bulk up / down | repair volume | integrity |
|---|---|---|---|
| 0% | 16.4 / 18.0 Mbit/s | 0 | exact |
| 5% | 16.5 / 17.6 Mbit/s | ~433 KB (≈5%) | exact |

At 5% bidirectional loss throughput is **within noise of the lossless path**, repair volume tracks
the loss rate and stays far under the DataChannel's ~5.5 Mbit/s, zero duplicates, byte-exact. Higher
loss and added RTT jitter not yet swept — that is the next probe for the real ceiling.

## Full workflow: a fleet of rooms across both accounts

The real use case, end to end: the worker logs both Kontur accounts in, discovers each account's
spaces, and `worker/fleet.cjs` hands out 5 stable rooms per account (10 total, same deterministic
free-form shorts, spread across each account's spaces). `worker/fleet-measure.sh` then drives a
native tunnel (two anonymous endpoints) over every room and measures bandwidth + RTT, either
sequentially (clean per-room numbers) or concurrently (all 10 at once — the real multi-tunnel load).
16 MiB each way, **1% injected loss per direction**, both accounts logged in fine (account2 from a
fresh headless login).

VP8, 1% loss, 10 rooms (after the latency retune below):

| schedule | per room (up / down) | median RTT | tail (max) RTT | result |
|---|---|---|---|---|
| sequential | 10.8–11.0 / 10.9–11.3 Mbit/s | 45–91 ms | median + 1–3 ms | 10/10 exact |
| concurrent | 10.8–11.0 / 11.1–11.3 Mbit/s | 43–70 ms | median + 1–2 ms | 10/10 exact |

**~110 Mbit/s aggregate** across 10 rooms, concurrent as steady as sequential, every transfer
byte-exact. The per-room median varies with the path/bridge instance (45 vs 70 vs 91 ms); the point
is the **tail is flat** — max within a couple of ms of median, no spikes.

### Latency retune: stabilising p95 / tail

The first pass ran hotter — ~17 Mbit/s per room (~170 Mbit/s aggregate) but with tail spikes to
~250–290 ms under 1% loss. The spikes were a *tail-loss* artifact: the probe phase sends one small
message then waits, so each probe is a burst tail with nothing behind it to reveal its loss; the
receiver only noticed via the high-water / need-retry timers (~100 + 80 ms) plus a repair round trip.
Three changes, trading peak throughput for a flat tail (the stated priority):

- **Tail mirror.** When the sender goes idle it mirrors the last packet onto the *reliable*
  DataChannel (once per tail). A latency-sensitive message — always the tail of a burst — then
  arrives in ~1 RTT even if its lone video copy was lost, with no detection wait. This alone removes
  the spikes: tail RTT drops from ~250 ms to median + 1–3 ms.
- **Lower default rate**, 20 → 12 Mbit/s target (~11 Mbit/s goodput/room). Ten rooms still clear
  ~110 Mbit/s aggregate, with shorter queues and so steadier latency.
- **Tighter repair timers** (need-retry 80 → 40 ms, keepalive/high-water 100 → 50 ms, backoff
  250 → 150 ms) so the gaps the mirror does not cover are repaired well inside a probe interval.

`KONTUR_VP8_BPS` still raises the rate per room when a path can take it, but latency stability is the
default.

DataChannel baseline, same fleet (sequential; SCTP is reliable, so loss is absorbed in-stream):

| schedule | per room (up / down) | median RTT | tail (max) RTT | result |
|---|---|---|---|---|
| sequential | 5.8–5.9 / 5.8–5.9 Mbit/s | 46–95 ms | tight to median | 10/10 exact |

**VP8 is now the Kontur default** (`from_url` sets `DataMode::Vp8`). Under 1% loss its RTT is both
low and flat — median 43–91 ms by path, tail within a couple of ms of median — matching the reliable
DataChannel's stability (46–95 ms, tail tight) while carrying ~2× the bandwidth per room and ~110
Mbit/s across ten rooms. DataChannel stays available via `KONTUR_MODE=datachannel` (test) or
`KonturConfig.mode = DataMode::DataChannel`.

## Camouflage and reused rooms

- **Natural participant names.** Guests join as a random "First Last" from 100 Cyrillic first names ×
  100 surnames (`names.rs`), set as both the REST display name and the MUC presence nick. A plausible
  participant list ("Кирилл Ермаков") instead of a conspicuous `user1348234`.
- **Ghost-occupant races (fixed).** The peer is no longer taken from MUC presence — a ghost left by a
  crashed session on a reused room is indistinguishable there and races the offer. Instead both ends
  **discover the live peer over the data channel**: broadcast `syn`, take whoever answers `ack`. A
  ghost never answers, so it is never picked, and the offer/presence ordering no longer matters.
