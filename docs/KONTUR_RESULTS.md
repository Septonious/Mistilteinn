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

### Next: the VP8 data plane

Carry MT/1 chunks inside the VP8 payload (each RTP packet a standalone keyframe so JVB forwards it;
≤ ~1200 bytes/packet), with an ARQ layer over the lossy/reordering RTP — sequence numbers on the
video, cumulative acks + retransmit requests on the DataChannel — and conservative pacing. Measure
per-room throughput and loss/RTT against the DataChannel's ~5.8 Mbit/s before keeping it.
