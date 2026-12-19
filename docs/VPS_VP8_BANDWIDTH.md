# VPS stage — VP8 bandwidth lift (ANet-derived)

Goal: find how far the VP8+DataChannel carrier's **per-room and aggregate throughput** can rise, and
at what latency cost, by applying the field-hardened levers from ANet's `wrtc.video.ru.md`. Our
current VP8 path deliberately self-limits, so most headroom is ours to unlock. Measure each lever's
delta so we keep only what pays off. Applies to Kontur now and to the unified Jitsi VP8 path next.

## Why we're low today (baseline facts, `carrier-sfu/src/vp8.rs`, `jitsi.rs`)

- **Keyframe claims 16×16.** The prefix ends `… 9d 01 2a 10 00 10 00` (dims 16×16). JVB's
  `BitrateController` allocates bitrate to the *claimed* resolution, so a 16×16 track is throttled
  hard. ANet claims **1920×1080** precisely to stop this — the single biggest lever.
- **Sender self-paced at `TARGET_BPS = 12_000_000`.** Our ~11 Mbit/s/room is this cap, not JVB's.
- **No TWCC / transport-cc feedback.** Without it JVB's bandwidth estimate stays conservative; ANet
  runs `bwe_mode = "twcc"` to push the estimate up (floor `jvb_bwe_bps >= 50_000_000`).
- **`ReceiverVideoConstraints`** (`jitsi.rs`) sends `maxHeight` but no `assumedBandwidthBps`, and
  `videoType` is `camera`. ANet uses `assumedBandwidthBps = 100_000_000` + `videoType = "desktop"`.
- **No `SO_RCVBUF`/`SO_SNDBUF` tuning.** At high rate the 416 KiB default overflows → TCP-over-tunnel
  retransmit storms. ANet sets 8 MiB.

## Levers to apply, in order of expected impact — measure the delta after each

1. **1080p keyframe header.** Change the keyframe dimensions to 1920×1080. Reference ANet frame tag:
   `0x30, 0x01, 0x00, 0x9d, 0x01, 0x2a, 0x80, 0x07, 0x38, 0x04` (`0x0780`=1920, `0x0438`=1080, P=0).
   Keep our VP8 payload descriptor + the sequence/tail layout; only the claimed dimensions change.
   Re-verify `unpack()`/`is_valid_vp8_frame_header()` still locate the sequence by the `9d 01 2a`
   start code. **Keyframe-only stays mandatory** (no P-frames — a single loss makes JVB drop all
   P=1 frames for 9–11 s).
2. **ReceiverVideoConstraints + source type.** Add `assumedBandwidthBps: 100_000_000`, set
   `videoType: "desktop"` (both the `SourceInfo` presence and the constraints), keep a high
   `maxHeight`. Resend ≤ once / 5 s; startup retries ~30 × 100 ms until the first frame forwards.
3. **TWCC / transport-cc.** Register RTCP SR/RR + NACK + TWCC sender/receiver (~20 ms feedback) and
   advertise `transport-cc` in the Jingle/SDP for video (and Opus). This is what lets JVB's estimate
   climb; without it the 1080p claim alone may still be BWE-limited.
4. **Raise the send rate.** With 1–3 in, lift `TARGET_BPS` (env `KONTUR_VP8_BPS`) and find the
   single-room ceiling JVB will forward byte-exact. Keep `MAX_BPS = 100_000_000` as the hard cap.
5. **EDT adaptive pacer.** Replace the flat pace with ns/byte pacing (ANet: downlink ~80 ns/B, uplink
   ~90 ns/B) under a ~1.5 ms coalescence horizon, with AIMD backoff (floor ~160 ns/B ≈ 50 Mbit/s) on
   loss. This sustains the higher rate without bursting the socket buffer.
6. **8 MiB socket buffers.** Set `SO_RCVBUF`/`SO_SNDBUF = 8 MiB` on the WebRTC UDP sockets.

## Guard rails (do not regress)

- **Byte-exactness** end-to-end and **loss survival** (re-run the 5 % bidirectional loss case) after
  every lever — the DataChannel repair leg must not saturate (retransmit ≈ loss% × VP8 rate).
- Keyframe-only; no P-frames. Keep the tail-mirror / idle-keepalive behaviour.
- The latency-vs-throughput trade is the whole point: record **both** idle and loaded RTT (p50/p95),
  not just Mbit/s. We earlier chose a latency-tuned ~11 Mbit/s on purpose; this stage tells us the new
  trade curve so we can re-choose.

## Method & deliverable

Measure a **baseline** first, then apply levers 1→6 cumulatively, recording after each: single-room
down/up throughput, idle + loaded RTT p50/p95, loss survived, byte-exact yes/no. Then the **10-room
fleet** (5+5) aggregate at the chosen setting. Note which lever gave which gain.

Write `docs/VPS_VP8_BANDWIDTH_RESULTS.md` (placeholders only — no real spaces/domains/creds; neutral
commit author; no reprovisioning of real rooms) with the per-lever table, the recommended production
setting (rate + pacing) and its latency cost, and whether any lever must be gated per-network
(e.g. high rate only on a healthy path). Keep raw logs out of the repo.
