# Jitsi carrier: live results

Measured 2026-12-17/18 against two self-hosted Jitsi deployments with anonymous rooms: server 1
(`JITSI_DOMAIN1`, docker-jitsi-meet) and server 2 (`JITSI_DOMAIN2`, package install). Domains and
credentials live in the local `env` file, never in the repo. The carrier ships in **DataChannel
mode only**; the VP8 investigation below was stopped and its code removed.

## DataChannel carrier: how it came up, and what it carries


The carrier is `carrier-sfu/src/jitsi.rs`; the live tests are the ignored tests in
`carrier-sfu/tests/jitsi_live.rs` (run command in its header). Both pass on both servers.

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
- Fixed: bulk transfer. Unpaced, the bridge drops a message after 210-330 KB (47-63 messages) on
  both servers. `JitsiLink` now keeps at most `WINDOW` = 128 KiB of payload unacknowledged; the
  receiver acks cumulatively (`{"t":"ack","a":bytes}`) every 32 KiB and once a second when idle.
  The JVB logs were not read (no shell access to the servers from the dev VPS), so the drop side is
  inferred from our numbering, not confirmed in JVB.

  Steady state for one room: 8 MiB each way through the relay, release build.

  | window | server 1 up / down | server 2 up / down |
  |---|---|---|
  | none | drop after ~240-280 KB | drop after ~300-330 KB |
  | 64 KiB (debug build) | 2.9 / 2.9 Mbit/s | 2.5 / 2.4 Mbit/s |
  | 128 KiB | 5.5 / 5.6 Mbit/s | 5.2 / 5.3 Mbit/s |
  | 256 KiB | 5.0 / 5.5 Mbit/s | 4.7 / 4.9 Mbit/s |
  | 512 KiB | drop after 212 KB | drop after 263 KB |

  So one room carries about **5.5 Mbit/s (0.7 MB/s)**. The ceiling is the same at 49 ms and 91 ms
  round trips and does not rise with the window, so it looks like a rate cap, cause not yet known.
- Multi-room (ignored test `multi_room`, release build): both ends join N rooms at once, one MT/1
  session per room, 2 parallel 4 MiB uploads per room, flows assigned to rooms round-robin (each
  flow stays on one room, so no resequencing). Upload direction only.

  | rooms (server 1 + server 2) | all joined in | per room, Mbit/s (s1 / s2) | aggregate |
  |---|---|---|---|
  | 1 + 1 | 1.3 s | 5.6 / 5.1 | 10.2 Mbit/s |
  | 2 + 2 | 2.0 s | 5.6 / 5.1 | 20.4 Mbit/s |
  | 3 + 3 | 2.3 s | 5.6 / 5.0 | 29.6 Mbit/s |
  | 4 + 4 | 2.1-2.3 s | 5.6 / 5.2 | 41.2-41.4 Mbit/s (one run: 19.6, see below) |
  | 8 + 8 | 2.9 s | 5.5 / 4.8 | 75.8 Mbit/s |

  Capacity scales linearly with rooms; no room stalled or dropped. One misbehaving room in 1 of 3
  runs at 4 + 4: server 1 room 2 ran at 2.4 Mbit/s (27.4 s instead of 12 s), which halved that run's
  aggregate. Likely a lost ack leaving the window shut until the 1 s idle ack, so the receiver now
  also acks every 200 ms whenever it has unacknowledged bytes. Since then: three 4 + 4 runs at
  38.4-41.0 Mbit/s and one 8 + 8 run at 62.2 Mbit/s, no room stalled (in the 8 + 8 run all of
  server 2's rooms ran at 3.9-4.3 Mbit/s together, i.e. that server was slower, not one room).
- Design consequence: one flow is capped at one room's ~5.5 Mbit/s. Exceeding that needs striping a
  flow across rooms, which needs resequencing in the mux (not built; to be designed).
- Unanswered: what sets the ~5.5 Mbit/s per-room ceiling (the JVB logs were not read; check them
  with `docker logs` for the JVB container on server 1 and `/var/log/jitsi/jvb.log` on server 2), and
  whether JVB treats a data-only endpoint (no audio track) differently.
- To see the stages: `RUST_LOG=warn,mistilteinn_carrier_sfu=info,rtc_sctp=debug` with the live test.


## VP8 data plane: investigated, not shipped

Goal: carry MT/1 inside a VP8 video track, for Jitsi deployments that do not allow the DataChannel,
and possibly to get past the per-room ceiling. Stopped on 2026-12-18 in favour of the proven
DataChannel route; no VP8 code is in the repo. The gate code is in git history at commit `8297fdf`
(part of `main`'s history); the later standalone plane was never committed.

What was established:

- **Jicofo accepts a webrtc-rs VP8 source and the bridge forwards it** (gate, both servers). The
  endpoint answered the offered `video` content (VP8 only, Unified Plan, one video m-line) next to
  the data channel, announced its source as `<nick>-v0` in `session-accept` and unmuted in presence
  (`SourceInfo`), and sent a 16x16 black VP8 keyframe every 100 ms. The peer's `on_track` fired and
  received that RTP: payload type 100, ~10 packets/s, 34 bytes each.
- **Forwarding needs `ReceiverVideoConstraints`, which needs a bridge channel.** With the same gate
  code on server 1, the peer received no RTP at all when the constraints message was not sent, and
  received it when it was. That message goes over the bridge channel (DataChannel or Colibri
  WebSocket); a DataChannel-free endpoint has no way to send it. So a "standalone" VP8 carrier for
  deployments without the DataChannel would also need the Colibri WebSocket (which our servers do
  not offer) or some other way to request video.
- A standalone attempt (video section only, no data section; data, acks and handshake inside VP8
  frames; go-back-N retransmission; GCC pacing on TWCC) got Jicofo's full acceptance (both
  sources announced to the other side via `source-add`, no errors) but no forwarded RTP, consistent
  with the point above.
- webrtc-rs maps an RTP SSRC the SDP did not declare to a track only when the connection has
  exactly one media transceiver, so adding audio would require applying Jicofo's `source-add` by
  renegotiation.
- Design notes taken from ANet (`contrib/docs/wrtc.video.ru.md`): every packet should parse as a
  VP8 keyframe (interframes are dropped by JVB after a loss until the next keyframe); keep packets
  under ~1260 bytes; ANet requests `maxHeight` 1080 via `ReceiverVideoConstraints` over Colibri
  WebSocket or DataChannel, i.e. it also relies on a bridge channel.
- Not measured: VP8 throughput (the standalone plane never carried data).
