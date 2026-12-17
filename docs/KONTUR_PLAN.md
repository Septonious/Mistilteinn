# Kontur carrier — development plan & findings

Handoff for a fresh session building the native Kontur carrier. Read this with `JITSI_RESULTS.md`
(the Jitsi carrier this builds on) and `STATUS.md` (the whole system).

## TL;DR

**Kontur Talk (`*.ktalk.ru`) is a Jitsi fork** (Prosody + Jicofo + JVB). The native carrier is
therefore the **Jitsi carrier** (`carrier-sfu/src/jitsi.rs`, already on `main`, DataChannel mode,
working) **plus a small anonymous REST bootstrap in front of the WebSocket connect**. No account is
needed for the data client — the account is only for the provisioning worker. The bootstrap path is
fully known from ANet's `providers/ktalk.rs` (see References); the earlier "WebSocket returns HTTP
200 not 101 / needs an OIDC id_token" dead-end was from hitting the WS without the session token —
the **anonymous guest flow** below avoids OIDC entirely.

## Architecture (two parts)

1. **Provisioning worker** (`worker/`, done, on `main`): one headless-Chromium context per account,
   discovers each account's spaces from the "choose a space" chooser, provisions **one room per
   space**, and hands out room URLs over a stdin/stdout JSON control protocol. Account-side only;
   **never** joins the data path. 5 + 5 spaces across two accounts = 10 rooms. See `worker/README.md`.
2. **Native carrier** (to build): webrtc-rs joins a worker-provisioned room **anonymously** and
   carries MT/1 traffic over the bridge DataChannel, exactly like the Jitsi carrier.

Handoff between them: the worker returns a room URL `https://{space}.ktalk.ru/{short}`; the carrier
parses `domain = {space}.ktalk.ru` and `short = {short}` and bootstraps from those.

## Anonymous join blueprint (the REST prefix) — exact, from ANet `providers/ktalk.rs`

1. Generate `anonymousSecret`: 15 chars from `[A-Z0-9]`.
2. `POST https://{domain}/api/authorize/session`
   - Headers: `Content-Type: application/json`, `Accept: application/json, text/plain, */*`,
     `Origin: https://{domain}`, `Referer: https://{domain}/{short}`.
   - Body: `{"name":"<random guest name>","anonymousSecret":"<secret>","consentOnCreate":true}`.
   - Response: `{"token":"...","expiresIn":...,"anonymousId":"..."}`.
3. `GET https://{domain}/api/rooms/{short}`
   - Headers: `Authorization: Session {token}`, `Accept: application/json, text/plain, */*`,
     `Origin`/`Referer` as above.
   - Response: `{"roomName":"...","conferenceId":"{short}_{hash}","allowAnonymous":true}`.
4. Connect the signaling WebSocket:
   `wss://{domain}/xmpp-websocket?room={conferenceId}&token={token}&lists=true`
   (ANet also lists a priority form `wss://{domain}/jitsi/xmpp-websocket?room={conferenceId}&sessionToken={token}`;
   the `/xmpp-websocket?...&lists=true` form is what the code uses — try it first.)
5. ICE servers (add to the PeerConnection config): `stun:stun1.ktalk.host:34788`,
   `stun:stun3.ktalk.host:34788`.
6. `pre_allocate_before_muc = false` (enter MUC first, then focus). The XMPP **MUC room name is the
   `conferenceId`**, not the short name.

After step 4 the signaling is **the same XMPP flow the Jitsi carrier already does**: SASL ANONYMOUS,
resource bind, MUC presence, wait for Jicofo `session-initiate`, answer with `session-accept`, open
the `"JVB data channel"` ourselves, exchange `syn`/`ack`, then relay MT/1 `EndpointMessage`s with the
128 KiB acknowledged window. Reuse `jitsi.rs` wholesale; only the bootstrap + the WS URL + the room
= conferenceId change.

## What to reuse vs. add

- **Reuse from `jitsi.rs`:** XMPP parse/build, SASL ANONYMOUS, bind, MUC join, Jingle↔SDP
  translation, `route_to_bridge` interface bind, `create_data_channel("JVB data channel")`,
  EndpointMessage envelope + numbering + windowed flow control, `JitsiLink`, the `Carrier` impl shape.
- **Add (new `kontur` module in `carrier-sfu`):** the REST bootstrap (two `reqwest` calls), the WS
  URL builder, the STUN config, and a `KonturCarrier` implementing `manager::Carrier` whose
  `connect` does bootstrap → join → `JitsiLink`.

Likely the cleanest refactor: factor the Jitsi carrier's "connect over a given WS URL + ICE config +
MUC room" into a shared function that both `jitsi` and `kontur` call, with Kontur supplying the
bootstrap-derived WS URL / room / STUN.

## Data modes

- **DataChannel** (shipped, default): works on Jitsi; Kontur is Jitsi, so it should work. Per-room
  rate on self-hosted Jitsi was ~5.5 Mbit/s (a JVB rate cap for a media-less endpoint). **Kontur's
  cap is unknown — measure it.** Aggregate scales with rooms (10 rooms available).
- **VP8** (built behind a flag then dropped on Jitsi — the gate passed, media forwards): the backup
  data-plane for when the DataChannel is capped or unavailable, and for the *camouflage* of looking
  like a real video call (important on Kontur, a monitored domestic service). Needs a KCP/ARQ
  reliability layer over the lossy video, plus `ReceiverVideoConstraints` over the DataChannel to make
  JVB forward video. **Deferred** until the DataChannel path is measured on Kontur — only revisit if
  the per-room cap or detection risk demands it.

## Open unknowns — resolve live (not determinable offline)

1. **MUC/focus domains.** Kontur uses docker-jitsi internal domains; confirm the XMPP `to=` domain,
   the MUC host (`conference.{domain}` vs `muc.meet.jitsi`), and focus (`focus.meet.jitsi`) by
   capturing one join from a Jitsi **web client** in a provisioned room (DevTools → WS frames). Match
   what the browser sends. This is the first thing to diff if the join stalls after the WS upgrade —
   the REST prefix is known-good.
2. **Per-room throughput on Kontur** (DataChannel). Decides whether VP8 is needed.
3. **40-minute meeting cap + seamless resume** (see below).

## 40-minute cap & seamless resume (design, not built)

Kontur caps a *meeting* at 40 min (the room persists; the timer only runs with 2+ participants —
ANet `wrtc.ru.md` §5). To avoid dropping the user's inner TCP when a room cycles, the durable
`Sid`/`Session` must survive a `Link` swap: suspend the client context, re-join (same or replacement
room), and rebind the new endpoint to the same tunnel IP (ANet's `take_suspended`, atomic
`session_id` guard). The mux `Session` is currently bound to one `Link` — decoupling it is the real
work here, shared with all carriers. Not built; design with the main session before coding.

## Stealth / camouflage (deferred, matters more on Kontur than on self-hosted Jitsi)

Kontur is someone else's monitored, whitelisted domestic service, so blending into real meetings
matters. ANet adds: BoringSSL browser-TLS fingerprint + valid Client Hints / Fetch-Metadata on the
REST + WS calls, natural guest names ("Гость 5433"), Opus-silence audio keepalive, TCP source-port
hopping. **For the first functional test, standard `reqwest` + a random guest name is fine.** Treat
the stealth stack as a later hardening pass, tracked here.

## References (all public — clone and read)

- **ANet** `github.com/ZeroTworu/anet`:
  - `anet-common/src/wrtc/providers/ktalk.rs` — the exact REST bootstrap above.
  - `anet-common/src/wrtc/xmpp_xml.rs`, `jingle.rs`, `peer.rs` — Kontur/Jitsi XMPP + Jingle.
  - `contrib/docs/wrtc.ru.md` — full architecture (§2.1 Kontur bootstrap, §5 the 40-min resume).
- **olcrtc** `github.com/openlibrecommunity/olcrtc`: `internal/engine/jitsi/` (Jitsi engine, DataChannel
  + VP8 keepalive) and `internal/engine/goolom/` (data-in-VP8), if VP8 is revisited.
- **This repo:** `carrier-sfu/src/jitsi.rs` (reuse), `docs/JITSI_RESULTS.md`, `worker/`.

## Secrets policy

No credentials, space subdomains, Kontur/Jitsi domains, VPS addresses, or emails in the repo — all in
env / local config on the machine (`KONTUR_*`). `worker/profiles/` (browser auth state) is gitignored.
Use placeholders (`{space}.ktalk.ru`, `{domain}`) in any committed doc or test.
