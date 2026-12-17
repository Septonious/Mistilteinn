# Kontur: results and status

Kontur Talk (`*.ktalk.ru`) is a Jitsi fork. Two parts: the **provisioning worker** (Playwright,
drives the web UI to hand out room URLs) and the **native carrier** (webrtc-rs joins the room and
carries traffic). Credentials and space subdomains live in the local `env` file, never in the repo.
Measured against the user's two Kontur accounts (5 spaces each, 10 total).

## Provisioning worker — working

`worker/worker.cjs`, rewritten for the real account shape:

- **Dynamic space discovery.** After login the account lands on a "choose a space to enter" chooser
  listing every space (`Company <sub>.ktalk.ru`). The worker reads all of them, instead of the old
  single `KONTUR_WARM_SPACE`. A single-space account that lands straight on its space still works.
- **One room per space.** Each discovered space gets one room (`Start quick call` → room URL),
  cached and reused; a replacement is created only after the server `recycle`s a dead one.
- **Multiple accounts.** `KONTUR_ACC<N>_MAIL` + `KONTUR_COMMON_PASSWORD`, one persistent Chromium
  context per account.
- Bugs fixed vs. the old single-space worker: login no longer closes sibling space pages (it did,
  via "close all other pages", which would nuke a warm space when provisioning another); the chooser
  is detected by its "Choose a space" heading, not an exact "Enter" label that these accounts do not
  show.

Live run (account 1): logged in, discovered its **5 spaces**, provisioned one room in each, and
`list` returned all 5 tagged with the account. Direct per-space navigation works on the shared auth
cookie (no bounce through the app entrance). Login persists under `profiles/<account>`.

Not yet handled: autonomous re-login on mid-run session expiry; confirming a room is still
re-enterable after a full 40-minute meeting reset before relying on reuse.

## Native carrier — hybrid design (VP8 bulk + DataChannel control)

Target: VP8 video track carries the bulk (~10 Mbit/s per room, stability and low loss over peak
throughput); the DataChannel is available on Kontur and carries only the non-bulk control traffic
(the bridge's `ReceiverVideoConstraints`, the carrier handshake, and the data acknowledgements /
retransmit requests). This is the hybrid that the Jitsi VP8 investigation pointed to: there,
forwarding needed `ReceiverVideoConstraints` over a bridge channel, and a channel-free endpoint had
no way to send it — Kontur gives us that channel.

### Signaling gate (in progress)

Kontur is a Jitsi fork, so the carrier should reuse the Jitsi signaling (`carrier-sfu/src/jitsi.rs`:
XMPP over WebSocket, focus, MUC, Jingle). Differences found so far against a live space:

- `https://<space>/xmpp-websocket` returns **HTTP 200, not a `101` WebSocket upgrade** the way our
  Jitsi deployments do, so the anonymous `wss://…/xmpp-websocket?room=…` path does not apply
  unchanged. Likely a JWT-authenticated signaling endpoint (the browser session holds the token);
  the join path is not yet established.
- `config.js` at the space root returned nothing matching the Jitsi config shape.

Next: capture how the authenticated web client reaches the bridge (endpoint path, token, MUC/focus
domains) from a provisioned room, then adapt the Jitsi carrier's signaling to it before building the
VP8 + DataChannel data plane.
