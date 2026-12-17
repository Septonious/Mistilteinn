# Kontur provisioning worker (spec §10)

A long-running child process of the Mistilteinn **server**. It drives headless Chromium (Playwright)
to log into Kontur, keep one page per space warm, and hand out **stable room URLs** on request. It
**never joins the data path** — the native webrtc-rs endpoints carry traffic; the worker only
provisions rooms. **Kontur only** (Jitsi needs no worker).

## Files

| File | What it is |
|---|---|
| `baseline-oneshot.cjs` | The **proven** one-shot that passed the provisioning experiment (auth → space → "Start quick call" → room URL in ~2.6 s). Reference; not run in production. |
| `roomcache.cjs` | Pure, DOM-independent room-lifecycle logic (reuse the stable room; create only when one is reliably dead). |
| `roomcache.test.cjs` | Offline unit tests for the above (`node --test`). |
| `worker.cjs` | The production worker: per-space pages + a stdin/stdout control protocol, reusing the proven auth/create selectors. |

## Control protocol

Newline-delimited JSON. **stdout is protocol only**; all logs go to stderr. First line out is
`{"ready":true}`. Requests and replies share an `id`:

```
→ {"cmd":"provision","space":"your-space.ktalk.ru","id":1}
← {"id":1,"ok":true,"room":"https://your-space.ktalk.ru/abc123"}
→ {"cmd":"recycle","space":"your-space.ktalk.ru","id":2}   # server says this room is dead
← {"id":2,"ok":true}
→ {"cmd":"status","id":3}
← {"id":3,"ok":true,"rooms":[{"space":"...","url":"...","dead":false}]}
→ {"cmd":"shutdown","id":4}
```

`provision` returns the cached live room (the common case — creation is rare) or creates one.
`recycle` marks a room dead so the next `provision` makes a replacement. The server runs **one worker
per account**; it opens as many space pages as the account has spaces (1 space = 1 room).

## Running (on the VPS)

Credentials come from the environment (never argv, never logged):

```bash
cd worker
npm install                       # installs Playwright (sandbox has it pre-installed; a VPS needs this)
KONTUR_EMAIL=... KONTUR_PASSWORD=... \
KONTUR_WARM_SPACE=your-space.ktalk.ru \
node worker.cjs
```

Optional env: `KONTUR_APP_URL`, `KONTUR_AUTH_URL`, `KONTUR_PROFILE_DIR`, `KONTUR_ACCOUNT`.

## Proven vs. needs live validation

**Proven on real Kontur** (reused verbatim from `baseline-oneshot.cjs`): the login flow
(`app.ktalk.ru` → `auth.kontur.ru` password form → Войти), space entry, "Start quick call", and room
URL extraction.

**New — must be checked against live Kontur on the VPS** (marked `VALIDATE-LIVE` in `worker.cjs`):
- `spacePage()` navigates directly to `https://<space>` on the shared auth cookie; confirm Kontur
  doesn't bounce it through the app entrance (there's an `authenticate()` fallback if it does).
- The reuse/replacement cycle: `roomcache` assumes a room URL is persistent and re-joinable across
  40-minute meeting resets (the native endpoints re-join the same URL). This matches our research
  that Kontur rooms are persistent/undeletable, but verify that a room really is re-enterable after a
  full 40-minute evacuation before relying on reuse in production.
- Autonomous re-login on session expiry and the `admin-required` challenge state (spec §10) are not
  yet wired — add once the live login lifetime is observed.
