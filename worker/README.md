# Kontur provisioning worker (spec §10)

A long-running child process of the Mistilteinn **server**. It drives headless Chromium (Playwright)
to log into Kontur, **discover each account's spaces dynamically**, and hand out one **stable room
URL per space** on request. It **never joins the data path** — the native webrtc-rs endpoints carry
traffic; the worker only provisions rooms. **Kontur only** (Jitsi needs no worker).

## Files

| File | What it is |
|---|---|
| `baseline-oneshot.cjs` | The **proven** one-shot that passed the provisioning experiment (auth → space → "Start quick call" → room URL). Reference; not run in production. |
| `roomcache.cjs` | Pure, DOM-independent room-lifecycle logic (reuse the stable room; create only when one is reliably dead). |
| `roomcache.test.cjs` | Offline unit tests for the above (`node --test`). |
| `worker.cjs` | The production worker: dynamic space discovery, one room per space, and a stdin/stdout control protocol. |

## What it does on startup

For each configured account it launches one persistent Chromium context, logs in
(`app.ktalk.ru` → `auth.kontur.ru` password form → Войти), reads **every** space from the "choose a
space to enter" chooser, and provisions **one room per space**. A single-space account that lands
straight on its space is handled too. Login is per-context and never closes sibling pages, so one
account's many spaces coexist.

## Control protocol

Newline-delimited JSON. **stdout is protocol only**; all logs go to stderr. First line out is
`{"ready":true}` (emitted once all accounts are logged in and every space has a room). Requests and
replies share an `id`:

```
→ {"cmd":"list","id":1}
← {"id":1,"ok":true,"rooms":[{"account":"account1","space":"...ktalk.ru","url":"https://...","dead":false}, ...]}
→ {"cmd":"provision","space":"a.ktalk.ru","id":2}
← {"id":2,"ok":true,"room":"https://a.ktalk.ru/abc123"}
→ {"cmd":"recycle","space":"a.ktalk.ru","id":3}   # server says this room is dead
← {"id":3,"ok":true}
→ {"cmd":"shutdown","id":4}
```

`list` (alias `status`) returns every provisioned room, so the server discovers spaces from the
worker rather than being told them. `provision` returns the space's cached room (the common case —
creation is rare) or creates one; the space must be one the worker discovered. `recycle` marks a
room dead so the next `provision` makes a replacement.

## Running (on the VPS)

Credentials come from the environment (never argv, never logged):

```bash
cd worker
npm ci                            # installs Playwright from the committed lockfile
KONTUR_ACC1_MAIL=... KONTUR_ACC2_MAIL=... KONTUR_COMMON_PASSWORD=... node worker.cjs
```

Accounts are `KONTUR_ACC<N>_MAIL` (N = 1, 2, …) with a shared `KONTUR_COMMON_PASSWORD`, or the
single pair `KONTUR_EMAIL` + `KONTUR_PASSWORD`. Optional: `KONTUR_APP_URL`, `KONTUR_AUTH_URL`,
`KONTUR_PROFILE_DIR`. Auth state persists under `profiles/<account>` (gitignored), so later runs
reuse the session without re-entering the password.

## Validated on live Kontur

Logged into a real account, discovered its 5 spaces from the chooser, navigated to each on the
shared auth cookie, and provisioned one room per space — all 5 returned by `list`. See
[`../docs/KONTUR_RESULTS.md`](../docs/KONTUR_RESULTS.md).

**Not yet handled:** autonomous re-login on session expiry (the context persists auth, but a mid-run
expiry is not detected and retried), and verifying a room is still re-enterable after a full
40-minute meeting reset before reuse. Add once the live session lifetime is observed.
