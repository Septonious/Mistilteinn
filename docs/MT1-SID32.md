# MT/1 authenticated handshake and SID32

## Scope and compatibility

Use standard Noise NKpsk0_25519_ChaChaPoly_SHA256 in place of Noise IK. This is a
two-message handshake (one round trip after carrier readiness) with server static-key pinning,
a separate random 32-byte PSK per registered user and fresh ephemeral X25519 keys on both ends.
The existing IK code derived the MT/1 root solely from the Noise handshake hash, which is not
a secret in non-PSK Noise. Never use a public transcript as encryption key material.

This revision exports both secret Noise Split keys after successful completion, uses HKDF-SHA256
with the transcript hash as salt and label "MT/1 NKpsk0 record root", and uses that root only
with the existing MT/1 record layer. The raw split keys are never used as Noise transport keys.
The fixed prologue plus UID binds protocol revision and identity without extra wire bytes.
No negotiation or legacy fallback: upgrade both endpoints together.

## Exact minimum handshake wire

Client -> server: [UID:u32 BE, clear][ephemeral X25519 public key:32][encrypted optional payload][tag:16]
Server -> client: [ephemeral X25519 public key:32][encrypted SID:u32 BE + optional payload][tag:16]

| Metric | Old IK (4-byte UID, no SID) | NKpsk0 + UID32/SID32 |
|---|---:|---:|
| Client message | 100 B | 52 B |
| Server message | 48 B | 52 B |
| Total | 148 B | 104 B |
| X25519 agreements per endpoint | 4 | 2 |
| Handshake round trips | 1 | 1 |
| New per-record overhead | 0 B | 0 B |

The old SID32-only patch would be 152 B; the new handshake saves 48 B versus that version.
Relative to the comparable 148 B baseline, savings are 44 B (29.7%). The actual old runtime
used variable-length UID strings, so compare normalized 4-byte UIDs. These figures exclude
carrier headers, MT/1 data framing, optional handshake payloads, and network operations.
No claim of measured speedup until release-mode benchmarking and field tests.

The UID is a public lookup hint, not a credential and not additional per-record overhead.
It allows O(1) PSK lookup; a passive observer can correlate the same UID between handshakes.
UID changes are authenticated through the prologue. Unknown UID, wrong PSK, wrong server key,
bad tags and malformed lengths reject the handshake. Both handshake tags are full 16 bytes.
Opaque optional handshake payloads are capped at 1024 B (including SID for msg2). They are not
replay-safe application operations. No 0-RTT application traffic.

## Credentials and deployment

Generate the server keypair using `mistilteinn-server keygen`; generate one user credential
using `mistilteinn-server user-keygen` for each registered user. Both must use the OS CSPRNG.
Keep each PSK confidential, unique and independently generated. Same user's devices share that
user credential; each establishes a separate logical session. Never use a public hardcoded
profile wrapping passphrase (including MIST2209) as PSK, or derive a PSK from UID/SID.

Server configuration adds an obligatory `users` mapping from decimal UID to 64 hex characters
(random PSK). Client configuration requires numeric `uid` and `psk` (same 64 hex characters)
plus the existing pinned `server_pub`; remove the old `client_key` field. Server refuses absent,
empty, zero and duplicate user credentials; client refuses missing/zero PSK. Keep config files
private. Per-user revocation requires reload/restart plus teardown of existing sessions;
dynamic revocation and authenticated profile provisioning remain separate implementation work.
The hardcoded profile wrapping key cannot alone keep exported credentials confidential from anyone
who knows the software, so treat the profile as a sensitive bearer credential.

## Session lifecycle

Design target: five registered users, twenty simultaneous device sessions, one server process.
UID is 4 bytes, SID is 4 bytes, random/nonzero and active-unique within that process. The server
checks and reserves SID after authenticated message 1; the response carries SID under Noise
encryption. A live Session owns the reservation, releases it on drop and retains it during
carrier migration. New full handshakes allocate new keys and SID reservations. Zero SID denotes
pre-keyed test harness sessions only (no UID). The target is not an enforced connection limit.

A bounded 4096-entry cache rejects recently seen authenticated client ephemerals before allocating
SID. Even an older replay outside that cache cannot decrypt the fresh server response records or
send valid application records, because the responder uses a fresh ephemeral and fresh secret
root. Stale data is rejected by existing record keys/epochs/counters. Replayed first messages may
still consume handshake computation; volumetric DoS controls, authenticated carrier rebinding,
and session admission enforcement remain separate. SID is never a key, nonce or authorization
token. The existing 8-byte experimental data tag is unchanged; shorter tags reduce forgery
margin and require bounded failure/traffic budgets, independent of handshake security.

## Validation

Tests cover exact wire bytes, root agreement, wrong credentials and server key, altered UID
and ciphertext, legacy rejection, replay cache capacity, replayed first-message / stale record
rejection, SID reservation collisions, twenty concurrent sessions across five UIDs, and migration.
All current production and live-test handshake call sites use the new API.

Run:
- `cargo fmt --all --check`
- `cargo test --workspace`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test -p mistilteinn-core --release benchmark_handshake_cpu -- --ignored --nocapture`

The benchmark prints paired endpoint CPU handshake p50/p95 in microseconds on the same machine;
it excludes carrier startup and network RTT.

### Qualification on 2026-12-19

Tested merged main `5feba01cb76e4b082ae36ea67b75cb82da6ef4f6` with formatting-only fixes,
using Rust 1.97.0 on Linux x86_64. Locked workspace tests: 147 passed, 0 failed,
7 ignored (6 live-network tests and the CPU benchmark). Clippy with warnings denied,
formatter after cleanup, standalone binary build, and all 11 Node worker tests passed.

Three release-mode runs, 1,000 paired handshakes per pattern per run, after other
builds completed:

| Run | IK CPU p50/p95 | NKpsk0 CPU p50/p95 |
|---|---:|---:|
| 1 | 501 / 592 µs | 270 / 342 µs |
| 2 | 516 / 715 µs | 275 / 427 µs |
| 3 | 503 / 610 µs | 270 / 345 µs |

Median of the three run-level percentiles: 503 → 270 µs p50 (~46% less)
and 610 → 345 µs p95 (~43% less). This is CPU-only, not end-to-end startup RTT.

Separate client/server debug binaries were also exercised over the loopback TCP
baseline carrier against a local echo destination through SOCKS5. Invalid PSK and
unknown UID were rejected, 256 KiB round-tripped byte-exact, and the server manifest
was received and cached. Local ping p50/p95 was 0.699/0.935 ms (100 samples).
This does not qualify separate-host, real-carrier, loaded-latency, or mobile tests.

References: https://noiseprotocol.org/noise.html (sections 7 and 9), snow 0.9 raw split API.
