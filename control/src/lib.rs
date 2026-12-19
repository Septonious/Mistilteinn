//! The control plane's carrier-status **manifest** (spec §17.4–17.6) and its **file-backed
//! authoritative store** (§17.5, §18).
//!
//! The manifest is the server→client message: for each carrier, its status and the links a client
//! needs to use it now (SFU room URLs, DNS resolvers, IMAP accounts). It is persisted to a plain file
//! and the invariant is **write-then-form**: every change is written to that file — atomically
//! (temp + rename) — **before** any message is formed, so the file is the single source of truth,
//! survives a restart, and is directly inspectable. The in-memory [`Manifest`] is kept in lockstep
//! with the file ([`Store::update`] persists before returning), so a message is only ever formed from
//! durable state. The worker's `worker/registry.cjs` → `rooms.json` is the Kontur-room slice of the
//! same pattern; this is the whole-manifest version the server publishes.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub mod wire;

/// Server-published carrier status (§17.4). Distinct from the client-side live
/// `router::CarrierHealth`: this is config- and link-aware and authoritative for what a client tries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CarrierStatus {
    /// All configured links up and validated.
    Healthy,
    /// Some links down, ≥1 still up; `dead` links are enumerated so clients avoid them.
    Degraded,
    /// All links down, none reconnectable.
    Dead,
    /// Operator-disabled in server config; no automatic repair.
    Offline,
}

/// One usable link of a carrier (an SFU room URL, a DNS resolver, an IMAP account).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkEntry {
    pub logical_id: String,
    pub url: String,
    /// The server joined and validated this link before publishing it (§9.7).
    #[serde(default)]
    pub server_verified: bool,
    /// A degraded carrier marks its dead links so clients skip them.
    #[serde(default)]
    pub dead: bool,
}

/// One carrier's status and the links a client may use.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CarrierEntry {
    pub carrier_id: u32,
    /// Provider family: "p2p", "kontur", "jitsi", … (maps to a `router::CarrierScope`/tier).
    pub kind: String,
    pub status: CarrierStatus,
    #[serde(default)]
    pub links: Vec<LinkEntry>,
}

/// The server→client carrier manifest (§17.5). `revision` is monotonic; clients reject a rollback.
///
/// **Forward/backward compatibility contract.** The manifest is a *tolerant reader*: it MUST stay
/// deserializable by older clients as the server adds protocols and fields. So the types here
/// **never** use `#[serde(deny_unknown_fields)]` (unknown JSON fields are ignored), new fields are
/// added only as optional (`#[serde(default)]`), and a carrier `kind` is a free `String` — a new
/// kind an old client does not understand deserializes fine and is simply skipped at use (see
/// [`Manifest::of_kinds`]). An old client still extracts everything it does understand (e.g. new
/// Kontur room names in a known carrier's `links`). The `tolerates_unknown_protocols_and_fields`
/// test guards this.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub revision: u64,
    pub deployment_id: String,
    #[serde(default)]
    pub carriers: Vec<CarrierEntry>,
}

impl Manifest {
    /// The carriers whose `kind` this client understands, in manifest order — the backward-compatible
    /// way to consume: carriers of a newer, unknown kind are skipped, but every known carrier (and
    /// its links, e.g. fresh room names) is kept.
    pub fn of_kinds<'a>(&'a self, known: &[&str]) -> Vec<&'a CarrierEntry> {
        self.carriers
            .iter()
            .filter(|c| known.contains(&c.kind.as_str()))
            .collect()
    }
}

/// File-backed authoritative manifest store (the server's source of truth, §17.5 / §18).
pub struct Store {
    path: PathBuf,
    manifest: Manifest,
}

impl Store {
    /// Open the store at `path`. A missing file starts an empty manifest at revision 0 seeded with
    /// `deployment_id`; an existing file is loaded as-is (its own `deployment_id` wins).
    pub fn open(path: impl AsRef<Path>, deployment_id: &str) -> io::Result<Store> {
        let path = path.as_ref().to_path_buf();
        let manifest = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Manifest {
                revision: 0,
                deployment_id: deployment_id.to_string(),
                carriers: Vec::new(),
            },
            Err(e) => return Err(e),
        };
        Ok(Store { path, manifest })
    }

    /// The current manifest — the exact shape published to clients.
    pub fn snapshot(&self) -> &Manifest {
        &self.manifest
    }

    /// The server→client message body (the serialized current manifest). Only ever called after
    /// [`update`](Self::update) has persisted the change, so it reflects durable state.
    pub fn message(&self) -> Vec<u8> {
        serde_json::to_vec(&self.manifest).expect("manifest serializes")
    }

    /// Apply `change` to the carrier list, bump the revision, and **persist atomically before
    /// returning** (write-then-form, §17.5). Returns the new revision.
    pub fn update(&mut self, change: impl FnOnce(&mut Vec<CarrierEntry>)) -> io::Result<u64> {
        change(&mut self.manifest.carriers);
        self.manifest.revision += 1;
        self.persist()?;
        Ok(self.manifest.revision)
    }

    fn persist(&self) -> io::Result<()> {
        write_atomic(&self.path, &self.manifest)
    }
}

/// Write `manifest` as pretty JSON to `path` atomically (temp file + rename): a crash leaves either
/// the old file or the new, never a torn one, so a reader always sees a complete revision.
fn write_atomic(path: &Path, manifest: &Manifest) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("json.tmp");
    let mut bytes = serde_json::to_vec_pretty(manifest).expect("manifest serializes");
    bytes.push(b'\n');
    fs::write(&tmp, &bytes)?;
    fs::rename(&tmp, path)
}

/// Client-side cache of the last carrier manifest (§17.6): persisted to a file so the next startup
/// can order carriers without first reaching the server, and **revision-guarded** so a stale or
/// rolled-back manifest is rejected.
pub struct Cache {
    path: PathBuf,
    current: Option<Manifest>,
}

impl Cache {
    /// Open the cache at `path`; a missing file means no manifest cached yet.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Cache> {
        let path = path.as_ref().to_path_buf();
        let current = match fs::read(&path) {
            Ok(bytes) => Some(
                serde_json::from_slice(&bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        Ok(Cache { path, current })
    }

    /// The cached manifest, if any.
    pub fn manifest(&self) -> Option<&Manifest> {
        self.current.as_ref()
    }

    /// The cached revision (0 if none).
    pub fn revision(&self) -> u64 {
        self.current.as_ref().map_or(0, |m| m.revision)
    }

    /// Apply an incoming manifest message: parse it, and if it is strictly newer than the cached
    /// revision (or the first seen), persist it atomically and keep it. Returns the applied manifest,
    /// or `None` if it was malformed or **not newer** (stale / rollback — rejected).
    pub fn apply_message(&mut self, bytes: &[u8]) -> Option<&Manifest> {
        let m: Manifest = serde_json::from_slice(bytes).ok()?;
        let newer = self
            .current
            .as_ref()
            .is_none_or(|cur| m.revision > cur.revision);
        if !newer {
            return None;
        }
        write_atomic(&self.path, &m).ok()?;
        self.current = Some(m);
        self.current.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(tag: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("mt1-control-{tag}-{nanos}.json"))
    }

    fn carrier(id: u32, kind: &str, status: CarrierStatus) -> CarrierEntry {
        CarrierEntry {
            carrier_id: id,
            kind: kind.to_string(),
            status,
            links: Vec::new(),
        }
    }

    #[test]
    fn empty_on_missing_file() {
        let p = temp_path("missing");
        let s = Store::open(&p, "dep-1").unwrap();
        assert_eq!(s.snapshot().revision, 0);
        assert_eq!(s.snapshot().deployment_id, "dep-1");
        assert!(s.snapshot().carriers.is_empty());
        assert!(!p.exists()); // open alone writes nothing
    }

    #[test]
    fn update_persists_and_bumps_revision() {
        let p = temp_path("persist");
        let mut s = Store::open(&p, "dep-1").unwrap();
        let rev = s
            .update(|cs| cs.push(carrier(2, "kontur", CarrierStatus::Healthy)))
            .unwrap();
        assert_eq!(rev, 1);
        assert!(p.exists());

        // Reopen from disk: the change is durable and identical.
        let reopened = Store::open(&p, "ignored").unwrap();
        assert_eq!(reopened.snapshot(), s.snapshot());
        assert_eq!(reopened.snapshot().revision, 1);
        assert_eq!(reopened.snapshot().carriers[0].kind, "kontur");
        fs::remove_file(&p).ok();
    }

    #[test]
    fn message_is_the_persisted_manifest() {
        let p = temp_path("message");
        let mut s = Store::open(&p, "dep-1").unwrap();
        s.update(|cs| {
            cs.push(CarrierEntry {
                carrier_id: 2,
                kind: "kontur".into(),
                status: CarrierStatus::Degraded,
                links: vec![
                    LinkEntry {
                        logical_id: "r1".into(),
                        url: "https://{space}/mt1aaaa".into(),
                        server_verified: true,
                        dead: false,
                    },
                    LinkEntry {
                        logical_id: "r2".into(),
                        url: "https://{space}/mt1bbbb".into(),
                        server_verified: false,
                        dead: true,
                    },
                ],
            })
        })
        .unwrap();

        // The message body round-trips, and matches what is on disk (write-then-form).
        let from_msg: Manifest = serde_json::from_slice(&s.message()).unwrap();
        let from_file: Manifest = serde_json::from_slice(&fs::read(&p).unwrap()).unwrap();
        assert_eq!(&from_msg, s.snapshot());
        assert_eq!(from_file, from_msg);
        // A degraded carrier enumerates its dead link.
        assert!(from_msg.carriers[0].links.iter().any(|l| l.dead));
        fs::remove_file(&p).ok();
    }

    #[test]
    fn status_lowercases_on_the_wire() {
        // The wire/file spelling is stable and lowercase (clients and operators read it).
        let json = serde_json::to_string(&CarrierStatus::Offline).unwrap();
        assert_eq!(json, "\"offline\"");
        let back: CarrierStatus = serde_json::from_str("\"dead\"").unwrap();
        assert_eq!(back, CarrierStatus::Dead);
    }

    // An old client reading a newer server's manifest: unknown top-level fields, an unknown carrier
    // kind, and unknown per-entry fields are all tolerated; the client still extracts the carriers it
    // understands and their (possibly new) links.
    #[test]
    fn tolerates_unknown_protocols_and_fields() {
        let newer = r#"{
            "revision": 9,
            "deployment_id": "dep-1",
            "maintenance_window": {"at": 123},
            "carriers": [
                {"carrier_id": 2, "kind": "kontur", "status": "healthy",
                 "links": [{"logical_id": "r1", "url": "https://{space}/mt1new", "priority": 7}]},
                {"carrier_id": 9, "kind": "telemost", "status": "healthy",
                 "links": [{"logical_id": "t1", "url": "https://telemost/x"}],
                 "future_only_field": true}
            ]
        }"#;
        // Deserializes despite the new top-level field, new carrier kind, and new nested fields.
        let m: Manifest = serde_json::from_str(newer).unwrap();
        assert_eq!(m.revision, 9);
        assert_eq!(m.carriers.len(), 2);
        // The old client uses only the kinds it knows, and still sees the fresh Kontur room name.
        let usable = m.of_kinds(&["kontur", "jitsi", "p2p"]);
        assert_eq!(usable.len(), 1);
        assert_eq!(usable[0].kind, "kontur");
        assert_eq!(usable[0].links[0].url, "https://{space}/mt1new");
    }
}
