//! The Mistilteinn server: terminates client sessions and egresses their traffic (the tunnel exit),
//! and publishes the carrier manifest. Config-driven; the carrier is pluggable (TCP dev/baseline, or
//! an SFU room for the field). One session per accepted link; `relay::serve` dials each client stream
//! to its destination (direct exit).
//!
//! shortcut: one client per carrier join + a manifest seeded once from config (no live reprovision /
//! WARP / multi-client-per-room yet); those are the server runtime's next steps, validated live.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;

use mistilteinn_carrier_sfu::jitsi::{self, DataMode, JitsiConfig};
use mistilteinn_carrier_sfu::kontur::{self, KonturConfig};
use mistilteinn_control::{CarrierEntry, CarrierStatus, LinkEntry, Store};
use mistilteinn_core::handshake::Psk;
use mistilteinn_core::session::Uid;
use mistilteinn_mux::Session;
use mistilteinn_transport::tcp::TcpLink;
use mistilteinn_transport::Link;
use tokio::net::TcpListener;

/// Which carrier to run over. Shared shape with the client (TCP `addr` is the server's listen
/// address here; an SFU block is the room both endpoints join).
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum CarrierCfg {
    Tcp {
        addr: String,
    },
    Kontur {
        domain: String,
        short: String,
        #[serde(default = "meet_jitsi")]
        xmpp_domain: String,
        muc: String,
        #[serde(default = "wait_secs")]
        wait: u64,
    },
    Jitsi {
        host: String,
        domain: String,
        muc: String,
        room: String,
        #[serde(default = "wait_secs")]
        wait: u64,
    },
}

fn meet_jitsi() -> String {
    "meet.jitsi".to_string()
}
fn wait_secs() -> u64 {
    20
}

impl CarrierCfg {
    /// Kind label for the manifest and a display URL for the seeded link.
    fn kind(&self) -> &'static str {
        match self {
            CarrierCfg::Tcp { .. } => "tcp",
            CarrierCfg::Kontur { .. } => "kontur",
            CarrierCfg::Jitsi { .. } => "jitsi",
        }
    }
    fn url(&self) -> String {
        match self {
            CarrierCfg::Tcp { addr } => format!("tcp://{addr}"),
            CarrierCfg::Kontur { domain, short, .. } => format!("https://{domain}/{short}"),
            CarrierCfg::Jitsi { host, room, .. } => format!("https://{host}/{room}"),
        }
    }
}

/// Joins / dials the SFU carrier (both endpoints join the same room; the bridge relays).
async fn connect_sfu(cfg: &CarrierCfg) -> mistilteinn_transport::Result<Box<dyn Link>> {
    match cfg {
        CarrierCfg::Kontur {
            domain,
            short,
            xmpp_domain,
            muc,
            wait,
        } => {
            kontur::connect(&KonturConfig {
                domain: domain.clone(),
                short: short.clone(),
                xmpp_domain: xmpp_domain.clone(),
                muc: muc.clone(),
                wait: Duration::from_secs(*wait),
                mode: DataMode::default(), // VP8 is selected live; default is DataChannel
            })
            .await
        }
        CarrierCfg::Jitsi {
            host,
            domain,
            muc,
            room,
            wait,
        } => {
            jitsi::connect(&JitsiConfig {
                host: host.clone(),
                domain: domain.clone(),
                muc: muc.clone(),
                room: room.clone(),
                wait: Duration::from_secs(*wait),
            })
            .await
        }
        CarrierCfg::Tcp { .. } => unreachable!("tcp is handled by the listener path"),
    }
}

/// Server configuration (JSON).
#[derive(Clone, Deserialize)]
pub struct ServerConfig {
    /// Server static X25519 private key, hex (32 bytes).
    pub server_key: String,
    /// Map from decimal registered UID to a unique random user PSK (32-byte hex).
    pub users: HashMap<u32, String>,
    /// Path to the file-backed manifest (control plane source of truth).
    pub manifest_path: String,
    #[serde(default = "default_deployment")]
    pub deployment_id: String,
    pub carrier: CarrierCfg,
}

fn default_deployment() -> String {
    "mist".to_string()
}

fn decode_key(hex_key: &str) -> std::io::Result<[u8; 32]> {
    let bytes = hex::decode(hex_key.trim())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    bytes
        .try_into()
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "key must be 32 bytes"))
}

/// Validate credentials before listening or joining a carrier; no anonymous fallback.
fn decode_users(items: &HashMap<u32, String>) -> std::io::Result<HashMap<Uid, Psk>> {
    let invalid = |msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg);
    if items.is_empty() {
        return Err(invalid("at least one user credential is required"));
    }
    let mut keys = HashSet::new();
    let mut users = HashMap::new();
    for (&uid, text) in items {
        let psk = decode_key(text)?;
        if psk == [0; 32] || !keys.insert(psk) {
            return Err(invalid("user credentials must be nonzero and unique"));
        }
        users.insert(Uid(uid), psk);
    }
    Ok(users)
}

/// Seeds the manifest with the configured carrier so clients learn it (idempotent: only if empty).
fn seed_store(cfg: &ServerConfig) -> std::io::Result<Store> {
    let mut store = Store::open(&cfg.manifest_path, &cfg.deployment_id)?;
    if store.snapshot().carriers.is_empty() {
        let (kind, url) = (cfg.carrier.kind().to_string(), cfg.carrier.url());
        store.update(|cs| {
            cs.push(CarrierEntry {
                carrier_id: 1,
                kind,
                status: CarrierStatus::Healthy,
                links: vec![LinkEntry {
                    logical_id: "r1".into(),
                    url,
                    server_verified: true,
                    dead: false,
                }],
            })
        })?;
    }
    Ok(store)
}

/// Runs the server until an unrecoverable error. Accepts client sessions over the configured carrier
/// and egresses each; publishes the manifest to each client on connect.
pub async fn run_server(cfg: ServerConfig) -> std::io::Result<()> {
    let key = decode_key(&cfg.server_key)?;
    let users = Arc::new(decode_users(&cfg.users)?);
    let store = Arc::new(seed_store(&cfg)?);

    if let CarrierCfg::Tcp { addr } = &cfg.carrier {
        let listener = TcpListener::bind(addr).await?;
        log::info!("server listening (tcp) on {addr}");
        loop {
            let (stream, peer) = listener.accept().await?;
            log::info!("client connected from {peer}");
            let store = store.clone();
            let users = users.clone();
            tokio::spawn(async move {
                serve_one(Box::new(TcpLink::new(stream)), key, &users, store).await;
            });
        }
    }

    // SFU: the server endpoint joins the room and serves one client per join, rejoining on drop.
    loop {
        match connect_sfu(&cfg.carrier).await {
            Ok(link) => serve_one(link, key, &users, store.clone()).await,
            Err(e) => {
                log::warn!("carrier join failed: {e}; retrying");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

async fn serve_one(
    link: Box<dyn Link>,
    key: [u8; 32],
    users: &HashMap<Uid, Psk>,
    store: Arc<Store>,
) {
    let (session, _payload) = match Session::accept(link, &key, users, b"").await {
        Ok(s) => s,
        Err(e) => {
            log::warn!("handshake failed: {e}");
            return;
        }
    };
    log::info!(
        "user {:08x} session {:08x} established",
        session.uid().expect("authenticated session").0,
        session.sid().0
    );
    let _ = mistilteinn_control::wire::publish(&session, &store).await; // manifest at session start
    mistilteinn_relay::serve(session).await; // egress until the link closes
}

/// Prints a fresh keypair (private/public hex) for seeding server and client config.
pub fn keygen() -> (String, String) {
    let kp = mistilteinn_core::handshake::generate_keypair();
    (hex::encode(kp.private), hex::encode(kp.public))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_parses_tcp_and_sfu() {
        let s: ServerConfig = serde_json::from_str(
            r#"{"server_key":"ab","users":{"9":"cd"},"manifest_path":"/tmp/m.json","carrier":{"kind":"tcp","addr":"0.0.0.0:9000"}}"#,
        )
        .unwrap();
        assert_eq!(s.carrier.kind(), "tcp");
        assert_eq!(s.deployment_id, "mist");

        let k: ServerConfig = serde_json::from_str(
            r#"{"server_key":"ab","users":{"9":"cd"},"manifest_path":"/tmp/m.json","carrier":{"kind":"kontur","domain":"{space}.ktalk.ru","short":"mt1x","muc":"muc.meet.jitsi"}}"#,
        )
        .unwrap();
        assert_eq!(k.carrier.kind(), "kontur");
        assert!(k.carrier.url().contains("mt1x"));
    }

    #[test]
    fn rejects_empty_zero_and_duplicate_user_credentials() {
        assert!(decode_users(&HashMap::new()).is_err());
        assert!(decode_users(&HashMap::from([(1, "00".repeat(32))])).is_err());
        assert!(decode_users(&HashMap::from([
            (1, "ab".repeat(32)),
            (2, "ab".repeat(32))
        ]))
        .is_err());
        let users = decode_users(&HashMap::from([(9, "ab".repeat(32))])).unwrap();
        assert_eq!(users.get(&Uid(9)), Some(&[0xab; 32]));
    }

    #[test]
    fn keygen_roundtrips_hex() {
        let (priv_hex, pub_hex) = keygen();
        assert_eq!(decode_key(&priv_hex).unwrap().len(), 32);
        assert_eq!(decode_key(&pub_hex).unwrap().len(), 32);
    }
}
