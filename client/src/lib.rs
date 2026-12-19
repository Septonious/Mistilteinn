//! The Mistilteinn client: establishes a session to the server over the configured carrier, exposes
//! a local SOCKS5 proxy whose connections are classified and tunnelled (interactive vs bulk), and
//! consumes the server's carrier manifest into a local cache.
//!
//! shortcut: the carrier config (CarrierCfg) + SFU connect are duplicated from the server crate; fold
//! into a shared crate when a third consumer appears. Single carrier, no orchestrator loop / P2P
//! upgrade / probe scheduling yet — those are the client-core runtime's next steps.

use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;

use mistilteinn_carrier_sfu::jitsi::{self, DataMode, JitsiConfig};
use mistilteinn_carrier_sfu::kontur::{self, KonturConfig};
use mistilteinn_control::Cache;
use mistilteinn_core::session::Uid;
use mistilteinn_core::wire::tlv;
use mistilteinn_mux::Session;
use mistilteinn_transport::tcp::TcpLink;
use mistilteinn_transport::Link;
use tokio::net::{TcpListener, TcpStream};

/// Which carrier to run over. (TCP `addr` is the server to dial; an SFU block is the room to join.)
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

/// Client configuration (JSON).
#[derive(Clone, Deserialize)]
pub struct ClientConfig {
    /// Server static X25519 **public** key, hex (from `mistilteinn-server keygen`).
    pub server_pub: String,
    /// Registered user credential (32 random bytes, hex), from the server administrator.
    pub psk: String,
    /// Registered 32-bit user identity (visible lookup hint, authenticated by the handshake).
    pub uid: u32,
    /// Local SOCKS5 listen address — **bind loopback only** (no auth; §21).
    #[serde(default = "default_socks")]
    pub socks: String,
    /// Where to cache the last carrier manifest.
    pub cache_path: String,
    pub carrier: CarrierCfg,
}

fn default_socks() -> String {
    "127.0.0.1:1080".to_string()
}

fn decode_key(hex_key: &str) -> std::io::Result<[u8; 32]> {
    let bytes = hex::decode(hex_key.trim())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    bytes
        .try_into()
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "key must be 32 bytes"))
}

fn io(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}

async fn connect_carrier(cfg: &CarrierCfg) -> std::io::Result<Box<dyn Link>> {
    match cfg {
        CarrierCfg::Tcp { addr } => Ok(Box::new(TcpLink::new(TcpStream::connect(addr).await?))),
        CarrierCfg::Kontur {
            domain,
            short,
            xmpp_domain,
            muc,
            wait,
        } => kontur::connect(&KonturConfig {
            domain: domain.clone(),
            short: short.clone(),
            xmpp_domain: xmpp_domain.clone(),
            muc: muc.clone(),
            wait: Duration::from_secs(*wait),
            mode: DataMode::default(),
        })
        .await
        .map_err(io),
        CarrierCfg::Jitsi {
            host,
            domain,
            muc,
            room,
            wait,
        } => jitsi::connect(&JitsiConfig {
            host: host.clone(),
            domain: domain.clone(),
            muc: muc.clone(),
            room: room.clone(),
            wait: Duration::from_secs(*wait),
        })
        .await
        .map_err(io),
    }
}

/// Runs the client: connect, serve SOCKS5, and consume manifests, until the session or listener ends.
pub async fn run_client(cfg: ClientConfig) -> std::io::Result<()> {
    let server_pub = decode_key(&cfg.server_pub)?;
    let psk = decode_key(&cfg.psk)?;
    if psk == [0; 32] {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "zero user PSK",
        ));
    }

    let link = connect_carrier(&cfg.carrier).await?;
    let (session, _payload2) =
        Session::connect(link, Uid(cfg.uid), &psk, &server_pub, b"")
            .await
            .map_err(io)?;
    let session = Arc::new(session);
    log::info!(
        "session {:08x} up over {}",
        session.sid().0,
        cfg.carrier_kind()
    );

    tokio::spawn(consume_manifests(session.clone(), cfg.cache_path.clone()));

    let listener = TcpListener::bind(&cfg.socks).await?;
    log::info!("socks5 proxy on {}", cfg.socks);
    mistilteinn_relay::socks5(session, listener).await;
    Ok(())
}

/// Receives server→client control TLVs and applies CONFIG manifests to the local cache.
async fn consume_manifests(session: Arc<Session>, cache_path: String) {
    let mut cache = match Cache::open(&cache_path) {
        Ok(c) => c,
        Err(e) => {
            log::warn!("manifest cache {cache_path}: {e}");
            return;
        }
    };
    while let Some((typ, value)) = session.recv_control().await {
        if typ == tlv::CONFIG {
            if let Some(m) = cache.apply_message(&value) {
                log::info!("applied manifest revision {}", m.revision);
            }
        }
    }
}

impl ClientConfig {
    fn carrier_kind(&self) -> &'static str {
        match self.carrier {
            CarrierCfg::Tcp { .. } => "tcp",
            CarrierCfg::Kontur { .. } => "kontur",
            CarrierCfg::Jitsi { .. } => "jitsi",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_parses_with_defaults() {
        let c: ClientConfig = serde_json::from_str(
            r#"{"server_pub":"ab","uid":9,"psk":"cd","cache_path":"/tmp/c.json","carrier":{"kind":"tcp","addr":"127.0.0.1:9000"}}"#,
        )
        .unwrap();
        assert_eq!(c.socks, "127.0.0.1:1080");
        assert_eq!(c.uid, 9);
        assert_eq!(c.psk, "cd");
        assert_eq!(c.carrier_kind(), "tcp");
    }
}
