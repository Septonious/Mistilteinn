//! Kontur Talk carrier (spec §7): Kontur (`*.ktalk.ru`) is a Jitsi fork, so the whole data path is
//! the [`jitsi`](crate::jitsi) carrier. The only Kontur-specific part is an **anonymous REST
//! bootstrap** in front of the signaling WebSocket: a guest session token, then the room's
//! `conferenceId`, which together build the [`Join`] that [`jitsi::join_room`] consumes. No account
//! is needed here — the account is only for the provisioning worker, which hands out the room URL
//! this carrier is pointed at.
//!
//! Blueprint (from ANet `providers/ktalk.rs`, see `docs/KONTUR_PLAN.md`):
//! 1. `POST /api/authorize/session` with a generated `anonymousSecret` → `token`.
//! 2. `GET /api/rooms/{short}` with `Authorization: Session {token}` → `conferenceId`.
//! 3. Open `wss://{domain}/jitsi/xmpp-websocket?room={conferenceId}&sessionToken={token}`; from
//!    there it is the Jitsi flow, MUC room = `conferenceId`, with Kontur's STUN servers.
//!
//! Note on step 3: the plain `/xmpp-websocket?room=…&token=…&lists=true` form the plan suggested
//! trying first returns HTTP 200 (no upgrade) even with the token — measured live. The `/jitsi/`
//! path with `sessionToken` is the one that returns 101.

use std::time::Duration;

use async_trait::async_trait;
use rand::RngExt;
use serde_json::{json, Value};

use mistilteinn_manager::Carrier;
use mistilteinn_router::CarrierDesc;
use mistilteinn_transport::{Link, Result};

use crate::jitsi::{join_room, DataMode, Join};
use crate::p2p::wrtc_err;

/// Kontur's STUN servers (from ANet `providers/ktalk.rs`).
const STUN: [&str; 2] = ["stun:stun1.ktalk.host:34788", "stun:stun3.ktalk.host:34788"];

/// Where and how to join one Kontur room, as parsed from a worker-provisioned room URL.
#[derive(Clone, Debug)]
pub struct KonturConfig {
    /// Public host, `{space}.ktalk.ru`: the REST and WebSocket origin.
    pub domain: String,
    /// Room short name from the URL path.
    pub short: String,
    /// XMPP domain for `to=` / `focus.{xmpp_domain}`. Kontur runs docker-jitsi, so `meet.jitsi` by
    /// default; override if a live web-client capture shows otherwise (see `KONTUR_PLAN.md` §1).
    pub xmpp_domain: String,
    /// MUC component that hosts the rooms.
    pub muc: String,
    /// How long `connect` may take, including waiting for the peer to join.
    pub wait: Duration,
    /// How bulk data crosses the bridge (DataChannel default; VP8 for higher per-room bandwidth).
    pub mode: DataMode,
}

impl KonturConfig {
    /// Parses a worker room URL `https://{space}.ktalk.ru/{short}` into a config with the
    /// docker-jitsi default XMPP domains.
    pub fn from_url(url: &str, wait: Duration) -> Result<KonturConfig> {
        let rest = url.strip_prefix("https://").unwrap_or(url);
        let (domain, short) = rest
            .trim_end_matches('/')
            .split_once('/')
            .ok_or_else(|| wrtc_err(format!("not a Kontur room URL: {url}")))?;
        if domain.is_empty() || short.is_empty() {
            return Err(wrtc_err(format!("not a Kontur room URL: {url}")));
        }
        Ok(KonturConfig {
            domain: domain.to_string(),
            short: short.to_string(),
            xmpp_domain: "meet.jitsi".to_string(),
            muc: "muc.meet.jitsi".to_string(),
            wait,
            // VP8 is the Kontur default: ~3x the DataChannel's bandwidth per room, and under 1%
            // loss its median RTT stays as steady as the DataChannel's (see docs/KONTUR_RESULTS.md).
            mode: DataMode::Vp8,
        })
    }
}

/// A Kontur room as a manager [`Carrier`].
pub struct KonturCarrier {
    pub desc: CarrierDesc,
    pub config: KonturConfig,
}

#[async_trait]
impl Carrier for KonturCarrier {
    fn desc(&self) -> CarrierDesc {
        self.desc
    }
    async fn connect(&self) -> Result<Box<dyn Link>> {
        connect(&self.config).await
    }
}

/// Bootstraps an anonymous guest session, then joins the room through the Jitsi carrier.
pub async fn connect(cfg: &KonturConfig) -> Result<Box<dyn Link>> {
    let name = crate::names::random();
    let (token, conference_id) = bootstrap(&cfg.domain, &cfg.short, &name).await?;
    let join = Join {
        ws_url: format!(
            "wss://{}/jitsi/xmpp-websocket?room={}&sessionToken={}",
            cfg.domain, conference_id, token
        ),
        domain: cfg.xmpp_domain.clone(),
        muc: cfg.muc.clone(),
        room: conference_id,
        ice: STUN.iter().map(|s| s.to_string()).collect(),
        wait: cfg.wait,
        mode: cfg.mode,
        name: Some(name),
    };
    join_room(&join).await
}

/// The two anonymous REST calls, with `name` as the guest display name: returns
/// `(session token, conferenceId)`.
async fn bootstrap(domain: &str, short: &str, name: &str) -> Result<(String, String)> {
    let origin = format!("https://{domain}");
    let referer = format!("{origin}/{short}");
    let http = reqwest::Client::new();

    let secret: String = {
        let mut rng = rand::rng();
        (0..15)
            .map(|_| {
                let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
                alphabet[rng.random_range(0..alphabet.len())] as char
            })
            .collect()
    };
    let session: Value = http
        .post(format!("{origin}/api/authorize/session"))
        .header("Accept", "application/json, text/plain, */*")
        .header("Origin", &origin)
        .header("Referer", &referer)
        .json(&json!({"name": name, "anonymousSecret": secret, "consentOnCreate": true}))
        .send()
        .await
        .map_err(wrtc_err)?
        .error_for_status()
        .map_err(wrtc_err)?
        .json()
        .await
        .map_err(wrtc_err)?;
    let token = session["token"]
        .as_str()
        .ok_or_else(|| wrtc_err("authorize/session returned no token"))?
        .to_string();

    let room: Value = http
        .get(format!("{origin}/api/rooms/{short}"))
        .header("Accept", "application/json, text/plain, */*")
        .header("Authorization", format!("Session {token}"))
        .header("Origin", &origin)
        .header("Referer", &referer)
        .send()
        .await
        .map_err(wrtc_err)?
        .error_for_status()
        .map_err(wrtc_err)?
        .json()
        .await
        .map_err(wrtc_err)?;
    let conference_id = room["conferenceId"]
        .as_str()
        .ok_or_else(|| wrtc_err("rooms/{short} returned no conferenceId"))?
        .to_string();

    Ok((token, conference_id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_room_url() {
        let c = KonturConfig::from_url("https://acme.ktalk.ru/xyz789", Duration::from_secs(40))
            .unwrap();
        assert_eq!((&*c.domain, &*c.short), ("acme.ktalk.ru", "xyz789"));
        assert_eq!(c.xmpp_domain, "meet.jitsi");
        // A trailing slash and a missing scheme are both tolerated.
        let c2 = KonturConfig::from_url("acme.ktalk.ru/xyz789/", Duration::from_secs(1)).unwrap();
        assert_eq!((&*c2.domain, &*c2.short), ("acme.ktalk.ru", "xyz789"));
    }

    #[test]
    fn rejects_a_urls_without_a_room() {
        assert!(KonturConfig::from_url("https://acme.ktalk.ru", Duration::ZERO).is_err());
        assert!(KonturConfig::from_url("https://acme.ktalk.ru/", Duration::ZERO).is_err());
    }
}
