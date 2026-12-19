//! The in-band control-plane wire (§17.5–17.6): the carrier manifest rides the session's
//! authenticated lane-0 control stream as a `CONFIG` TLV — so it needs no separate signing or
//! encryption (the MT/1 handshake already authenticates and encrypts lane 0); the Ed25519/per-
//! deployment-key signing (§11.2) is only for the out-of-band IMAP backstop, deferred with IMAP.
//! A client asks the server to (re)publish with `CARRIER_STATUS_REQ`.

use mistilteinn_core::wire::tlv;
use mistilteinn_mux::{Result, Session};

use crate::Store;

/// Server → client: publish the current manifest. Send at session start and on every status change
/// (§17.5). The body is the store's serialized, already-persisted manifest (write-then-form).
pub async fn publish(session: &Session, store: &Store) -> Result<()> {
    session.send_control(tlv::CONFIG, &store.message()).await
}

/// Client → server: ask the server to (re)publish the manifest — the failure-mode handshake (§17.6),
/// sent over whatever carrier is currently up.
pub async fn request_status(session: &Session) -> Result<()> {
    session.send_control(tlv::CARRIER_STATUS_REQ, &[]).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cache, CarrierEntry, CarrierStatus, Store};
    use mistilteinn_mux::{Role, Session};
    use mistilteinn_transport::loopback;
    use std::path::PathBuf;

    fn temp(tag: &str) -> PathBuf {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("mt1-wire-{tag}-{n}.json"))
    }

    // Server publishes its manifest over the session; the client receives the CONFIG TLV and applies
    // it to its cache; a replay of the same revision is rejected; a client request reaches the server.
    #[tokio::test]
    async fn publish_consume_and_request_over_session() {
        let store_path = temp("store");
        let cache_path = temp("cache");

        let mut store = Store::open(&store_path, "dep-1").unwrap();
        store
            .update(|cs| {
                cs.push(CarrierEntry {
                    carrier_id: 2,
                    kind: "kontur".into(),
                    status: CarrierStatus::Healthy,
                    links: Vec::new(),
                })
            })
            .unwrap(); // revision 1

        let (la, lb) = loopback::pair();
        let root = [1u8; 32];
        let server = Session::new(la, root, Role::Server);
        let client = Session::new(lb, root, Role::Client);

        publish(&server, &store).await.unwrap();

        let (typ, body) = client.recv_control().await.unwrap();
        assert_eq!(typ, tlv::CONFIG);

        let mut cache = Cache::open(&cache_path).unwrap();
        assert_eq!(cache.revision(), 0);
        let applied = cache.apply_message(&body).unwrap();
        assert_eq!(applied.revision, 1);
        assert_eq!(applied.carriers[0].kind, "kontur");
        assert_eq!(cache.revision(), 1);
        assert!(cache.apply_message(&body).is_none()); // same revision → rejected (no rollback)

        request_status(&client).await.unwrap();
        let (rtyp, _) = server.recv_control().await.unwrap();
        assert_eq!(rtyp, tlv::CARRIER_STATUS_REQ);

        std::fs::remove_file(&store_path).ok();
        std::fs::remove_file(&cache_path).ok();
    }
}
