//! The carrier manager (spec §7): the seam between the [`router`](mistilteinn_router) decision core
//! and the concrete carriers.
//!
//! A [`Carrier`] is anything that can connect and yield a [`Link`] — an SFU room join, an IMAP
//! session, the DNS tunnel. The [`Manager`] holds the configured carriers and, given the current
//! [`Conditions`] (from the active [`probe`](mistilteinn_transport::probe)), asks the router for the
//! preference order and establishes a Link over the best carrier that actually connects, falling
//! through the order on failure. The app then runs the MT/1 mux and [`relay`](mistilteinn_relay)
//! over that Link; the same manager runs on the client and the server.
//!
//! This layer is transport-agnostic and I/O-free except through the `Carrier` trait, so it is tested
//! here with mock carriers over loopback Links. Health refresh (feeding
//! [`assess_health`](mistilteinn_router::assess_health) back into each carrier's
//! [`CarrierDesc`](mistilteinn_router::CarrierDesc)) and live re-selection on degradation are driven
//! by the owner between `establish` calls.

use std::sync::Arc;

use async_trait::async_trait;

use mistilteinn_mux::Session;
use mistilteinn_router::{select, CarrierDesc, CarrierId, Conditions};
use mistilteinn_transport::{Error, Link, Result};

pub mod orchestrator;

/// A configured carrier: it reports a [`CarrierDesc`] for the router and can connect to yield a
/// [`Link`]. `desc` is cheap and may reflect the carrier's latest health.
#[async_trait]
pub trait Carrier: Send + Sync {
    /// This carrier's current description (identity, scope, tier, health) for router selection.
    fn desc(&self) -> CarrierDesc;
    /// Connect and return a live Link, or an error if this carrier is currently unusable.
    async fn connect(&self) -> Result<Box<dyn Link>>;
}

/// Holds the configured carriers and establishes Links in router-preferred order.
pub struct Manager {
    carriers: Vec<Arc<dyn Carrier>>,
}

impl Manager {
    pub fn new(carriers: Vec<Arc<dyn Carrier>>) -> Manager {
        Manager { carriers }
    }

    /// Establishes a Link over the best carrier for `conds`: the router ranks the carriers, and this
    /// tries them in order until one connects. Returns the connected carrier's id and its Link, or
    /// [`Error::Closed`] if none is viable or none connects.
    pub async fn establish(&self, conds: Conditions) -> Result<(CarrierId, Box<dyn Link>)> {
        self.establish_excluding(conds, &[]).await
    }

    /// Like [`establish`](Self::establish) but skips the carriers in `avoid` — e.g. the one that just
    /// failed, so failover does not re-pick it before its health refreshes to `Dead`.
    pub async fn establish_excluding(
        &self,
        conds: Conditions,
        avoid: &[CarrierId],
    ) -> Result<(CarrierId, Box<dyn Link>)> {
        let descs: Vec<CarrierDesc> = self.carriers.iter().map(|c| c.desc()).collect();
        for id in select(conds, &descs) {
            if avoid.contains(&id) {
                continue;
            }
            let Some(carrier) = self.carriers.iter().find(|c| c.desc().id == id) else {
                continue;
            };
            if let Ok(link) = carrier.connect().await {
                return Ok((id, link));
            }
            // This carrier would not connect: fall through to the next in preference order.
        }
        Err(Error::Closed)
    }

    /// Fails `session` over to the next-best carrier, avoiding `from` (the one that degraded or died):
    /// establishes a fresh Link and migrates the live session onto it (§6.4), so the SID and open
    /// streams survive the carrier swap. Returns the new carrier's id, or [`Error::Closed`] if none
    /// connects. Both endpoints run this — coordinated by the control plane (§17) so they converge on
    /// the same carrier — then each migrates its own end onto the two ends of that new Link.
    pub async fn failover(
        &self,
        session: &Session,
        conds: Conditions,
        from: CarrierId,
    ) -> Result<CarrierId> {
        let (id, link) = self.establish_excluding(conds, &[from]).await?;
        session.migrate(link).await?;
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mistilteinn_router::{CarrierHealth, CarrierScope};
    use mistilteinn_transport::loopback;
    use mistilteinn_transport::probe::NetworkState;

    struct Mock {
        desc: CarrierDesc,
        connects: bool,
    }

    #[async_trait]
    impl Carrier for Mock {
        fn desc(&self) -> CarrierDesc {
            self.desc
        }
        async fn connect(&self) -> Result<Box<dyn Link>> {
            if self.connects {
                let (a, _b) = loopback::pair(); // the peer end is unused in these selection tests
                Ok(a)
            } else {
                Err(Error::Closed)
            }
        }
    }

    fn desc(id: u32, scope: CarrierScope, tier: u8) -> CarrierDesc {
        CarrierDesc {
            id: CarrierId(id),
            scope,
            tier,
            requires_udp: false,
            high_latency: false,
            health: CarrierHealth::Good,
        }
    }

    fn mock(id: u32, scope: CarrierScope, tier: u8, connects: bool) -> Arc<dyn Carrier> {
        Arc::new(Mock {
            desc: desc(id, scope, tier),
            connects,
        })
    }

    fn conds(state: NetworkState) -> Conditions {
        Conditions {
            state,
            udp_ok: true,
        }
    }

    #[tokio::test]
    async fn establishes_top_viable_carrier() {
        let m = Manager::new(vec![
            mock(1, CarrierScope::Foreign, 0, true),
            mock(2, CarrierScope::Domestic, 1, true),
        ]);
        let (id, _link) = m.establish(conds(NetworkState::Healthy)).await.unwrap();
        assert_eq!(id, CarrierId(1));
    }

    #[tokio::test]
    async fn falls_through_when_preferred_will_not_connect() {
        let m = Manager::new(vec![
            mock(1, CarrierScope::Foreign, 0, false), // preferred but won't connect
            mock(2, CarrierScope::Domestic, 1, true),
        ]);
        let (id, _link) = m.establish(conds(NetworkState::Healthy)).await.unwrap();
        assert_eq!(id, CarrierId(2));
    }

    #[tokio::test]
    async fn respects_network_filtering() {
        let m = Manager::new(vec![
            mock(1, CarrierScope::Foreign, 0, true), // dropped under Filtered
            mock(2, CarrierScope::Domestic, 1, true),
        ]);
        let (id, _link) = m.establish(conds(NetworkState::Filtered)).await.unwrap();
        assert_eq!(id, CarrierId(2));
    }

    #[tokio::test]
    async fn errors_when_nothing_connects() {
        let m = Manager::new(vec![
            mock(1, CarrierScope::Foreign, 0, false),
            mock(2, CarrierScope::Domestic, 1, false),
        ]);
        assert!(m.establish(conds(NetworkState::Healthy)).await.is_err());
    }

    // A carrier that hands out one pre-made Link end exactly once (its paired peer is the other end).
    struct OneShot {
        desc: CarrierDesc,
        end: std::sync::Mutex<Option<Box<dyn Link>>>,
    }

    #[async_trait]
    impl Carrier for OneShot {
        fn desc(&self) -> CarrierDesc {
            self.desc
        }
        async fn connect(&self) -> Result<Box<dyn Link>> {
            self.end.lock().unwrap().take().ok_or(Error::Closed)
        }
    }

    // Two carriers sharing one logical id, each serving one end of a fresh connected Link pair — so a
    // client manager and a server manager that both fail over to this id land on the same link.
    fn paired(id: u32, tier: u8) -> (Arc<dyn Carrier>, Arc<dyn Carrier>) {
        let (a, b) = loopback::pair();
        let one = |end| {
            Arc::new(OneShot {
                desc: desc(id, CarrierScope::Domestic, tier),
                end: std::sync::Mutex::new(Some(end)),
            }) as Arc<dyn Carrier>
        };
        (one(a), one(b))
    }

    // End-to-end failover: a live session over carrier 1 fails over to carrier 2 and its open stream
    // survives the swap (SID preserved via Session::migrate).
    #[tokio::test]
    async fn failover_migrates_session_to_next_carrier() {
        use mistilteinn_mux::{Role, Session};

        let (pa, pb) = loopback::pair(); // the initial (carrier-1) link
        let root = [5u8; 32];
        let client_session = Session::new(pa, root, Role::Client);
        let server_session = Session::new(pb, root, Role::Server);

        let cs = client_session.open_stream().await.unwrap();
        cs.send(b"before").await.unwrap();
        let mut ss = server_session.accept_stream().await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"before");

        // Carrier 1 is the failing primary (won't reconnect); carrier 2 is the healthy secondary.
        let (c2_client, c2_server) = paired(2, 1);
        let client_mgr = Manager::new(vec![mock(1, CarrierScope::Domestic, 0, false), c2_client]);
        let server_mgr = Manager::new(vec![mock(1, CarrierScope::Domestic, 0, false), c2_server]);

        let h = conds(NetworkState::Healthy);
        let new_c = client_mgr
            .failover(&client_session, h, CarrierId(1))
            .await
            .unwrap();
        let new_s = server_mgr
            .failover(&server_session, h, CarrierId(1))
            .await
            .unwrap();
        assert_eq!(new_c, CarrierId(2));
        assert_eq!(new_s, CarrierId(2));

        // The same stream keeps working over the new carrier.
        cs.send(b"after").await.unwrap();
        assert_eq!(ss.recv().await.unwrap(), b"after");
        ss.send(b"reply").await.unwrap();
        let mut cs = cs;
        assert_eq!(cs.recv().await.unwrap(), b"reply");
    }

    // Restoration (§17.9): a session forced onto a less-preferred carrier (id2) migrates UP to the
    // preferred carrier (id1) once it is reachable, via Orchestrator::try_restore — the open stream
    // survives the move, both ends converging on id1.
    #[tokio::test]
    async fn restoration_migrates_up_to_preferred() {
        use crate::orchestrator::Orchestrator;
        use mistilteinn_mux::{Role, Session};

        // The session starts on the less-preferred carrier id2 (a plain loopback pair).
        let (la, lb) = loopback::pair();
        let root = [7u8; 32];
        let client = Arc::new(Session::new(la, root, Role::Client));
        let server = Arc::new(Session::new(lb, root, Role::Server));

        let app = client.open_stream().await.unwrap();
        app.send(b"on jitsi").await.unwrap();
        let mut app_srv = server.accept_stream().await.unwrap();
        assert_eq!(app_srv.recv().await.unwrap(), b"on jitsi");

        // Preferred Kontur (id1, tier 0, now reachable/paired) + the current Jitsi (id2, tier 1).
        let (k_client, k_server) = paired(1, 0);
        let client_mgr = Arc::new(Manager::new(vec![
            k_client,
            mock(2, CarrierScope::Domestic, 1, false),
        ]));
        let server_mgr = Arc::new(Manager::new(vec![
            k_server,
            mock(2, CarrierScope::Domestic, 1, false),
        ]));

        let mut c_orch = Orchestrator::new(client_mgr, client.clone(), CarrierId(2));
        let mut s_orch = Orchestrator::new(server_mgr, server.clone(), CarrierId(2));

        let h = conds(NetworkState::Healthy);
        let srv = tokio::spawn(async move {
            let id = s_orch.try_restore(h).await;
            (s_orch, id)
        });
        let c_id = c_orch.try_restore(h).await;
        let (_s_orch, s_id) = srv.await.unwrap();

        assert_eq!(c_id, Some(CarrierId(1))); // migrated up to the preferred carrier
        assert_eq!(s_id, Some(CarrierId(1)));
        assert_eq!(c_orch.active(), CarrierId(1));

        // The same app stream keeps working on the restored carrier.
        app.send(b"on kontur").await.unwrap();
        assert_eq!(app_srv.recv().await.unwrap(), b"on kontur");
    }
}
