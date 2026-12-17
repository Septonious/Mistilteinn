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

use mistilteinn_router::{select, CarrierDesc, CarrierId, Conditions};
use mistilteinn_transport::{Error, Link, Result};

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
        let descs: Vec<CarrierDesc> = self.carriers.iter().map(|c| c.desc()).collect();
        for id in select(conds, &descs) {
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
}
