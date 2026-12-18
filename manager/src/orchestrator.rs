//! Carrier orchestration: owns the live session and moves it across carriers on the preference
//! order — **failover down** when the active carrier degrades or dies (§17.1–17.2), **restoration
//! up** on a backoff when a more-preferred carrier returns (§17.9). Both transitions reuse
//! [`Session::migrate`] (§6.4), so the SID and open streams survive.
//!
//! This is the per-endpoint mechanism. Coordinating the client and server onto the *same* new carrier
//! is the control plane's job (§17.5–17.6); here each side selects deterministically from the same
//! preference order (the server keeps its carriers joined, so whatever the client picks is already
//! reachable server-side). Probe scheduling (§17.8) and health detection sit above this and call
//! these transitions / supply `Conditions`.

use std::sync::Arc;
use std::time::Duration;

use mistilteinn_mux::Session;
use mistilteinn_router::{CarrierId, Conditions};
use mistilteinn_transport::Result;

use crate::Manager;

/// Restoration backoff delays (spec §17.9): 1 min, 2 min, 3 min, then every 5 min.
pub fn restore_delay(attempt: u32) -> Duration {
    Duration::from_secs(match attempt {
        0 => 60,
        1 => 120,
        2 => 180,
        _ => 300,
    })
}

/// Owns the live [`Session`] and the id of the carrier currently carrying it.
pub struct Orchestrator {
    manager: Arc<Manager>,
    session: Arc<Session>,
    active: CarrierId,
}

impl Orchestrator {
    /// Wraps an already-established `session` running over carrier `active`.
    pub fn new(manager: Arc<Manager>, session: Arc<Session>, active: CarrierId) -> Orchestrator {
        Orchestrator {
            manager,
            session,
            active,
        }
    }

    /// The carrier currently carrying the session.
    pub fn active(&self) -> CarrierId {
        self.active
    }

    /// The active carrier degraded or died: migrate the session to the next-best carrier, excluding
    /// the current one (§17.1–17.2). Returns the new carrier id.
    pub async fn failover(&mut self, conds: Conditions) -> Result<CarrierId> {
        let id = self
            .manager
            .failover(&self.session, conds, self.active)
            .await?;
        self.active = id;
        Ok(id)
    }

    /// One restoration attempt (§17.9): if the most-preferred carrier that connects now outranks the
    /// active one, migrate the session **up** onto it and return its id; otherwise stay and return
    /// `None`. [`Manager::establish`] returns carriers best-first, so its result never ranks below the
    /// active carrier while that one still connects — restoration only ever moves up.
    pub async fn try_restore(&mut self, conds: Conditions) -> Option<CarrierId> {
        let (id, link) = self.manager.establish(conds).await.ok()?;
        if id == self.active {
            return None; // already on the best carrier that connects (spare link dropped)
        }
        self.session.migrate(link).await.ok()?;
        self.active = id;
        Some(id)
    }

    /// Drives restoration on the §17.9 backoff until the session is back on `top` (the most-preferred
    /// carrier). Re-reads conditions each tick via `conditions` (production passes the latest probe
    /// result; a constant is fine in tests). Returns once restored, so a caller spawns it after a
    /// failover and drops the handle — or it is cancelled — when the regime no longer wants `top`.
    pub async fn run_restoration(&mut self, conditions: impl Fn() -> Conditions, top: CarrierId) {
        let mut attempt = 0;
        while self.active != top {
            tokio::time::sleep(restore_delay(attempt)).await;
            self.try_restore(conditions()).await;
            attempt += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_delay_schedule() {
        assert_eq!(restore_delay(0), Duration::from_secs(60));
        assert_eq!(restore_delay(1), Duration::from_secs(120));
        assert_eq!(restore_delay(2), Duration::from_secs(180));
        assert_eq!(restore_delay(3), Duration::from_secs(300));
        assert_eq!(restore_delay(99), Duration::from_secs(300)); // then every 5 min
    }
}
