//! The transport router (spec §7): the decision core that picks which carrier(s) to run over, and
//! detects when the active one is degrading so the manager can fail over.
//!
//! It is pure policy over the signals the other crates produce — the active [`probe`] classification
//! ([`NetworkState`]) and the passive [`estimate`] snapshot ([`NetworkModel`]) — plus a static
//! description of each configured carrier. It performs no I/O and owns no carriers; a future carrier
//! manager drives it: it calls [`assess_health`] per carrier to refresh each [`CarrierDesc::health`],
//! then [`select`] to get the ordered list of carriers worth using now.
//!
//! Two responsibilities, mirroring how the project is built:
//! - **Selection** — the hierarchy the user specified: fastest/best first, then the next, then the
//!   last resort, subject to what the network currently allows (filtering, UDP blocking, DNS-only).
//! - **Health** — a simplified port of ITOM's `conductor` evidence evaluation: compare the live
//!   delivery rate to the achieved saturated rate and watch loaded-RTT inflation and delivery
//!   timeouts, to tell `Good` from `Degrading` from `Dead` without any by-size cohorts.
//!
//! # Carrier preference (field notes)
//!
//! - **MultiDNS is the failure-mode carrier.** It is never chosen for data while any other carrier
//!   is alive: [`select`] returns DNS only as the last resort (nothing else viable, e.g. `DnsOnly`
//!   or everything else dead). The one exception is [`dns_feedback`]: when the surviving data
//!   carrier is a high-latency one (IMAP), the low-RTT DNS channel may carry its feedback/ACKs and
//!   lightweight interactive packets alongside it. Measured on cellular at ~15 Mbps down / 6 Mbps up
//!   on 2×10 resolvers — but that is a survival figure, not a reason to prefer it.
//! - **IMAP is RTT-bound and its throughput is not additive.** ITOM saw ~15 Mbps per Rambler account
//!   (4 sockets), yet a fleet sustains ~150 Mbps on 8 accounts while a single account collapses under
//!   the slightest load. So per-account figures are not trusted as capacity: health is judged from
//!   measured RTT and achieved rate ([`assess_health`]), with RTT the dominant signal, never from a
//!   static table.
//! - **SFU (Jitsi/Kontur) capabilities are unknown** until the carriers are built and measured. The
//!   router hardcodes no throughput for any carrier; `tier` is a configured preference and all rate
//!   evidence is measured live.
//!
//! [`probe`]: mistilteinn_transport::probe
//! [`estimate`]: mistilteinn_transport::estimate

use mistilteinn_classifier::Class;
use mistilteinn_transport::estimate::{Direction, Kind, NetworkModel, Phase, State};
use mistilteinn_transport::probe::NetworkState;

/// A configured carrier instance (one SFU room, one TURN relay, the DNS tunnel, …).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CarrierId(pub u32);

/// The reachability regime a carrier lives in, used with [`NetworkState`] to decide viability.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CarrierScope {
    /// Reachable only on an open network (e.g. a foreign-hosted SFU). Blocked when filtered.
    Foreign,
    /// Domestically reachable (e.g. Kontur, a domestic TURN relay, Rambler IMAP).
    Domestic,
    /// A DNS tunnel (MultiDNS): the last-resort channel that survives when only DNS does.
    DnsTunnel,
    /// A direct peer-to-peer link (WebRTC/ICE), signalled through a native carrier but carrying data
    /// host-to-host. Open-network only (dropped under a whitelist, like `Foreign`), needs UDP, and is
    /// the top-priority transport (tier 0) when available.
    Direct,
}

/// Overall carrier viability, set by the manager from probes and [`assess_health`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CarrierHealth {
    /// Fresh evidence, delivering near its achieved rate.
    Good,
    /// Still delivering but measurably worse (rate dropped, RTT inflated, or timeouts) — prefer a
    /// healthy alternative, fail over proactively before it dies.
    Degrading,
    /// Not usable: stale with timeouts / no progress. Excluded from selection until it recovers.
    Dead,
    /// Not enough fresh evidence to judge yet.
    #[default]
    Unknown,
}

fn health_rank(h: CarrierHealth) -> u8 {
    match h {
        CarrierHealth::Good => 0,
        CarrierHealth::Degrading => 1,
        CarrierHealth::Unknown => 2,
        CarrierHealth::Dead => 3, // excluded before ordering; last regardless
    }
}

/// A carrier's static description plus its current health. `tier` is the configured preference rank
/// (0 = most preferred / fastest); `requires_udp` marks carriers that need UDP (SFU DataChannel over
/// UDP, QUIC) and so are unusable when UDP egress is blocked; `high_latency` marks a carrier whose
/// RTT is poor enough (IMAP) that, when it is the sole surviving data carrier, a low-RTT DNS
/// side-channel should carry its feedback (see [`dns_feedback`]).
#[derive(Clone, Copy, Debug)]
pub struct CarrierDesc {
    pub id: CarrierId,
    pub scope: CarrierScope,
    pub tier: u8,
    pub requires_udp: bool,
    pub high_latency: bool,
    pub health: CarrierHealth,
}

/// The current network conditions selection must respect.
#[derive(Clone, Copy, Debug)]
pub struct Conditions {
    pub state: NetworkState,
    /// Whether UDP egress is known to work (from [`probe`](mistilteinn_transport::probe)). When
    /// false, UDP carriers are skipped until one proves otherwise.
    pub udp_ok: bool,
}

/// Whether a carrier is worth trying right now.
fn viable(c: &CarrierDesc, conds: &Conditions) -> bool {
    if c.health == CarrierHealth::Dead {
        return false;
    }
    if c.requires_udp && !conds.udp_ok {
        return false;
    }
    match conds.state {
        NetworkState::Offline => false,
        NetworkState::DnsOnly => c.scope == CarrierScope::DnsTunnel,
        NetworkState::Filtered => !matches!(c.scope, CarrierScope::Foreign | CarrierScope::Direct),
        NetworkState::Healthy => true,
    }
}

fn ordered<'a>(carriers: &'a [CarrierDesc], conds: &Conditions, dns: bool) -> Vec<&'a CarrierDesc> {
    let mut v: Vec<&CarrierDesc> = carriers
        .iter()
        .filter(|c| viable(c, conds) && (c.scope == CarrierScope::DnsTunnel) == dns)
        .collect();
    // Health first (avoid a dying carrier even if it is the preferred tier), then configured tier,
    // then id for stability.
    v.sort_by_key(|c| (health_rank(c.health), c.tier, c.id.0));
    v
}

/// Returns the carriers worth using now, best first. MultiDNS (a [`DnsTunnel`](CarrierScope::DnsTunnel)
/// carrier) is the failure-mode transport: it appears only as the last resort, when no other carrier
/// is viable (e.g. `DnsOnly`, or every other carrier dead). Otherwise order is health first, then
/// configured `tier`, then id. An empty result means nothing is usable (e.g. offline). For the
/// IMAP-plus-DNS feedback exception, see [`dns_feedback`].
pub fn select(conds: Conditions, carriers: &[CarrierDesc]) -> Vec<CarrierId> {
    let primaries = ordered(carriers, &conds, false);
    let chosen = if primaries.is_empty() {
        ordered(carriers, &conds, true) // last resort: the DNS tunnel
    } else {
        primaries
    };
    chosen.into_iter().map(|c| c.id).collect()
}

/// Whether a carrier can carry a given traffic class well (spec §15/§16). Derived from the carrier's
/// shape, no extra config: a **DNS tunnel** is fast but low-throughput (interactive only); a
/// **`high_latency`** carrier (IMAP) is throughput-only (bulk only); everything else (SFU rooms, P2P)
/// carries both.
pub fn carries(c: &CarrierDesc, class: Class) -> bool {
    match class {
        Class::Interactive => c.scope == CarrierScope::DnsTunnel || !c.high_latency,
        Class::Bulk => c.scope != CarrierScope::DnsTunnel,
    }
}

/// Routes a flow of class `class`: the [`select`] preference order, filtered to the carriers that can
/// carry that class. Interactive flows get the fast-path carriers (SFU/P2P, or DNS as last resort),
/// bulk flows the high-goodput ones (SFU/P2P/IMAP). With a single dual-capable carrier both classes
/// return it — the interactive/bulk split is then two reserved lanes within that carrier's session.
pub fn route(class: Class, conds: Conditions, carriers: &[CarrierDesc]) -> Vec<CarrierId> {
    select(conds, carriers)
        .into_iter()
        .filter(|id| {
            carriers
                .iter()
                .find(|c| c.id == *id)
                .is_some_and(|c| carries(c, class))
        })
        .collect()
}

/// Rooms to hold back for the interactive (fast) path out of a pool of `total` SFU rooms: **at least
/// 1, plus 10%** of the total (never more than `total`). Bulk flows use the rest; the carrier runtime
/// enforces the split when it assigns flows to rooms, so a bulk surge can never consume every room
/// and strand latency-sensitive traffic.
pub fn reserved_fast_rooms(total: usize) -> usize {
    (1 + total / 10).min(total)
}

/// The DNS tunnel to run *alongside* the primary as a fast feedback / lightweight-interactive
/// side-channel — the one case MultiDNS is used while another carrier is alive. Returns a DNS
/// carrier only when the chosen primary is a `high_latency` carrier (IMAP), a DNS carrier is alive,
/// and DNS is not already the primary (last resort). `None` otherwise — a low-RTT SFU/TURN primary
/// needs no DNS feedback.
pub fn dns_feedback(conds: Conditions, carriers: &[CarrierDesc]) -> Option<CarrierId> {
    let primary = select(conds, carriers);
    let top = primary.first()?;
    let top_desc = carriers.iter().find(|c| c.id == *top)?;
    if !top_desc.high_latency || top_desc.scope == CarrierScope::DnsTunnel {
        return None;
    }
    carriers
        .iter()
        .find(|c| {
            c.scope == CarrierScope::DnsTunnel
                && c.health != CarrierHealth::Dead
                && conds.state != NetworkState::Offline
        })
        .map(|c| c.id)
}

/// Current rate below this fraction of the achieved saturated rate reads as degrading (1/2).
const DEGRADE_RATE_DIVISOR: u64 = 2;
/// Loaded delivery median above this multiple of the idle median reads as degrading (2×).
const RTT_INFLATION_FACTOR: u32 = 2;

/// Judges one carrier's health from the passive snapshot, for `(path, dir)` where `path` is the
/// carrier's index in the estimator. A simplified port of ITOM's `conductor`: it compares the live
/// delivery rate to the achieved saturated rate and watches loaded-RTT inflation and delivery
/// timeouts. Verified-delivery evidence only (send/read service times are not end-to-end health).
pub fn assess_health(m: &NetworkModel, path: usize, dir: Direction) -> CarrierHealth {
    if path >= m.capacity.paths.len() || path >= m.timing.paths.len() {
        return CarrierHealth::Unknown;
    }
    let cap = &m.capacity.paths[path][dir as usize];
    let delivery =
        &m.timing.paths[path].measurements[dir as usize][Kind::VerifiedDelivery as usize];
    let loaded = &delivery[Phase::Loaded as usize];
    let idle = &delivery[Phase::Idle as usize];

    let timeouts = loaded.timeouts > 0 || idle.timeouts > 0;

    // Dead: delivery evidence has gone stale with timeouts and no fresh measured samples, and
    // capacity shows no fresh progress either.
    let delivery_dead = timeouts && loaded.state != State::Fresh && idle.state != State::Fresh;
    let capacity_dead = cap.observed.state != State::Fresh && cap.saturated.state != State::Fresh;
    if delivery_dead && capacity_dead {
        return CarrierHealth::Dead;
    }

    let have_cap = cap.observed.state == State::Fresh && cap.saturated.useful_bps > 0;
    let have_rtt = loaded.state == State::Fresh
        && idle.state == State::Fresh
        && loaded.count > 0
        && idle.count > 0;
    if !have_cap && !have_rtt {
        return CarrierHealth::Unknown;
    }

    let rate_drop =
        have_cap && cap.observed.useful_bps < cap.saturated.useful_bps / DEGRADE_RATE_DIVISOR;
    let rtt_inflated = have_rtt && loaded.median > idle.median.saturating_mul(RTT_INFLATION_FACTOR);
    if rate_drop || rtt_inflated || timeouts {
        return CarrierHealth::Degrading;
    }
    CarrierHealth::Good
}

#[cfg(test)]
mod tests {
    use super::*;
    use mistilteinn_transport::estimate::{
        CounterSample, Counters, Estimator, Observation, Outcome,
    };
    use std::time::Duration;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn desc(
        id: u32,
        scope: CarrierScope,
        tier: u8,
        requires_udp: bool,
        high_latency: bool,
        health: CarrierHealth,
    ) -> CarrierDesc {
        CarrierDesc {
            id: CarrierId(id),
            scope,
            tier,
            requires_udp,
            high_latency,
            health,
        }
    }

    // A representative fleet: fast foreign SFU (UDP), domestic SFU (UDP), domestic TURN (TCP),
    // domestic IMAP (high-latency), and the DNS tunnel — in preference order.
    fn fleet() -> Vec<CarrierDesc> {
        use CarrierHealth::Good;
        use CarrierScope::*;
        vec![
            desc(1, Foreign, 0, true, false, Good), // foreign SFU over UDP, fastest
            desc(2, Domestic, 1, true, false, Good), // domestic SFU over UDP
            desc(3, Domestic, 2, false, false, Good), // domestic TURN over TCP
            desc(4, Domestic, 3, false, true, Good), // IMAP, high-latency
            desc(5, DnsTunnel, 4, false, false, Good), // MultiDNS, failure-mode only
        ]
    }

    fn conds(state: NetworkState, udp_ok: bool) -> Conditions {
        Conditions { state, udp_ok }
    }

    #[test]
    fn healthy_prefers_fastest_and_never_dns() {
        // DNS (5) is failure-mode only: it is absent while other carriers are alive.
        let got = select(conds(NetworkState::Healthy, true), &fleet());
        assert_eq!(
            got,
            vec![CarrierId(1), CarrierId(2), CarrierId(3), CarrierId(4)]
        );
    }

    #[test]
    fn filtered_drops_foreign() {
        let got = select(conds(NetworkState::Filtered, true), &fleet());
        // foreign SFU (1) gone; DNS (5) still withheld (others alive).
        assert_eq!(got, vec![CarrierId(2), CarrierId(3), CarrierId(4)]);
    }

    #[test]
    fn udp_blocked_drops_udp_carriers() {
        let got = select(conds(NetworkState::Filtered, false), &fleet());
        // foreign gone (filtered) and both UDP SFUs gone (no UDP): TURN, IMAP remain; DNS withheld.
        assert_eq!(got, vec![CarrierId(3), CarrierId(4)]);
    }

    #[test]
    fn dns_only_keeps_only_the_tunnel() {
        assert_eq!(
            select(conds(NetworkState::DnsOnly, true), &fleet()),
            vec![CarrierId(5)]
        );
        // even with UDP blocked, the DNS tunnel (TCP-capable) stays.
        assert_eq!(
            select(conds(NetworkState::DnsOnly, false), &fleet()),
            vec![CarrierId(5)]
        );
    }

    #[test]
    fn dns_is_last_resort_when_all_else_dead() {
        use CarrierHealth::{Dead, Good};
        use CarrierScope::*;
        // Open network, but every data carrier is dead — only then does DNS get selected.
        let carriers = vec![
            desc(1, Foreign, 0, true, false, Dead),
            desc(2, Domestic, 1, false, false, Dead),
            desc(5, DnsTunnel, 4, false, false, Good),
        ];
        assert_eq!(
            select(conds(NetworkState::Healthy, true), &carriers),
            vec![CarrierId(5)]
        );
    }

    #[test]
    fn offline_selects_nothing() {
        assert!(select(conds(NetworkState::Offline, true), &fleet()).is_empty());
    }

    #[test]
    fn reserved_fast_rooms_is_one_plus_ten_percent() {
        assert_eq!(reserved_fast_rooms(0), 0);
        assert_eq!(reserved_fast_rooms(1), 1); // the +1 floor
        assert_eq!(reserved_fast_rooms(10), 2); // 1 + 10%
        assert_eq!(reserved_fast_rooms(20), 3);
        assert_eq!(reserved_fast_rooms(100), 11);
    }

    #[test]
    fn carries_by_carrier_shape() {
        use CarrierHealth::Good;
        use CarrierScope::*;
        let sfu = desc(1, Domestic, 0, true, false, Good); // not high-latency, not DNS
        let imap = desc(4, Domestic, 3, false, true, Good); // high-latency
        let dns = desc(5, DnsTunnel, 4, false, false, Good);
        // SFU carries both; IMAP bulk only; DNS interactive only.
        assert!(carries(&sfu, Class::Interactive) && carries(&sfu, Class::Bulk));
        assert!(!carries(&imap, Class::Interactive) && carries(&imap, Class::Bulk));
        assert!(carries(&dns, Class::Interactive) && !carries(&dns, Class::Bulk));
    }

    #[test]
    fn route_filters_select_by_class() {
        use CarrierHealth::{Dead, Good};
        use CarrierScope::*;
        // Only IMAP (bulk-only) and DNS (interactive-only) survive; SFUs dead.
        let carriers = vec![
            desc(1, Foreign, 0, true, false, Dead),
            desc(2, Domestic, 1, true, false, Dead),
            desc(4, Domestic, 3, false, true, Good),   // IMAP
            desc(5, DnsTunnel, 4, false, false, Good), // DNS
        ];
        let h = conds(NetworkState::Healthy, true);
        // IMAP is the only live primary, so select() returns it; DNS is withheld as last resort.
        // Bulk routes to IMAP; interactive has no live interactive-capable primary here.
        assert_eq!(route(Class::Bulk, h, &carriers), vec![CarrierId(4)]);
        assert!(route(Class::Interactive, h, &carriers).is_empty());

        // A healthy SFU carries both classes.
        let sfu = vec![desc(2, Domestic, 1, false, false, Good)];
        assert_eq!(route(Class::Interactive, h, &sfu), vec![CarrierId(2)]);
        assert_eq!(route(Class::Bulk, h, &sfu), vec![CarrierId(2)]);
    }

    #[test]
    fn direct_p2p_is_top_priority_but_open_network_and_udp_only() {
        use CarrierHealth::Good;
        use CarrierScope::*;
        // P2P (Direct, tier 0, needs UDP) ahead of Kontur (Domestic, tier 1).
        let carriers = vec![
            desc(1, Direct, 0, true, false, Good),
            desc(2, Domestic, 1, false, false, Good),
        ];
        // Open network with UDP: P2P preferred.
        assert_eq!(
            select(conds(NetworkState::Healthy, true), &carriers),
            vec![CarrierId(1), CarrierId(2)]
        );
        // Whitelist area: P2P dropped (like Foreign); the native carrier carries.
        assert_eq!(
            select(conds(NetworkState::Filtered, true), &carriers),
            vec![CarrierId(2)]
        );
        // UDP blocked: P2P dropped (needs UDP).
        assert_eq!(
            select(conds(NetworkState::Healthy, false), &carriers),
            vec![CarrierId(2)]
        );
    }

    #[test]
    fn health_orders_above_tier_and_excludes_dead() {
        use CarrierHealth::*;
        use CarrierScope::Domestic;
        let carriers = vec![
            desc(1, Domestic, 0, false, false, Degrading), // most preferred but dying
            desc(2, Domestic, 1, false, false, Good),      // healthy backup
            desc(3, Domestic, 2, false, false, Dead),      // excluded
        ];
        // Good backup is chosen over the degrading preferred one; dead is omitted.
        assert_eq!(
            select(conds(NetworkState::Healthy, true), &carriers),
            vec![CarrierId(2), CarrierId(1)]
        );
    }

    #[test]
    fn dns_feedback_only_with_imap_primary() {
        // Full fleet, open network: SFU is primary (low-RTT) → no DNS feedback.
        assert_eq!(
            dns_feedback(conds(NetworkState::Healthy, true), &fleet()),
            None
        );

        // Only IMAP (high-latency) and DNS alive → DNS offered as the feedback side-channel.
        use CarrierHealth::{Dead, Good};
        use CarrierScope::*;
        let imap_and_dns = vec![
            desc(1, Foreign, 0, true, false, Dead),
            desc(2, Domestic, 1, true, false, Dead),
            desc(3, Domestic, 2, false, false, Dead),
            desc(4, Domestic, 3, false, true, Good), // IMAP
            desc(5, DnsTunnel, 4, false, false, Good),
        ];
        assert_eq!(
            select(conds(NetworkState::Healthy, true), &imap_and_dns),
            vec![CarrierId(4)]
        );
        assert_eq!(
            dns_feedback(conds(NetworkState::Healthy, true), &imap_and_dns),
            Some(CarrierId(5))
        );

        // DnsOnly: DNS is the primary/last resort, not a feedback side-channel.
        assert_eq!(
            dns_feedback(conds(NetworkState::DnsOnly, true), &fleet()),
            None
        );
    }

    // ---- assess_health against real estimator output ----

    fn obs(seq: u64, phase: Phase, dur: Duration, at: Duration, outcome: Outcome) -> Observation {
        Observation {
            generation: 1,
            path: 0,
            direction: Direction::Download,
            kind: Kind::VerifiedDelivery,
            phase,
            sequence: seq,
            at,
            duration: dur,
            outcome,
        }
    }

    fn counter(at: Duration, delivered: u64, busy: bool) -> CounterSample {
        CounterSample {
            generation: 1,
            path: 0,
            direction: Direction::Download,
            at,
            totals: Counters {
                delivered_bytes: delivered,
                wire_bytes: delivered,
            },
            busy,
            pending: 0,
            in_flight: 0,
            window: 0,
        }
    }

    #[test]
    fn health_good_when_fresh_and_near_saturated() {
        let mut e = Estimator::new(1, 1, ms(3000), ms(250), ms(1000)).unwrap();
        // Low, steady RTT in both phases.
        e.fold(obs(1, Phase::Idle, ms(30), ms(100), Outcome::Measured))
            .unwrap();
        e.fold(obs(2, Phase::Loaded, ms(35), ms(150), Outcome::Measured))
            .unwrap();
        // One busy window: observed == saturated.
        e.fold_counters(counter(Duration::ZERO, 0, false)).unwrap();
        e.fold_counters(counter(ms(1000), 1_000_000, true)).unwrap();
        let m = e.model(ms(1000)).unwrap();
        assert_eq!(
            assess_health(&m, 0, Direction::Download),
            CarrierHealth::Good
        );
    }

    #[test]
    fn health_degrading_on_rate_drop() {
        let mut e = Estimator::new(1, 1, ms(5000), ms(250), ms(1000)).unwrap();
        e.fold(obs(1, Phase::Idle, ms(30), ms(100), Outcome::Measured))
            .unwrap();
        e.fold(obs(2, Phase::Loaded, ms(35), ms(150), Outcome::Measured))
            .unwrap();
        e.fold_counters(counter(Duration::ZERO, 0, false)).unwrap();
        e.fold_counters(counter(ms(1000), 1_000_000, true)).unwrap(); // saturated = 8 Mbps
                                                                      // A later idle (non-busy) window at a fraction of the rate: observed drops, saturated holds.
        e.fold_counters(counter(ms(2000), 1_050_000, false))
            .unwrap(); // +50 KB/s ≈ 400 kbps « 8 Mbps
        let m = e.model(ms(2000)).unwrap();
        assert_eq!(
            assess_health(&m, 0, Direction::Download),
            CarrierHealth::Degrading
        );
    }

    #[test]
    fn health_degrading_on_timeouts() {
        let mut e = Estimator::new(1, 1, ms(3000), ms(250), ms(1000)).unwrap();
        e.fold(obs(1, Phase::Idle, ms(30), ms(100), Outcome::Measured))
            .unwrap();
        e.fold(obs(2, Phase::Loaded, ms(35), ms(150), Outcome::Measured))
            .unwrap();
        e.fold(obs(
            3,
            Phase::Loaded,
            Duration::ZERO,
            ms(200),
            Outcome::Timeout,
        ))
        .unwrap();
        e.fold_counters(counter(Duration::ZERO, 0, false)).unwrap();
        e.fold_counters(counter(ms(1000), 1_000_000, true)).unwrap();
        let m = e.model(ms(1000)).unwrap();
        assert_eq!(
            assess_health(&m, 0, Direction::Download),
            CarrierHealth::Degrading
        );
    }

    #[test]
    fn health_dead_when_stale_with_timeouts() {
        let mut e = Estimator::new(1, 1, ms(1000), ms(250), ms(500)).unwrap();
        e.fold(obs(1, Phase::Loaded, ms(35), ms(100), Outcome::Measured))
            .unwrap();
        e.fold_counters(counter(Duration::ZERO, 0, false)).unwrap();
        e.fold_counters(counter(ms(300), 1000, true)).unwrap();
        // A recent timeout, long after the last measured sample and capacity window: the measured
        // delivery and the capacity window have aged past the ttl (→ Stale), while the timeout is
        // still in-window, so the only fresh evidence is failure.
        e.fold(obs(
            2,
            Phase::Loaded,
            Duration::ZERO,
            ms(4500),
            Outcome::Timeout,
        ))
        .unwrap();
        let m = e.model(ms(5000)).unwrap();
        assert_eq!(
            assess_health(&m, 0, Direction::Download),
            CarrierHealth::Dead
        );
    }

    #[test]
    fn health_unknown_without_evidence() {
        let mut e = Estimator::new(1, 2, ms(3000), ms(250), ms(1000)).unwrap();
        e.fold(obs(1, Phase::Loaded, ms(35), ms(150), Outcome::Measured))
            .unwrap();
        let m = e.model(ms(150)).unwrap();
        // Path 1 has no observations at all.
        assert_eq!(
            assess_health(&m, 1, Direction::Download),
            CarrierHealth::Unknown
        );
        // Out-of-range path is Unknown, not a panic.
        assert_eq!(
            assess_health(&m, 9, Direction::Download),
            CarrierHealth::Unknown
        );
    }
}
