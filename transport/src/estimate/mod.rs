//! The passive network estimator (ported from ITOM `engine/estimate`, 2.0-rework branch).
//!
//! This is the measurement boundary: the owner folds locally measured, already-completed
//! operations ([`Observation`]) and cumulative byte counters ([`CounterSample`]); the estimator
//! never performs I/O, never probes, and makes no transport policy. [`Timing`] (latency
//! distributions) and [`Capacity`] (delivery-rate windows) are kept as distinct evidence sources
//! and only combined into a read-only [`NetworkModel`] snapshot for the router/scheduler to rank
//! links by. A `generation` gates every fold and advances only via `reset`, so a link rekey (new
//! MT/1 epoch, spec §3.2) discards stale measurements rather than mixing them across paths.
//!
//! Scheduler-owned and NOT concurrency-safe: a single owner calls `fold`, `fold_counters`,
//! `reset`, `model`.

use std::time::Duration;

pub mod capacity;
pub mod timing;

pub use capacity::{Capacity, CapacityModel, CapacityPath, CounterSample, Counters, RateWindow};
pub use timing::{
    Direction, Distribution, Kind, Model, Observation, Outcome, PathTiming, Phase, State, Timing,
};

/// A rejected fold input. Not an error: a duplicate or old-generation sample returns `Ok(false)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EstimateError {
    /// A malformed timing observation.
    Timing,
    /// A malformed or non-monotonic capacity sample.
    Capacity,
}

impl std::fmt::Display for EstimateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EstimateError::Timing => write!(f, "estimate: invalid passive timing observation"),
            EstimateError::Capacity => write!(f, "estimate: invalid capacity observation"),
        }
    }
}

impl std::error::Error for EstimateError {}

/// A generation-consistent snapshot of both passive components. Timing and capacity remain
/// distinct evidence; no active measurement is generated to produce it.
#[derive(Clone)]
pub struct NetworkModel {
    pub generation: u64,
    pub at: Duration,
    pub timing: Model,
    pub capacity: CapacityModel,
}

/// Owns both passive components over one fixed set of paths.
pub struct Estimator {
    timing: Timing,
    capacity: Capacity,
}

impl Estimator {
    /// Builds an estimator for `paths` links. `ttl` bounds freshness; `min_window`/`max_window`
    /// bound the capacity sampling interval (`ttl >= max_window >= min_window > 0`).
    pub fn new(
        generation: u64,
        paths: usize,
        ttl: Duration,
        min_window: Duration,
        max_window: Duration,
    ) -> Result<Estimator, EstimateError> {
        // Validate capacity first, avoiding allocating the larger timing histories for an invalid
        // sampling configuration.
        let capacity = Capacity::new(generation, paths, ttl, min_window, max_window)?;
        let timing = Timing::new(generation, paths, ttl)?;
        Ok(Estimator { timing, capacity })
    }

    /// Folds one latency observation.
    pub fn fold(&mut self, o: Observation) -> Result<bool, EstimateError> {
        self.timing.fold(o)
    }

    /// Folds one cumulative capacity sample.
    pub fn fold_counters(&mut self, s: CounterSample) -> Result<bool, EstimateError> {
        self.capacity.fold(s)
    }

    /// Resets both components to a strictly newer generation, discarding all observations.
    pub fn reset(&mut self, generation: u64) -> Result<(), EstimateError> {
        if generation <= self.timing.generation || generation <= self.capacity.generation {
            return Err(EstimateError::Timing);
        }
        // Both only reject non-increasing generations, checked above; neither does external work.
        self.timing.reset(generation)?;
        self.capacity.reset(generation)
    }

    /// Produces an independent snapshot. `now` must not precede any previously observed or modeled
    /// instant on either component.
    pub fn model(&mut self, now: Duration) -> Result<NetworkModel, EstimateError> {
        // Validate both clocks before advancing either snapshot cursor.
        if now < self.timing.last
            || now < self.timing.last_model
            || now < self.capacity.last
            || now < self.capacity.last_model
        {
            return Err(EstimateError::Timing);
        }
        let timing = self.timing.model(now)?;
        let capacity = self.capacity.model(now)?;
        Ok(NetworkModel {
            generation: timing.generation,
            at: now,
            timing,
            capacity,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::capacity::bps;
    use super::*;
    use std::time::Duration;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn obs(seq: u64) -> Observation {
        Observation {
            generation: 1,
            path: 0,
            direction: Direction::Upload,
            kind: Kind::VerifiedDelivery,
            phase: Phase::Loaded,
            sequence: seq,
            at: ms(500),
            duration: ms(30),
            outcome: Outcome::Measured,
        }
    }
    fn dist(m: &Model, d: Direction, k: Kind, p: Phase) -> &Distribution {
        &m.paths[0].measurements[d as usize][k as usize][p as usize]
    }

    #[test]
    fn timing_separates_operation_and_delivery() {
        let mut t = Timing::new(1, 2, ms(1000)).unwrap();
        let mut o = obs(1);
        o.kind = Kind::SendCompletion;
        o.duration = ms(73);
        assert!(t.fold(o).unwrap());
        o.kind = Kind::ReadCompletion;
        o.duration = ms(6);
        assert!(t.fold(o).unwrap());
        o.kind = Kind::VerifiedDelivery;
        o.duration = ms(194);
        assert!(t.fold(o).unwrap());
        o.phase = Phase::Idle;
        o.sequence = 2;
        o.duration = ms(50);
        assert!(t.fold(o).unwrap());
        o.direction = Direction::Download;
        o.phase = Phase::Loaded;
        o.duration = ms(287);
        assert!(t.fold(o).unwrap());

        let m = t.model(ms(1000)).unwrap();
        for (d, k, p, want) in [
            (
                Direction::Upload,
                Kind::SendCompletion,
                Phase::Loaded,
                ms(73),
            ),
            (
                Direction::Upload,
                Kind::ReadCompletion,
                Phase::Loaded,
                ms(6),
            ),
            (
                Direction::Upload,
                Kind::VerifiedDelivery,
                Phase::Loaded,
                ms(194),
            ),
            (
                Direction::Upload,
                Kind::VerifiedDelivery,
                Phase::Idle,
                ms(50),
            ),
            (
                Direction::Download,
                Kind::VerifiedDelivery,
                Phase::Loaded,
                ms(287),
            ),
        ] {
            let g = dist(&m, d, k, p);
            assert_eq!(g.count, 1);
            assert_eq!(g.state, State::Fresh);
            assert_eq!(g.median, want);
        }
        // Unobserved path 1 is Unknown, not fabricated.
        assert_eq!(
            m.paths[1].measurements[Direction::Upload as usize][Kind::VerifiedDelivery as usize]
                [Phase::Loaded as usize]
                .state,
            State::Unknown
        );
    }

    #[test]
    fn timing_dedup_and_generation() {
        let mut t = Timing::new(1, 2, ms(1000)).unwrap();
        assert!(t.fold(obs(5)).unwrap());
        let mut o = obs(5);
        o.phase = Phase::Idle;
        assert!(!t.fold(o).unwrap()); // duplicate sequence
        o.sequence = 4;
        assert!(t.fold(o).unwrap());
        o.sequence = 1000;
        assert!(t.fold(o).unwrap());
        o.sequence = 5;
        assert!(!t.fold(o).unwrap()); // evicted out-of-window sequence
        t.reset(2).unwrap();
        assert!(!t.fold(o).unwrap()); // old generation (o.generation == 1)
        o.generation = 3;
        assert!(t.fold(o).is_err()); // future generation needs explicit reset
        assert!(t.reset(2).is_err()); // generation reuse
        let m = t.model(ms(1000)).unwrap();
        assert_eq!(m.generation, 2);
        assert_eq!(
            dist(&m, Direction::Upload, Kind::VerifiedDelivery, Phase::Idle).state,
            State::Unknown
        );
    }

    #[test]
    fn timing_ambiguity_and_expiry() {
        let mut t = Timing::new(1, 2, ms(1000)).unwrap();
        assert!(t.fold(obs(1)).unwrap());
        let mut o = obs(2);
        o.outcome = Outcome::Ambiguous;
        o.duration = Duration::ZERO;
        o.at = ms(600);
        assert!(t.fold(o).unwrap());
        o.sequence = 3;
        o.outcome = Outcome::Timeout;
        assert!(t.fold(o).unwrap());

        let m = t.model(ms(1000)).unwrap();
        let s = dist(&m, Direction::Upload, Kind::VerifiedDelivery, Phase::Loaded);
        assert_eq!(
            (s.count, s.ambiguous, s.timeouts, s.age),
            (1, 1, 1, ms(500))
        );

        assert!(t.model(ms(599)).is_err()); // clock regression

        let m = t.model(ms(1600)).unwrap();
        let s = dist(&m, Direction::Upload, Kind::VerifiedDelivery, Phase::Loaded);
        assert_eq!(s.state, State::Stale); // measured sample aged out past ttl
        assert_eq!((s.count, s.timeouts, s.ambiguous), (0, 1, 1));
        assert_eq!(s.median, Duration::ZERO);
    }

    #[test]
    fn timing_bounded_history_and_percentiles() {
        let mut t = Timing::new(1, 2, ms(1000)).unwrap();
        for i in 1..=200u64 {
            let mut o = obs(i);
            o.duration = ms(i);
            assert!(t.fold(o).unwrap());
        }
        let m = t.model(ms(1000)).unwrap();
        let s = dist(&m, Direction::Upload, Kind::VerifiedDelivery, Phase::Loaded);
        // Ring keeps the last 128 arrivals (durations 73..200 ms); nearest-rank percentiles.
        assert_eq!(s.count, 128);
        assert_eq!(s.min, ms(73));
        assert_eq!(s.median, ms(136));
        assert_eq!(s.p95, ms(194));
        assert_eq!(s.p99, ms(199));
        assert_eq!(s.max, ms(200));
    }

    #[test]
    fn timing_rejects_invalid_observations() {
        let mut t = Timing::new(1, 2, ms(1000)).unwrap();
        let mutators: [fn(&mut Observation); 5] = [
            |o| o.path = 2,                   // out of range
            |o| o.sequence = 0,               // zero sequence
            |o| o.duration = Duration::ZERO,  // measured must be positive
            |o| o.duration = ms(1000),        // duration > at (500 ms)
            |o| o.outcome = Outcome::Timeout, // non-measured must carry zero duration
        ];
        for mutate in mutators {
            let mut o = obs(1);
            mutate(&mut o);
            assert!(t.fold(o).is_err());
        }
        assert!(t.fold(obs(1)).unwrap()); // a valid one still lands
    }

    #[test]
    fn timing_model_is_independent_snapshot() {
        let mut t = Timing::new(1, 1, ms(1000)).unwrap();
        assert!(t.fold(obs(1)).unwrap());
        let m1 = t.model(ms(1000)).unwrap();
        let before = *dist(
            &m1,
            Direction::Upload,
            Kind::VerifiedDelivery,
            Phase::Loaded,
        );
        let m2 = t.model(ms(1000)).unwrap();
        let after = *dist(
            &m2,
            Direction::Upload,
            Kind::VerifiedDelivery,
            Phase::Loaded,
        );
        assert_eq!(before.count, after.count);
        assert_eq!(before.median, after.median);
    }

    #[test]
    fn timing_constructor_bounds() {
        assert!(Timing::new(0, 1, ms(1000)).is_err());
        assert!(Timing::new(1, 0, ms(1000)).is_err());
        assert!(Timing::new(1, 33, ms(1000)).is_err());
        assert!(Timing::new(1, 1, Duration::ZERO).is_err());
    }

    fn sample_at(at: Duration, n: u64, w: u64, busy: bool) -> CounterSample {
        CounterSample {
            generation: 1,
            path: 0,
            direction: Direction::Upload,
            at,
            totals: Counters {
                delivered_bytes: n,
                wire_bytes: w,
            },
            busy,
            pending: 100,
            in_flight: 200,
            window: 400,
        }
    }

    fn cap() -> Capacity {
        Capacity::new(1, 2, ms(3000), ms(250), ms(1000)).unwrap()
    }

    #[test]
    fn capacity_uses_elapsed_verified_bytes() {
        let mut c = cap();
        assert!(c.fold(sample_at(Duration::ZERO, 0, 0, false)).unwrap());
        assert!(c
            .fold(sample_at(ms(1000), 12_500_000, 15_000_000, true))
            .unwrap());
        let m = c.model(ms(1000)).unwrap();
        let p = m.paths[0][Direction::Upload as usize];
        assert_eq!(p.observed.useful_bps, 100_000_000);
        assert_eq!(p.observed.wire_bps, 120_000_000);
        assert_eq!(p.saturated.useful_bps, p.observed.useful_bps);
        assert_eq!((p.pending, p.in_flight, p.window), (100, 200, 400));
        assert_eq!(
            m.paths[0][Direction::Download as usize].observed.state,
            State::Unknown
        );
        assert_eq!(
            m.paths[1][Direction::Upload as usize].observed.state,
            State::Unknown
        );
    }

    #[test]
    fn capacity_send_bytes_are_not_useful_delivery() {
        let mut c = cap();
        assert!(c.fold(sample_at(Duration::ZERO, 0, 0, false)).unwrap());
        assert!(c.fold(sample_at(ms(1000), 0, 1_000_000, true)).unwrap());
        let p = c.model(ms(1000)).unwrap().paths[0][Direction::Upload as usize];
        assert_eq!(p.observed.useful_bps, 0);
        assert_eq!(p.observed.wire_bps, 8_000_000);
        assert_eq!(p.saturated.useful_bytes, 0);
    }

    #[test]
    fn capacity_app_limited_does_not_refresh_saturated() {
        let mut c = cap();
        assert!(c.fold(sample_at(Duration::ZERO, 0, 0, false)).unwrap());
        assert!(c
            .fold(sample_at(ms(1000), 10_000_000, 12_000_000, true))
            .unwrap());
        for i in 2..=5u64 {
            assert!(c
                .fold(sample_at(
                    ms(i * 1000),
                    10_000_000 + (i - 1) * 1000,
                    12_000_000 + (i - 1) * 2000,
                    false,
                ))
                .unwrap());
        }
        let p = c.model(ms(5000)).unwrap().paths[0][Direction::Upload as usize];
        assert_eq!(p.observed.useful_bps, 8000); // last idle interval, 1000 B / 1 s
        assert_eq!(p.saturated.useful_bps, 80_000_000); // held from the busy window
        assert_eq!(p.saturated.state, State::Stale); // but aged out
        assert_eq!(p.queue_state, State::Fresh);
    }

    #[test]
    fn capacity_baseline_gap_and_epoch() {
        let mut c = cap();
        assert!(c.fold(sample_at(ms(1000), 1000, 2000, false)).unwrap());
        assert_eq!(
            c.model(ms(1000)).unwrap().paths[0][Direction::Upload as usize]
                .observed
                .state,
            State::Unknown // first sample is only a baseline
        );
        assert!(c.fold(sample_at(ms(2000), 2000, 4000, true)).unwrap());
        assert!(c.fold(sample_at(ms(4000), 3000, 6000, true)).unwrap()); // 2 s gap > max_window
        assert_eq!(
            c.model(ms(4000)).unwrap().paths[0][Direction::Upload as usize]
                .saturated
                .state,
            State::Unknown // no inference over an unobserved gap
        );
        c.reset(2).unwrap();
        // old generation rejected (not accepted, not an error)
        assert!(!c.fold(sample_at(ms(5000), 5000, 6000, true)).unwrap());
        let mut s = sample_at(Duration::ZERO, 0, 0, false);
        s.generation = 2;
        assert!(c.fold(s).unwrap());
        let m = c.model(Duration::ZERO).unwrap();
        assert_eq!(m.generation, 2);
    }

    #[test]
    fn capacity_rejects_regression_and_bad_cadence() {
        let mut c = cap();
        let s = sample_at(ms(1000), 100_000, 120_000, true);
        assert!(c.fold(s).unwrap());
        assert!(!c.fold(s).unwrap()); // exact duplicate
        let bad = [
            sample_at(ms(900), 200_000, 240_000, true), // at <= old.at
            sample_at(ms(1100), 200_000, 240_000, true), // interval < min_window
            sample_at(ms(2000), 90_000, 240_000, true), // delivered regressed
            sample_at(ms(2000), 200_000, 100_000, true), // wire regressed
            {
                let mut x = sample_at(ms(2000), 200_000, 240_000, true);
                x.generation = 2;
                x
            }, // future generation
        ];
        for b in bad {
            assert!(c.fold(b).is_err());
        }
        assert!(c.fold(sample_at(ms(2000), 200_000, 240_000, true)).unwrap());
        assert!(c.model(ms(1000)).is_err()); // snapshot rewind
    }

    #[test]
    fn capacity_bps_no_overflow() {
        assert_eq!(bps(u64::MAX, Duration::from_nanos(1)), None);
        assert_eq!(bps(1000, ms(1000)), Some(8000));
        assert_eq!(bps(100, Duration::ZERO), None);
    }

    #[test]
    fn estimator_combined_epoch_and_clock() {
        let mut e = Estimator::new(1, 1, ms(3000), ms(250), ms(1000)).unwrap();
        assert!(e.fold(obs(1)).unwrap());
        assert!(e
            .fold_counters(sample_at(Duration::ZERO, 0, 0, false))
            .unwrap());
        assert!(e
            .fold_counters(sample_at(ms(1000), 65536, 70000, true))
            .unwrap());
        // A partial snapshot (before the capacity clock) must fail and advance neither cursor.
        assert!(e.model(ms(750)).is_err());
        let m = e.model(ms(1000)).unwrap();
        assert_eq!(m.generation, 1);
        assert_eq!(m.timing.generation, 1);
        assert_eq!(m.capacity.generation, 1);
        assert_eq!(
            m.capacity.paths[0][Direction::Upload as usize]
                .observed
                .useful_bps,
            524_288 // 65536 B / 1 s * 8
        );
        e.reset(2).unwrap();
        assert!(!e.fold(obs(1)).unwrap()); // stale timing
                                           // stale counters rejected
        assert!(!e
            .fold_counters(sample_at(ms(1000), 65536, 70000, true))
            .unwrap());
        let m = e.model(Duration::ZERO).unwrap();
        assert_eq!(m.generation, 2);
        assert!(e.reset(2).is_err()); // epoch reuse
    }

    #[test]
    fn estimator_invalid_configuration() {
        // ttl (1 s) < max_window (2 s)
        assert!(Estimator::new(1, 1, ms(1000), ms(1000), ms(2000)).is_err());
    }
}
