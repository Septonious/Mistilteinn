//! Passive capacity estimation (ported from ITOM `engine/estimate/capacity.go`, 2.0-rework).
//!
//! The owner folds cumulative byte counters sampled at interval boundaries; this module derives
//! delivery-rate windows and validates deltas. No I/O, no active measurement. A `Saturated` window
//! is an achieved busy-window rate, not a physical ceiling — do not sum saturated rates across
//! paths that share a bottleneck.
//!
//! shortcut: dropped ITOM's per-size workload mix (`SizeMix`/literal-byte cohorts) — diagnostic
//! only; re-add if a controller ever needs the delivered message-size distribution.

use std::time::Duration;

use super::timing::{Direction, State, DIRECTIONS};
use super::EstimateError;

const MAX_PATHS: usize = 32;

/// Cumulative, within one generation and one measurement scope. `delivered_bytes` is unique
/// receiver-verified useful bytes (not wire bytes, retransmissions or attempts). `wire_bytes` is
/// physical bytes at the same local boundary, including retries. The owner deduplicates before
/// incrementing; this module validates monotonic deltas.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub delivered_bytes: u64,
    pub wire_bytes: u64,
}

/// A complete observation interval ending at `at`. `busy` must mean eligible work was offered
/// throughout the interval, not merely a nonempty queue at the end: credit-starved and idle
/// intervals set `busy = false`. `pending`/`in_flight`/`window` are instantaneous. The first
/// accepted sample on a (path, direction) only establishes a baseline.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CounterSample {
    pub generation: u64,
    pub path: usize,
    pub direction: Direction,
    pub at: Duration,
    pub totals: Counters,
    pub busy: bool,
    pub pending: u64,
    pub in_flight: u64,
    pub window: u64,
}

/// A derived delivery-rate window.
#[derive(Clone, Copy, Debug, Default)]
pub struct RateWindow {
    pub state: State,
    pub start: Duration,
    pub end: Duration,
    pub age: Duration,
    pub useful_bps: u64,
    pub wire_bps: u64,
    pub useful_bytes: u64,
    pub wire_bytes: u64,
    pub busy: bool,
}

/// Per-path, per-direction capacity snapshot.
#[derive(Clone, Copy, Debug, Default)]
pub struct CapacityPath {
    pub observed: RateWindow,
    pub saturated: RateWindow,
    pub pending: u64,
    pub in_flight: u64,
    pub window: u64,
    pub queue_state: State,
}

#[derive(Clone, Copy, Default)]
struct CapacityTrack {
    initialized: bool,
    last: CounterSample,
    observed: RateWindow,
    saturated: RateWindow,
}

/// Scheduler-owned passive capacity estimator for a fixed set of paths.
pub struct Capacity {
    pub(super) generation: u64,
    tracks: Vec<[CapacityTrack; DIRECTIONS]>,
    ttl: Duration,
    min_window: Duration,
    max_window: Duration,
    pub(super) last: Duration,
    pub(super) last_model: Duration,
}

/// An independent capacity snapshot across all paths.
#[derive(Clone)]
pub struct CapacityModel {
    pub generation: u64,
    pub paths: Vec<[CapacityPath; DIRECTIONS]>,
}

impl Capacity {
    pub fn new(
        generation: u64,
        paths: usize,
        ttl: Duration,
        min_window: Duration,
        max_window: Duration,
    ) -> Result<Capacity, EstimateError> {
        if generation == 0
            || paths == 0
            || paths > MAX_PATHS
            || min_window.is_zero()
            || max_window < min_window
            || ttl < max_window
        {
            return Err(EstimateError::Capacity);
        }
        Ok(Capacity {
            generation,
            tracks: vec![[CapacityTrack::default(); DIRECTIONS]; paths],
            ttl,
            min_window,
            max_window,
            last: Duration::ZERO,
            last_model: Duration::ZERO,
        })
    }

    pub fn reset(&mut self, generation: u64) -> Result<(), EstimateError> {
        if generation <= self.generation {
            return Err(EstimateError::Capacity);
        }
        for t in &mut self.tracks {
            *t = [CapacityTrack::default(); DIRECTIONS];
        }
        self.generation = generation;
        self.last = Duration::ZERO;
        self.last_model = Duration::ZERO;
        Ok(())
    }

    /// Folds one cumulative counter sample. `Ok(false)` means not accepted (duplicate or older
    /// generation); `Err` means malformed or non-monotonic.
    pub fn fold(&mut self, s: CounterSample) -> Result<bool, EstimateError> {
        if s.generation < self.generation {
            return Ok(false);
        }
        if s.generation != self.generation || s.path >= self.tracks.len() {
            return Err(EstimateError::Capacity);
        }
        let (min_window, max_window) = (self.min_window, self.max_window);
        let p = &mut self.tracks[s.path][s.direction as usize];
        if p.initialized {
            let old = p.last;
            if s.at == old.at && s == old {
                return Ok(false);
            }
            if s.at <= old.at
                || s.totals.delivered_bytes < old.totals.delivered_bytes
                || s.totals.wire_bytes < old.totals.wire_bytes
            {
                return Err(EstimateError::Capacity);
            }
            let d = s.at - old.at;
            // Short intervals are rejected, not coalesced: `busy` describes the interval since the
            // last accepted sample, and the caller owns sampling cadence.
            if d < min_window {
                return Err(EstimateError::Capacity);
            }
            if d <= max_window {
                let useful = s.totals.delivered_bytes - old.totals.delivered_bytes;
                let wire = s.totals.wire_bytes - old.totals.wire_bytes;
                let (Some(u), Some(w)) = (bps(useful, d), bps(wire, d)) else {
                    return Err(EstimateError::Capacity);
                };
                p.observed = RateWindow {
                    state: State::Fresh,
                    start: old.at,
                    end: s.at,
                    age: Duration::ZERO,
                    useful_bps: u,
                    wire_bps: w,
                    useful_bytes: useful,
                    wire_bytes: wire,
                    busy: s.busy,
                };
                // Zero verified useful delivery is evidence of no progress, not a positive
                // capacity estimate; keep it visible to the controller.
                if s.busy {
                    p.saturated = p.observed;
                }
            } else {
                // No inference over an unobserved gap; do not extend stale evidence.
                p.observed = RateWindow::default();
                p.saturated = RateWindow::default();
            }
        }
        p.initialized = true;
        p.last = s;
        if s.at > self.last {
            self.last = s.at;
        }
        Ok(true)
    }

    pub fn model(&mut self, now: Duration) -> Result<CapacityModel, EstimateError> {
        if now < self.last || now < self.last_model {
            return Err(EstimateError::Capacity);
        }
        self.last_model = now;
        let ttl = self.ttl;
        let paths = self
            .tracks
            .iter()
            .map(|dirs| {
                std::array::from_fn(|d| {
                    let p = &dirs[d];
                    if !p.initialized {
                        return CapacityPath::default();
                    }
                    let queue_state = if now.saturating_sub(p.last.at) > ttl {
                        State::Stale
                    } else {
                        State::Fresh
                    };
                    CapacityPath {
                        observed: age_window(p.observed, now, ttl),
                        saturated: age_window(p.saturated, now, ttl),
                        pending: p.last.pending,
                        in_flight: p.last.in_flight,
                        window: p.last.window,
                        queue_state,
                    }
                })
            })
            .collect();
        Ok(CapacityModel {
            generation: self.generation,
            paths,
        })
    }
}

/// Bits per second as integer arithmetic; `None` when the interval is zero or the result would not
/// fit in u64. Uses u128 intermediates so `bytes * 8e9` cannot overflow.
pub(super) fn bps(bytes: u64, d: Duration) -> Option<u64> {
    let nanos = d.as_nanos();
    if nanos == 0 {
        return None;
    }
    let bits = (bytes as u128) * 8 * 1_000_000_000u128;
    u64::try_from(bits / nanos).ok()
}

fn age_window(mut w: RateWindow, now: Duration, ttl: Duration) -> RateWindow {
    if w.state == State::Unknown {
        return w;
    }
    w.age = now.saturating_sub(w.end);
    if w.age > ttl {
        w.state = State::Stale;
    }
    w
}
