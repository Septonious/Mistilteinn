//! Passive latency estimation (ported from ITOM `engine/estimate/timing.go`, 2.0-rework).
//!
//! The owner folds locally measured, already-completed operations; this module performs no I/O and
//! makes no transport policy. Timing observations are distinct from capacity ones. Separate storage
//! and read timings must never be treated as an end-to-end RTT: each `Kind` is independent evidence.
//!
//! Scheduler-owned and NOT concurrency-safe: one owner calls `fold`, `reset`, `model`. The hot path
//! uses fixed storage and no allocation. Bounded histories evict the oldest arrival; completions
//! outside the sequence window are ignored (diagnostic dedup, not protocol replay protection).
//!
//! shortcut: dropped ITOM's per-size cohorts (`bySize`) — diagnostic only, not a routing input;
//! re-add a size dimension if the router ever needs per-message-size latency.

use std::time::Duration;

use super::EstimateError;

const MAX_PATHS: usize = 32;
const HISTORY: usize = 128;
const DEDUP_WINDOW: u64 = 256;

pub(super) const DIRECTIONS: usize = 2;
pub(super) const KINDS: usize = 3;
pub(super) const PHASES: usize = 2;

/// Traffic direction of a sample.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Direction {
    #[default]
    Upload,
    Download,
}

/// Which completion signal produced the sample. Distinct evidence sources; never subtract one
/// kind's timing from another's to synthesize an RTT.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Kind {
    /// A send/publish operation completed at the local carrier boundary.
    #[default]
    SendCompletion,
    /// A read/fetch operation completed locally.
    ReadCompletion,
    /// End-to-end delivery was verified by an authenticated receipt.
    VerifiedDelivery,
}

/// Whether the link was carrying a loaded flight when the sample was taken (bufferbloat signal).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Phase {
    #[default]
    Idle,
    Loaded,
}

/// The result of the measured operation. Unknown or ambiguous timing must not be encoded as a zero
/// measured latency; use `Ambiguous`/`Timeout`, which contribute counts but never latency samples.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Outcome {
    #[default]
    Measured,
    Ambiguous,
    Timeout,
}

/// A locally measured, completed operation. `sequence` is a positive, locally assigned, nonwrapping
/// id within a (path, direction, kind, generation). `at` is an offset on a single local monotonic
/// clock; `duration` must have been measured by that same clock. A peer report must be timestamped
/// locally — peer wall clocks are never subtracted.
#[derive(Clone, Copy, Debug)]
pub struct Observation {
    pub generation: u64,
    pub path: usize,
    pub direction: Direction,
    pub kind: Kind,
    pub phase: Phase,
    pub sequence: u64,
    pub at: Duration,
    pub duration: Duration,
    pub outcome: Outcome,
}

#[derive(Clone, Copy, Default)]
struct Sample {
    at: Duration,
    duration: Duration,
    outcome: Outcome,
}

#[derive(Clone)]
struct HistoryRing {
    data: [Sample; HISTORY],
    n: usize,
    next: usize,
    ever_measured: bool,
    latest_measured: Duration,
}

impl Default for HistoryRing {
    fn default() -> Self {
        HistoryRing {
            data: [Sample::default(); HISTORY],
            n: 0,
            next: 0,
            ever_measured: false,
            latest_measured: Duration::ZERO,
        }
    }
}

impl HistoryRing {
    fn add(&mut self, s: Sample) {
        if s.outcome == Outcome::Measured {
            if !self.ever_measured || s.at > self.latest_measured {
                self.latest_measured = s.at;
            }
            self.ever_measured = true;
        }
        self.data[self.next] = s;
        self.next = (self.next + 1) % HISTORY;
        if self.n < HISTORY {
            self.n += 1;
        }
    }
}

#[derive(Clone)]
struct TimingPath {
    seen: [u64; DEDUP_WINDOW as usize],
    high: u64,
    phase: [HistoryRing; PHASES],
}

impl Default for TimingPath {
    fn default() -> Self {
        TimingPath {
            seen: [0; DEDUP_WINDOW as usize],
            high: 0,
            phase: std::array::from_fn(|_| HistoryRing::default()),
        }
    }
}

impl TimingPath {
    /// Returns false for a duplicate or out-of-window sequence (diagnostic dedup).
    fn remember(&mut self, seq: u64) -> bool {
        if self.high >= DEDUP_WINDOW && seq <= self.high - DEDUP_WINDOW {
            return false;
        }
        let index = (seq % DEDUP_WINDOW) as usize;
        if self.seen[index] == seq {
            return false;
        }
        self.seen[index] = seq;
        if seq > self.high {
            self.high = seq;
        }
        true
    }
}

#[derive(Clone, Default)]
struct PathRings {
    direction: [[TimingPath; KINDS]; DIRECTIONS],
}

/// Scheduler-owned passive latency estimator for a fixed set of paths.
pub struct Timing {
    pub(super) generation: u64,
    paths: Vec<PathRings>,
    ttl: Duration,
    pub(super) last: Duration,
    pub(super) last_model: Duration,
}

impl Timing {
    pub fn new(generation: u64, paths: usize, ttl: Duration) -> Result<Timing, EstimateError> {
        if generation == 0 || paths == 0 || paths > MAX_PATHS || ttl.is_zero() {
            return Err(EstimateError::Timing);
        }
        Ok(Timing {
            generation,
            paths: vec![PathRings::default(); paths],
            ttl,
            last: Duration::ZERO,
            last_model: Duration::ZERO,
        })
    }

    /// Clears observations, only on a strictly newer generation. Reusing an old generation is
    /// forbidden even when no samples have been recorded.
    pub fn reset(&mut self, generation: u64) -> Result<(), EstimateError> {
        if generation <= self.generation {
            return Err(EstimateError::Timing);
        }
        for p in &mut self.paths {
            *p = PathRings::default();
        }
        self.generation = generation;
        self.last = Duration::ZERO;
        self.last_model = Duration::ZERO;
        Ok(())
    }

    /// Folds one observation. `Ok(false)` means not accepted (duplicate or older generation);
    /// `Err` means malformed. A future generation requires an explicit `reset`. No operation here
    /// creates another observation or any network activity.
    pub fn fold(&mut self, o: Observation) -> Result<bool, EstimateError> {
        if o.generation < self.generation {
            return Ok(false);
        }
        if o.generation != self.generation || o.path >= self.paths.len() || o.sequence == 0 {
            return Err(EstimateError::Timing);
        }
        if o.outcome == Outcome::Measured {
            // Duration is unsigned in Rust, so only the upper bound and non-zero need checking.
            if o.duration.is_zero() || o.duration > o.at {
                return Err(EstimateError::Timing);
            }
        } else if !o.duration.is_zero() {
            return Err(EstimateError::Timing);
        }
        let p = &mut self.paths[o.path].direction[o.direction as usize][o.kind as usize];
        if !p.remember(o.sequence) {
            return Ok(false);
        }
        p.phase[o.phase as usize].add(Sample {
            at: o.at,
            duration: o.duration,
            outcome: o.outcome,
        });
        if o.at > self.last {
            self.last = o.at;
        }
        Ok(true)
    }

    /// Returns an independent snapshot. Bounded by the fixed history and path limits; uses no
    /// timers — freshness is evaluated against caller-supplied `now`.
    pub fn model(&mut self, now: Duration) -> Result<Model, EstimateError> {
        if now < self.last || now < self.last_model {
            return Err(EstimateError::Timing);
        }
        self.last_model = now;
        let ttl = self.ttl;
        let paths = self
            .paths
            .iter()
            .map(|p| PathTiming {
                measurements: std::array::from_fn(|d| {
                    std::array::from_fn(|k| {
                        std::array::from_fn(|ph| summarize(&p.direction[d][k].phase[ph], now, ttl))
                    })
                }),
            })
            .collect();
        Ok(Model {
            generation: self.generation,
            paths,
        })
    }
}

/// Freshness of a summarized measurement relative to the TTL.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum State {
    #[default]
    Unknown,
    Stale,
    Fresh,
}

/// A summarized latency distribution for one (path, direction, kind, phase) cohort.
#[derive(Clone, Copy, Debug, Default)]
pub struct Distribution {
    pub state: State,
    pub count: usize,
    pub ambiguous: usize,
    pub timeouts: usize,
    pub min: Duration,
    pub median: Duration,
    pub p95: Duration,
    pub p99: Duration,
    pub max: Duration,
    pub age: Duration,
}

/// Per-path timings. Index by `Direction`, `Kind`, `Phase` respectively.
#[derive(Clone)]
pub struct PathTiming {
    pub measurements: [[[Distribution; PHASES]; KINDS]; DIRECTIONS],
}

/// An independent timing snapshot across all paths.
#[derive(Clone)]
pub struct Model {
    pub generation: u64,
    pub paths: Vec<PathTiming>,
}

fn summarize(r: &HistoryRing, now: Duration, ttl: Duration) -> Distribution {
    let mut d = Distribution::default();
    let mut values = [Duration::ZERO; HISTORY];
    for s in r.data.iter().take(r.n) {
        if now.saturating_sub(s.at) > ttl {
            continue;
        }
        match s.outcome {
            Outcome::Measured => {
                values[d.count] = s.duration;
                d.count += 1;
            }
            Outcome::Ambiguous => d.ambiguous += 1,
            Outcome::Timeout => d.timeouts += 1,
        }
    }
    if r.ever_measured {
        d.age = now.saturating_sub(r.latest_measured);
        d.state = State::Stale;
    }
    if d.count == 0 {
        return d;
    }
    d.state = State::Fresh;
    let a = &mut values[..d.count];
    a.sort_unstable();
    let len = a.len();
    // Nearest rank, matching the qualification RTT percentile definition.
    d.min = a[0];
    d.median = a[len.div_ceil(2) - 1];
    d.p95 = a[(95 * len).div_ceil(100) - 1];
    d.p99 = a[(99 * len).div_ceil(100) - 1];
    d.max = a[len - 1];
    d
}
