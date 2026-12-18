//! A fault-injection [`Link`] wrapper: it wraps any inner `Link` and injects, controllable at
//! runtime through a shared [`FaultState`] handle, the adversities the VPS redundancy proof needs —
//! message loss, added latency/jitter, a bandwidth cap, and hard death — without touching a real
//! carrier room. A test flips conditions mid-session through the handle (atomics), so one loopback
//! pair can simulate a carrier degrading and dying.
//!
//! Loss is injected on the **egress (send) path** only: a dropped send never reaches the peer, which
//! on a loopback pair covers both directions of a conversation (each end sends). Because a `Link` is
//! a *reliable, ordered* channel (the mux assumes no gaps), injected loss is for exercising the
//! wrapper and for driving a carrier toward death — not something the session layer repairs. Latency,
//! the bandwidth cap and hard death are the faults that actually drive failover/restoration.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::{Caps, Error, Link, Result};

/// Runtime-controllable fault conditions shared between a test and a [`FaultLink`]. Cheap to clone
/// the `Arc`; every setter is immediate and lock-free (the token bucket aside), so a test flips
/// conditions mid-session.
pub struct FaultState {
    loss_ppm: AtomicU32, // probability a send is dropped, parts per million
    latency_ms: AtomicU64,
    jitter_ms: AtomicU64,             // uniform extra delay in [0, jitter_ms]
    rate_bps: AtomicU64,              // egress bandwidth cap, bytes/s (0 = unlimited)
    dead: AtomicBool,                 // every send/recv returns Err(Closed)
    dead_notify: tokio::sync::Notify, // wakes a recv already parked inside the inner link
    rng: AtomicU64,                   // xorshift state for loss/jitter (racy is fine)
    bucket: Mutex<Bucket>,
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

impl Default for FaultState {
    fn default() -> Self {
        FaultState {
            loss_ppm: AtomicU32::new(0),
            latency_ms: AtomicU64::new(0),
            jitter_ms: AtomicU64::new(0),
            rate_bps: AtomicU64::new(0),
            dead: AtomicBool::new(false),
            dead_notify: tokio::sync::Notify::new(),
            rng: AtomicU64::new(0x9e3779b97f4a7c15),
            bucket: Mutex::new(Bucket {
                tokens: 0.0,
                last: Instant::now(),
            }),
        }
    }
}

impl FaultState {
    /// A fresh, fault-free state (healthy carrier).
    pub fn healthy() -> std::sync::Arc<FaultState> {
        std::sync::Arc::new(FaultState::default())
    }

    /// Fraction of sends to drop, clamped to [0, 1].
    pub fn set_loss(&self, frac: f64) {
        self.loss_ppm
            .store((frac.clamp(0.0, 1.0) * 1_000_000.0) as u32, Relaxed);
    }

    /// Fixed added delay plus a uniform jitter in `[0, jitter_ms]`, applied to each send and recv.
    pub fn set_latency(&self, latency_ms: u64, jitter_ms: u64) {
        self.latency_ms.store(latency_ms, Relaxed);
        self.jitter_ms.store(jitter_ms, Relaxed);
    }

    /// Egress bandwidth cap in bytes/s; 0 lifts the cap.
    pub fn set_rate(&self, bytes_per_s: u64) {
        self.rate_bps.store(bytes_per_s, Relaxed);
    }

    /// Kill the link: every subsequent send/recv returns [`Error::Closed`] (a carrier dying with no
    /// room teardown). Also unblocks a recv already parked inside the inner link, as a real carrier's
    /// pending read errors out when the connection drops.
    pub fn kill(&self) {
        self.dead.store(true, Relaxed);
        self.dead_notify.notify_waiters();
    }

    /// Resolves once the link is dead. Uses the standard `Notify` pattern (register, then re-check)
    /// so a `kill` between the check and the await is not missed.
    async fn await_death(&self) {
        loop {
            let n = self.dead_notify.notified();
            if self.dead.load(Relaxed) {
                return;
            }
            n.await;
        }
    }

    /// Clear every fault, including a prior [`kill`](Self::kill) (a carrier recovered).
    pub fn heal(&self) {
        self.dead.store(false, Relaxed);
        self.loss_ppm.store(0, Relaxed);
        self.latency_ms.store(0, Relaxed);
        self.jitter_ms.store(0, Relaxed);
        self.rate_bps.store(0, Relaxed);
    }

    /// Preset: raise loss and latency to a degraded-but-alive level (the signal that should trigger a
    /// proactive failover before the carrier dies).
    pub fn degrade(&self, loss: f64, latency_ms: u64) {
        self.set_loss(loss);
        self.set_latency(latency_ms, latency_ms / 2);
    }

    fn is_dead(&self) -> bool {
        self.dead.load(Relaxed)
    }

    fn next_rand(&self) -> u64 {
        let mut x = self.rng.load(Relaxed);
        if x == 0 {
            x = 0x9e3779b97f4a7c15;
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng.store(x, Relaxed);
        x
    }

    fn should_drop(&self) -> bool {
        let ppm = self.loss_ppm.load(Relaxed);
        ppm > 0 && (self.next_rand() % 1_000_000) < ppm as u64
    }

    /// Total delay to apply before forwarding: fixed latency + uniform jitter.
    fn delay(&self) -> Duration {
        let base = self.latency_ms.load(Relaxed);
        let jitter = self.jitter_ms.load(Relaxed);
        let extra = if jitter > 0 {
            self.next_rand() % (jitter + 1)
        } else {
            0
        };
        Duration::from_millis(base + extra)
    }

    /// Token-bucket wait for sending `n` bytes under the current rate cap (0 = no wait).
    fn throttle(&self, n: usize) -> Duration {
        let rate = self.rate_bps.load(Relaxed) as f64;
        if rate <= 0.0 {
            return Duration::ZERO;
        }
        let mut b = self.bucket.lock().unwrap();
        let now = Instant::now();
        b.tokens = (b.tokens + now.duration_since(b.last).as_secs_f64() * rate).min(rate); // cap = 1s burst
        b.last = now;
        let need = n as f64;
        if b.tokens >= need {
            b.tokens -= need;
            Duration::ZERO
        } else {
            let deficit = need - b.tokens;
            b.tokens = 0.0;
            Duration::from_secs_f64(deficit / rate)
        }
    }
}

/// An inner [`Link`] with runtime fault injection driven by a shared [`FaultState`].
pub struct FaultLink {
    inner: Box<dyn Link>,
    state: std::sync::Arc<FaultState>,
}

impl FaultLink {
    /// Wrap `inner`, driven by `state` (share one `state` across both ends of a pair to fault the
    /// whole carrier at once).
    pub fn new(inner: Box<dyn Link>, state: std::sync::Arc<FaultState>) -> FaultLink {
        FaultLink { inner, state }
    }
}

#[async_trait]
impl Link for FaultLink {
    fn caps(&self) -> Caps {
        self.inner.caps()
    }

    async fn send(&self, msg: &[u8]) -> Result<()> {
        if self.state.is_dead() {
            return Err(Error::Closed);
        }
        let wait = self.state.throttle(msg.len()) + self.state.delay();
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
        if self.state.is_dead() {
            return Err(Error::Closed); // died while we were delayed
        }
        if self.state.should_drop() {
            return Ok(()); // silently dropped: never reaches the peer
        }
        self.inner.send(msg).await
    }

    async fn recv(&self) -> Result<Vec<u8>> {
        if self.state.is_dead() {
            return Err(Error::Closed);
        }
        // A pending read must error the moment the carrier dies (a dropped connection), not block on
        // a loopback channel that never closes — mux's abrupt-failover path keys on this.
        let msg = tokio::select! {
            biased;
            _ = self.state.await_death() => return Err(Error::Closed),
            r = self.inner.recv() => r?,
        };
        let d = self.state.delay();
        if !d.is_zero() {
            tokio::time::sleep(d).await;
        }
        if self.state.is_dead() {
            return Err(Error::Closed);
        }
        Ok(msg)
    }

    async fn close(&self) {
        self.inner.close().await;
    }
}

/// A fault-wrapped loopback pair sharing one [`FaultState`]: killing/degrading the state faults both
/// ends at once. Convenience for tests and the redundancy harness.
pub fn pair_with(
    state: std::sync::Arc<FaultState>,
) -> (Box<dyn Link>, Box<dyn Link>, std::sync::Arc<FaultState>) {
    let (a, b) = crate::loopback::pair();
    (
        Box::new(FaultLink::new(a, state.clone())),
        Box::new(FaultLink::new(b, state.clone())),
        state,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::loopback;
    use std::time::Instant;

    #[tokio::test]
    async fn clean_passthrough_when_healthy() {
        let (a, b, _s) = pair_with(FaultState::healthy());
        a.send(b"hi").await.unwrap();
        assert_eq!(b.recv().await.unwrap(), b"hi");
    }

    #[tokio::test]
    async fn hard_death_errors_both_directions() {
        let (a, b, s) = pair_with(FaultState::healthy());
        a.send(b"ok").await.unwrap();
        assert_eq!(b.recv().await.unwrap(), b"ok");
        s.kill();
        assert!(a.send(b"x").await.is_err());
        assert!(b.recv().await.is_err());
        // Revive restores the link.
        s.heal();
        a.send(b"back").await.unwrap();
        assert_eq!(b.recv().await.unwrap(), b"back");
    }

    #[tokio::test]
    async fn full_loss_drops_every_send() {
        let (a, inner_b) = loopback::pair();
        let s = FaultState::healthy();
        let a = FaultLink::new(a, s.clone());
        s.set_loss(1.0);
        for _ in 0..20 {
            a.send(b"lost").await.unwrap(); // Ok, but nothing arrives
        }
        // Nothing was forwarded: a recv times out rather than yielding a message.
        let got = tokio::time::timeout(Duration::from_millis(50), inner_b.recv()).await;
        assert!(
            got.is_err(),
            "no message should have crossed under 100% loss"
        );
    }

    #[tokio::test]
    async fn partial_loss_drops_roughly_its_fraction() {
        let (a, inner_b) = loopback::pair();
        let s = FaultState::healthy();
        let a = FaultLink::new(a, s.clone());
        s.set_loss(0.5);
        let n = 2000;
        // Drain concurrently: the loopback channel is bounded, so an undrained sender would block.
        let drain = tokio::spawn(async move {
            let mut delivered = 0;
            while inner_b.recv().await.is_ok() {
                delivered += 1;
            }
            delivered
        });
        for _ in 0..n {
            a.send(b"m").await.unwrap();
        }
        drop(a); // close the sender so the drain terminates
        let delivered: i32 = drain.await.unwrap();
        // 50% loss over 2000 sends: expect well inside [30%, 70%].
        assert!(
            (600..=1400).contains(&delivered),
            "delivered {delivered} of {n}, outside the expected band for 50% loss"
        );
    }

    #[tokio::test]
    async fn latency_delays_delivery() {
        let (a, b, s) = pair_with(FaultState::healthy());
        s.set_latency(40, 0);
        let t = Instant::now();
        a.send(b"slow").await.unwrap();
        let _ = b.recv().await.unwrap();
        assert!(
            t.elapsed() >= Duration::from_millis(40),
            "expected >=40ms, got {:?}",
            t.elapsed()
        );
    }

    #[tokio::test]
    async fn bandwidth_cap_throttles_a_burst() {
        let (a, b, s) = pair_with(FaultState::healthy());
        s.set_rate(10_000); // 10 KB/s
        let chunk = vec![0u8; 5_000];
        // Drain the receiver so sends are not queue-blocked.
        let drain = tokio::spawn(async move { while b.recv().await.is_ok() {} });
        let t = Instant::now();
        for _ in 0..6 {
            a.send(&chunk).await.unwrap(); // 30 KB total at 10 KB/s ⇒ ~2s after the 1s burst
        }
        let elapsed = t.elapsed();
        drop(a);
        let _ = drain.await;
        assert!(
            elapsed >= Duration::from_millis(1500),
            "30KB at 10KB/s should take >=1.5s, took {elapsed:?}"
        );
    }
}
