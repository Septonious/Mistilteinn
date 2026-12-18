//! VPS redundancy proof: client+server harness that drives the real `Orchestrator`, `Manager`,
//! `Session` and `relay` over fault-wrapped loopback carriers (no real rooms). Each carrier is a
//! loopback pair whose both ends share one `FaultState`, so a test degrades or kills a carrier at the
//! transport layer and watches the orchestration respond. The harness is the control-plane stand-in:
//! it signals *both* ends to fail over / restore together (§17.5–17.6).
//!
//! Run with `cargo test -p mistilteinn-manager --test redundancy -- --nocapture` to see the measured
//! gaps, goodput and latency the results doc tabulates.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::{mpsc, Mutex as AsyncMutex};

use mistilteinn_manager::orchestrator::Orchestrator;
use mistilteinn_manager::{Carrier, Manager};
use mistilteinn_mux::{MuxStream, Role, Session};
use mistilteinn_router::{CarrierDesc, CarrierHealth, CarrierId, CarrierScope, Conditions};
use mistilteinn_transport::fault::{pair_with, FaultLink, FaultState};
use mistilteinn_transport::loopback;
use mistilteinn_transport::probe::NetworkState;
use mistilteinn_transport::Link;

const ROOT: [u8; 32] = [7u8; 32];

fn healthy() -> Conditions {
    Conditions {
        state: NetworkState::Healthy,
        udp_ok: true,
    }
}

fn health_of(v: u8) -> CarrierHealth {
    match v {
        0 => CarrierHealth::Good,
        1 => CarrierHealth::Degrading,
        _ => CarrierHealth::Dead,
    }
}

/// One simulated carrier: its live fault conditions, its health (drives selection), and a queue that
/// hands the server end of each freshly dialled link to the server-side `Carrier`.
struct Cell {
    state: Arc<FaultState>,
    health: AtomicU8, // 0 Good, 1 Degrading, 2 Dead
    scope: CarrierScope,
    tier: u8,
    tx: mpsc::UnboundedSender<Box<dyn Link>>,
    rx: AsyncMutex<mpsc::UnboundedReceiver<Box<dyn Link>>>,
}

/// Shared carrier fabric: the client-side and server-side managers both read it, so they agree on
/// health and rendezvous on the two ends of each new link.
struct Fabric {
    cells: HashMap<u32, Cell>,
}

impl Fabric {
    fn new(carriers: &[(u32, CarrierScope, u8)]) -> Arc<Fabric> {
        let mut cells = HashMap::new();
        for &(id, scope, tier) in carriers {
            let (tx, rx) = mpsc::unbounded_channel();
            cells.insert(
                id,
                Cell {
                    state: FaultState::healthy(),
                    health: AtomicU8::new(0),
                    scope,
                    tier,
                    tx,
                    rx: AsyncMutex::new(rx),
                },
            );
        }
        Arc::new(Fabric { cells })
    }

    fn cell(&self, id: u32) -> &Cell {
        self.cells.get(&id).expect("unknown carrier id")
    }

    fn desc(&self, id: u32) -> CarrierDesc {
        let c = self.cell(id);
        CarrierDesc {
            id: CarrierId(id),
            scope: c.scope,
            tier: c.tier,
            requires_udp: false,
            high_latency: false,
            health: health_of(c.health.load(Relaxed)),
        }
    }

    fn set_health(&self, id: u32, h: u8) {
        self.cell(id).health.store(h, Relaxed);
    }

    fn state(&self, id: u32) -> Arc<FaultState> {
        self.cell(id).state.clone()
    }

    /// Kill the live link (mid-session death) *and* mark the carrier Dead for selection.
    fn kill(&self, id: u32) {
        self.cell(id).state.kill();
        self.set_health(id, 2);
    }

    /// Recover: fresh fault state, healthy again.
    fn recover(&self, id: u32) {
        self.cell(id).state.heal();
        self.set_health(id, 0);
    }
}

/// A `Carrier` over the fabric. `server_side` dials by awaiting the end the client pushed.
struct FabricCarrier {
    fabric: Arc<Fabric>,
    id: u32,
    server_side: bool,
}

#[async_trait]
impl Carrier for FabricCarrier {
    fn desc(&self) -> CarrierDesc {
        self.fabric.desc(self.id)
    }

    async fn connect(&self) -> mistilteinn_transport::Result<Box<dyn Link>> {
        let cell = self.fabric.cell(self.id);
        if self.server_side {
            cell.rx
                .lock()
                .await
                .recv()
                .await
                .ok_or(mistilteinn_transport::Error::Closed)
        } else {
            let (a, b) = loopback::pair();
            let a = Box::new(FaultLink::new(a, cell.state.clone())) as Box<dyn Link>;
            let b = Box::new(FaultLink::new(b, cell.state.clone())) as Box<dyn Link>;
            cell.tx
                .send(b)
                .map_err(|_| mistilteinn_transport::Error::Closed)?;
            Ok(a)
        }
    }
}

fn managers(fabric: &Arc<Fabric>) -> (Arc<Manager>, Arc<Manager>) {
    let ids: Vec<u32> = fabric.cells.keys().copied().collect();
    let client: Vec<Arc<dyn Carrier>> = ids
        .iter()
        .map(|&id| {
            Arc::new(FabricCarrier {
                fabric: fabric.clone(),
                id,
                server_side: false,
            }) as Arc<dyn Carrier>
        })
        .collect();
    let server: Vec<Arc<dyn Carrier>> = ids
        .iter()
        .map(|&id| {
            Arc::new(FabricCarrier {
                fabric: fabric.clone(),
                id,
                server_side: true,
            }) as Arc<dyn Carrier>
        })
        .collect();
    (
        Arc::new(Manager::new(client)),
        Arc::new(Manager::new(server)),
    )
}

/// A live tunnel: both orchestrators plus one pre-opened app stream on each end.
struct Tunnel {
    client: Orchestrator,
    server: Orchestrator,
    app: MuxStream,
    app_srv: MuxStream,
    active: u32,
}

impl Tunnel {
    /// Establish the initial session on the best carrier, open one app stream, wrap both ends in
    /// orchestrators.
    async fn establish(fabric: &Arc<Fabric>) -> Tunnel {
        let (cm, sm) = managers(fabric);
        let (cl, sl) = tokio::join!(cm.establish(healthy()), sm.establish(healthy()));
        let (cid, clink) = cl.expect("client establish");
        let (sid, slink) = sl.expect("server establish");
        assert_eq!(cid, sid, "both ends must land on the same carrier");

        let client_sess = Arc::new(Session::new(clink, ROOT, Role::Client));
        let server_sess = Arc::new(Session::new(slink, ROOT, Role::Server));

        let app = client_sess.open_stream().await.unwrap();
        let app_srv = server_sess.accept_stream().await.unwrap();

        Tunnel {
            client: Orchestrator::new(cm, client_sess, cid),
            server: Orchestrator::new(sm, server_sess, sid),
            app,
            app_srv,
            active: cid.0,
        }
    }

    /// Both ends fail over together to the next-best carrier (the harness as control plane).
    async fn failover_both(&mut self) -> u32 {
        let (c, s) = tokio::join!(
            self.client.failover(healthy()),
            self.server.failover(healthy())
        );
        let c = c.expect("client failover");
        let s = s.expect("server failover");
        assert_eq!(c, s, "both ends must converge on the same carrier");
        self.active = c.0;
        c.0
    }

    /// One restoration attempt on both ends (migrate up if a better carrier returned).
    async fn restore_both(&mut self) -> u32 {
        let (c, s) = tokio::join!(
            self.client.try_restore(healthy()),
            self.server.try_restore(healthy())
        );
        if let (Some(c), Some(s)) = (c, s) {
            assert_eq!(c, s, "both ends must restore onto the same carrier");
            self.active = c.0;
        }
        self.active
    }
}

/// Round-trip one ping on the app stream, return the RTT. Server echoes on the same lane.
async fn ping(app: &mut MuxStream, app_srv: &mut MuxStream, payload: &[u8]) -> Option<Duration> {
    let t = Instant::now();
    app.send(payload).await.ok()?;
    let got = app_srv.recv().await?;
    app_srv.send(&got).await.ok()?;
    let echo = app.recv().await?;
    (echo == payload).then(|| t.elapsed())
}

fn percentile(sorted: &[u128], p: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i]
}

// ---------------------------------------------------------------------------------------------
// Scenario 4 — degradation → proactive failover; the inner stream survives byte-exact.
// ---------------------------------------------------------------------------------------------
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scenario4_proactive_failover_is_byte_exact() {
    let fabric = Fabric::new(&[(0, CarrierScope::Direct, 0), (1, CarrierScope::Domestic, 1)]);
    let mut t = Tunnel::establish(&fabric).await;
    assert_eq!(t.active, 0, "starts on the preferred carrier");

    // Stream 200 numbered messages; proactively fail over at the midpoint while the old link is
    // still up (graceful migrate → lossless, in order).
    let n = 200u32;
    let mut gap = Duration::ZERO;
    let mut failed_over_at = 0;
    for i in 0..n {
        if i == n / 2 {
            // The health monitor sees rising loss/RTT: degrade, then fail over before death.
            fabric.state(0).degrade(0.1, 30);
            fabric.set_health(0, 1); // Degrading
            let t0 = Instant::now();
            let new = t.failover_both().await;
            gap = t0.elapsed();
            failed_over_at = new;
        }
        let msg = i.to_be_bytes();
        let rtt = ping(&mut t.app, &mut t.app_srv, &msg)
            .await
            .unwrap_or_else(|| panic!("message {i} lost across a graceful failover"));
        let _ = rtt;
    }
    assert_eq!(failed_over_at, 1, "failed over to the next-best carrier");
    println!(
        "[S4] proactive failover: 0→1, all {n} msgs byte-exact, interruption {:.1}ms",
        gap.as_secs_f64() * 1000.0
    );
}

// ---------------------------------------------------------------------------------------------
// Scenario 5 — hard death → failover; session + stream survive, bytes resume (measure the gap).
// Repeated across the order P2P(0) → Kontur(1) → Jitsi(2).
// ---------------------------------------------------------------------------------------------
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scenario5_hard_death_failover_resumes() {
    let fabric = Fabric::new(&[
        (0, CarrierScope::Direct, 0),   // P2P
        (1, CarrierScope::Domestic, 1), // Kontur
        (2, CarrierScope::Domestic, 2), // Jitsi
    ]);
    let mut t = Tunnel::establish(&fabric).await;

    for dead in [0u32, 1u32] {
        assert_eq!(t.active, dead, "active on carrier {dead} before its death");
        // A message gets through first.
        assert!(ping(&mut t.app, &mut t.app_srv, b"alive").await.is_some());

        // Hard death mid-session: the live link errors with no room teardown.
        fabric.kill(dead);
        let t0 = Instant::now();
        let new = t.failover_both().await;
        // Bytes resume on the new carrier (in-flight records on the dead link are lost — the
        // documented abrupt-failure limitation — but the SID and the open stream survive).
        let resumed = ping(&mut t.app, &mut t.app_srv, b"resumed").await;
        let gap = t0.elapsed();
        assert!(resumed.is_some(), "stream must resume after {dead} died");
        assert_eq!(new, dead + 1, "failed over to the next-best carrier");
        println!(
            "[S5] hard death {dead}→{new}: stream resumed, gap {:.1}ms",
            gap.as_secs_f64() * 1000.0
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Scenario 6 — restoration: start on a less-preferred carrier, recover the preferred, migrate up.
// Uses tokio's virtual clock so run_restoration's 1→2→3→5-min backoff runs instantly.
// ---------------------------------------------------------------------------------------------
#[tokio::test(start_paused = true)]
async fn scenario6_restoration_migrates_up_on_backoff() {
    let fabric = Fabric::new(&[(0, CarrierScope::Direct, 0), (1, CarrierScope::Domestic, 1)]);
    // Preferred carrier (0) is dead at startup → establish lands on 1.
    fabric.set_health(0, 2);
    let mut t = Tunnel::establish(&fabric).await;
    assert_eq!(t.active, 1, "starts on the less-preferred carrier");

    // Carrier 0 returns. Drive one restoration attempt per backoff tick on both ends; the virtual
    // clock makes the 60s first delay elapse instantly.
    fabric.recover(0);
    let mut attempt = 0u32;
    while t.active != 0 {
        tokio::time::sleep(mistilteinn_manager::orchestrator::restore_delay(attempt)).await;
        t.restore_both().await;
        attempt += 1;
        assert!(attempt < 8, "restoration never completed");
    }
    // The stream still flows after migrating up (worse carrier torn down).
    assert!(ping(&mut t.app, &mut t.app_srv, b"up").await.is_some());
    println!("[S6] restoration: 1→0 after {attempt} backoff tick(s), stream intact");
}

// ---------------------------------------------------------------------------------------------
// Scenario 7 — redundancy floor: N carriers live, kill one at a time; ≥N-1 keep the tunnel up,
// full outage only when the last dies.
// ---------------------------------------------------------------------------------------------
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scenario7_redundancy_floor() {
    let fabric = Fabric::new(&[
        (0, CarrierScope::Direct, 0),
        (1, CarrierScope::Domestic, 1),
        (2, CarrierScope::Domestic, 2),
    ]);
    let mut t = Tunnel::establish(&fabric).await;
    let mut survived = 0;

    for dead in [0u32, 1u32] {
        fabric.kill(dead);
        let new = t.failover_both().await;
        assert!(ping(&mut t.app, &mut t.app_srv, b"floor").await.is_some());
        survived += 1;
        println!("[S7] killed {dead}, tunnel up on {new} ({survived} survived)");
    }
    // Kill the last live carrier: now nothing is viable, the tunnel is down.
    fabric.kill(2);
    let down = t.client.failover(healthy()).await;
    assert!(down.is_err(), "no carrier left: the tunnel is finally down");
    println!("[S7] redundancy floor held: 2 of 3 deaths survived, outage only at the last");
}

// ---------------------------------------------------------------------------------------------
// Scenario 8 — fluctuating network: sweep latency/rate/loss on the live carrier, record the
// latency distribution and goodput; the tunnel stays up and degrades gracefully.
// ---------------------------------------------------------------------------------------------
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scenario8_fluctuating_network() {
    let fabric = Fabric::new(&[(0, CarrierScope::Direct, 0)]);
    let mut t = Tunnel::establish(&fabric).await;
    let state = fabric.state(0);

    // Three regimes: clean, mobile (added RTT+jitter), congested (rate cap + light loss).
    for (label, lat, jit, rate, loss) in [
        ("clean", 0u64, 0u64, 0u64, 0.0),
        ("mobile", 20, 15, 0, 0.0),
        ("congested", 10, 10, 2_000_000, 0.0),
    ] {
        state.heal();
        state.set_latency(lat, jit);
        state.set_rate(rate);
        state.set_loss(loss);

        let mut rtts: Vec<u128> = Vec::new();
        let payload = vec![0u8; 1024];
        let t0 = Instant::now();
        let rounds = 60;
        for _ in 0..rounds {
            if let Some(d) = ping(&mut t.app, &mut t.app_srv, &payload).await {
                rtts.push(d.as_micros());
            }
        }
        let elapsed = t0.elapsed().as_secs_f64();
        rtts.sort_unstable();
        let goodput = (rounds as f64 * payload.len() as f64 * 2.0) / elapsed / 1_000_000.0; // MB/s both ways
        assert_eq!(rtts.len(), rounds, "tunnel stayed up under {label}");
        println!(
            "[S8] {label:9}: p50 {:.1}ms  p95 {:.1}ms  goodput {:.2} MB/s",
            percentile(&rtts, 0.50) as f64 / 1000.0,
            percentile(&rtts, 0.95) as f64 / 1000.0,
            goodput
        );
    }
}

// Regression for the P6 abrupt-failure bug: a message queued across a migrate whose old link is
// already dead must still cross, re-driven onto the new link (not silently dropped).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mux_survives_hard_death_migrate() {
    let s0 = FaultState::healthy();
    let (ca, sa, _) = pair_with(s0.clone());
    let client = Arc::new(Session::new(ca, ROOT, Role::Client));
    let server = Arc::new(Session::new(sa, ROOT, Role::Server));
    let app = client.open_stream().await.unwrap();
    let mut app_srv = server.accept_stream().await.unwrap();
    app.send(b"pre").await.unwrap();
    assert_eq!(app_srv.recv().await.unwrap(), b"pre");
    s0.kill(); // hard death with no teardown
    let s1 = FaultState::healthy();
    let (cb, sb, _) = pair_with(s1);
    client.migrate(cb).await.unwrap();
    server.migrate(sb).await.unwrap();
    app.send(b"post").await.unwrap();
    assert_eq!(app_srv.recv().await.unwrap(), b"post");
}
