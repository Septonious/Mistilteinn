//! Live redundancy proof over the **real** carriers (spec scenarios 4–5, on the wire).
//!
//! Two endpoints establish a session over a real Kontur room, a hard carrier death is injected at the
//! transport layer (the fault wrapper — no room teardown, no reprovisioning), and the live session
//! fails over onto a real Jitsi room via `Session::migrate` (the mechanism `Orchestrator::failover`
//! drives). The SID and the open stream survive and bytes are byte-exact across the swap.
//!
//! Reuses an existing Kontur room (`KONTUR_ROOM_URL`) — never provisions one. The Jitsi room is an
//! ephemeral random name on a deployment you operate (`JITSI_DOMAIN2`).
//!
//! Run: `set -a; . ./env; set +a; \
//!   KONTUR_ROOM_URL=https://<space>.ktalk.ru/<short> \
//!   cargo test -p mistilteinn-carrier-sfu --test redundancy_live -- --ignored --nocapture`

use std::sync::Arc;
use std::time::{Duration, Instant};

use mistilteinn_carrier_sfu::jitsi::{self, JitsiConfig};
use mistilteinn_carrier_sfu::kontur::{self, KonturConfig};
use mistilteinn_mux::{MuxStream, Role, Session};
use mistilteinn_transport::fault::{FaultLink, FaultState};
use mistilteinn_transport::Link;

const ROOT: [u8; 32] = [7u8; 32];
const WAIT: Duration = Duration::from_secs(40);
const CHUNK: usize = 4096; // under JVB's ~16 KiB EndpointMessage, like the relay's framing

fn wrap(link: Box<dyn Link>, state: Arc<FaultState>) -> Box<dyn Link> {
    Box::new(FaultLink::new(link, state)) as Box<dyn Link>
}

/// Both anonymous endpoints join one real Kontur room (reused), each link fault-wrapped.
async fn kontur_links(states: &[Arc<FaultState>; 2]) -> (Box<dyn Link>, Box<dyn Link>) {
    let url = std::env::var("KONTUR_ROOM_URL").expect("KONTUR_ROOM_URL is not set");
    let cfg = KonturConfig::from_url(&url, WAIT).expect("valid room URL"); // VP8 default
    let (c, s) = tokio::join!(kontur::connect(&cfg), kontur::connect(&cfg));
    (
        wrap(c.expect("client joins Kontur"), states[0].clone()),
        wrap(s.expect("server joins Kontur"), states[1].clone()),
    )
}

/// Both endpoints join one real Jitsi room (ephemeral), each link fault-wrapped. Uses the
/// package-installed deployment (`JITSI_DOMAIN2`, `standard` layout) as the failover target.
async fn jitsi_links(states: &[Arc<FaultState>; 2]) -> (Box<dyn Link>, Box<dyn Link>) {
    let host = std::env::var("JITSI_DOMAIN2").expect("JITSI_DOMAIN2 is not set");
    let host = host.trim_start_matches("https://").trim_end_matches('/');
    let room = format!("mt1{:016x}", rand::random::<u64>());
    let cfg = JitsiConfig::standard(host, &room, WAIT);
    let (c, s) = tokio::join!(jitsi::connect(&cfg), jitsi::connect(&cfg));
    (
        wrap(c.expect("client joins Jitsi"), states[0].clone()),
        wrap(s.expect("server joins Jitsi"), states[1].clone()),
    )
}

/// Send `n` numbered 4 KiB chunks from `app` and verify each arrives intact and in order on `srv`.
async fn transfer(app: &MuxStream, srv: &mut MuxStream, n: u8, tag: u8) {
    for i in 0..n {
        let payload = vec![i ^ tag; CHUNK];
        app.send(&payload).await.expect("send");
        let got = srv.recv().await.expect("recv across the live carrier");
        assert_eq!(got, payload, "chunk {i} corrupted or reordered");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs live Kontur (KONTUR_ROOM_URL) and Jitsi (JITSI_DOMAIN2)"]
async fn hard_death_kontur_to_jitsi_byte_exact() {
    let _ = env_logger::try_init();

    // Per-end fault states; sharing a kill across both ends models the one carrier dying.
    let kontur = [FaultState::healthy(), FaultState::healthy()];

    let t0 = Instant::now();
    let (ck, sk) = kontur_links(&kontur).await;
    let client = Arc::new(Session::new(ck, ROOT, Role::Client));
    let server = Arc::new(Session::new(sk, ROOT, Role::Server));
    let app = client.open_stream().await.expect("open");
    let mut app_srv = server.accept_stream().await.expect("accept");
    println!("[LIVE] joined real Kontur in {:?}", t0.elapsed());

    // Baseline traffic over the real Kontur carrier.
    transfer(&app, &mut app_srv, 8, 0xA0).await;
    println!("[LIVE] 32 KiB byte-exact over real Kontur (VP8)");

    // Hard death of the Kontur carrier (transport-layer only — no room teardown).
    kontur[0].kill();
    kontur[1].kill();
    let killed = Instant::now();

    // Fail the live session over to the real Jitsi carrier (Session::migrate = what the orchestrator
    // calls). Both ends migrate onto the two ends of the new room's links.
    let jitsi = [FaultState::healthy(), FaultState::healthy()];
    let (cj, sj) = jitsi_links(&jitsi).await;
    client.migrate(cj).await.expect("client migrates to Jitsi");
    server.migrate(sj).await.expect("server migrates to Jitsi");
    println!(
        "[LIVE] Kontur died → failed over to real Jitsi in {:?}",
        killed.elapsed()
    );

    // The same stream resumes, byte-exact, over the real Jitsi carrier.
    transfer(&app, &mut app_srv, 8, 0x5C).await;
    println!("[LIVE] 32 KiB byte-exact over real Jitsi after failover — session + stream survived");
}
