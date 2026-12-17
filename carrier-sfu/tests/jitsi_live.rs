//! Live check against real Jitsi deployments; needs network access and hosts you operate:
//! `set -a; . ./env; set +a; cargo test -p mistilteinn-carrier-sfu --test jitsi_live -- --ignored --nocapture`
//!
//! `JITSI_DOMAIN1` is a docker-jitsi-meet deployment, `JITSI_DOMAIN2` a package-installed one.

use std::sync::Arc;
use std::time::{Duration, Instant};

use mistilteinn_carrier_sfu::jitsi::{JitsiCarrier, JitsiConfig};
use mistilteinn_core::handshake::generate_keypair;
use mistilteinn_manager::Manager;
use mistilteinn_mux::Session;
use mistilteinn_relay::{forward, serve};
use mistilteinn_router::{CarrierDesc, CarrierHealth, CarrierId, CarrierScope, Conditions};
use mistilteinn_transport::probe::NetworkState;
use mistilteinn_transport::Link;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const BULK: usize = 8 * 1024 * 1024;
const WAIT: Duration = Duration::from_secs(40);

async fn establish(config: JitsiConfig) -> Box<dyn Link> {
    let desc = CarrierDesc {
        id: CarrierId(1),
        scope: CarrierScope::Foreign,
        tier: 0,
        requires_udp: true,
        high_latency: false,
        health: CarrierHealth::Unknown,
    };
    let conds = Conditions {
        state: NetworkState::Healthy,
        udp_ok: true,
    };
    let carrier = JitsiCarrier { desc, config };
    let manager = Manager::new(vec![Arc::new(carrier)]);
    manager.establish(conds).await.expect("carrier connects").1
}

fn room() -> String {
    format!("mt1{:016x}", rand::random::<u64>())
}

async fn tcp_round_trips(config: JitsiConfig) {
    let start = Instant::now();
    let (client, server) = tokio::join!(establish(config.clone()), establish(config));
    println!("both joined in {:?}", start.elapsed());

    let (ck, sk) = (generate_keypair(), generate_keypair());
    let (client, server) = tokio::join!(
        Session::connect(client, &ck.private, &sk.public, b""),
        Session::accept(server, &sk.private, b""),
    );
    tokio::spawn(serve(server.unwrap().0));

    // Destination: "ping" is answered "pong"; then it counts BULK bytes up and sends BULK down.
    let dest = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = dest.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (mut c, _) = dest.accept().await.unwrap();
        let mut b = [0u8; 4];
        for _ in 0..20 {
            c.read_exact(&mut b).await.unwrap();
            c.write_all(b"pong").await.unwrap();
        }
        let mut up = vec![0u8; BULK];
        c.read_exact(&mut up).await.unwrap();
        assert!(up.iter().enumerate().all(|(i, b)| *b == i as u8));
        c.write_all(b"done").await.unwrap();
        c.write_all(&up).await.unwrap();
        let _ = c.read(&mut b).await; // hold open until the client is finished
    });
    let local = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = local.local_addr().unwrap();
    tokio::spawn(forward(Arc::new(client.unwrap().0), local, target));

    let mut conn = TcpStream::connect(addr).await.unwrap();
    let mut b = [0u8; 4];
    let mut rtts = Vec::new();
    for _ in 0..20 {
        let t = Instant::now();
        conn.write_all(b"ping").await.unwrap();
        conn.read_exact(&mut b).await.unwrap();
        assert_eq!(&b, b"pong");
        rtts.push(t.elapsed());
    }
    rtts.sort();
    println!("tcp round trip: median {:?}, max {:?}", rtts[10], rtts[19]);

    let mbps = |t: Instant| BULK as f64 * 8.0 / 1e6 / t.elapsed().as_secs_f64();
    let data: Vec<u8> = (0..BULK).map(|i| i as u8).collect();
    let t = Instant::now();
    conn.write_all(&data).await.unwrap();
    conn.read_exact(&mut b).await.expect("bulk upload survives");
    println!("bulk up: {:.1} Mbit/s", mbps(t));
    let t = Instant::now();
    let mut down = vec![0u8; BULK];
    conn.read_exact(&mut down)
        .await
        .expect("bulk download survives");
    println!("bulk down: {:.1} Mbit/s", mbps(t));
    assert!(down == data);
}

async fn run(var: &str, layout: fn(&str, &str, Duration) -> JitsiConfig) {
    let _ = env_logger::try_init(); // RUST_LOG=info shows how far the connection gets
    let host = std::env::var(var).unwrap_or_else(|_| panic!("{var} is not set"));
    let host = host
        .trim_start_matches("https://")
        .trim_end_matches('/')
        .to_string();
    timeout(
        Duration::from_secs(150),
        tcp_round_trips(layout(&host, &room(), WAIT)),
    )
    .await
    .expect("finishes in time");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs live Jitsi (JITSI_DOMAIN1)"]
async fn docker_deployment() {
    run("JITSI_DOMAIN1", JitsiConfig::docker).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs live Jitsi (JITSI_DOMAIN2)"]
async fn standard_deployment() {
    run("JITSI_DOMAIN2", JitsiConfig::standard).await;
}
