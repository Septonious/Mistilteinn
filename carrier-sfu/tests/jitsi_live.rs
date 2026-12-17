//! Live check against real Jitsi deployments; needs network access and hosts you operate:
//! `set -a; . ./env; set +a; cargo test -p mistilteinn-carrier-sfu --test jitsi_live -- --ignored --nocapture`
//!
//! `JITSI_DOMAIN1` is a docker-jitsi-meet deployment, `JITSI_DOMAIN2` a package-installed one.

use std::sync::Arc;
use std::time::{Duration, Instant};

use mistilteinn_carrier_sfu::jitsi::{connect, DataMode, JitsiCarrier, JitsiConfig};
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

/// Builds a config for one deployment layout from host, room and wait.
type Layout = fn(&str, &str, Duration) -> JitsiConfig;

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

/// `JITSI_MODE=vp8` selects the VP8 data mode; the DataChannel mode is the default.
fn mode() -> DataMode {
    match std::env::var("JITSI_MODE").as_deref() {
        Ok("vp8") => DataMode::Vp8,
        _ => DataMode::DataChannel,
    }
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

async fn run(var: &str, layout: Layout) {
    let _ = env_logger::try_init(); // RUST_LOG=info shows how far the connection gets
    let host = std::env::var(var).unwrap_or_else(|_| panic!("{var} is not set"));
    let host = host
        .trim_start_matches("https://")
        .trim_end_matches('/')
        .to_string();
    let mut config = layout(&host, &room(), WAIT);
    config.mode = mode();
    timeout(Duration::from_secs(150), tcp_round_trips(config))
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

/// Joins `JITSI_ROOMS_PER_SERVER` rooms (default 2) on each server from both ends, runs one MT/1
/// session per room, and drives `JITSI_FLOWS` parallel uploads (default 2 per room) of
/// `JITSI_FLOW_MIB` MiB each (default 4), assigned to rooms round-robin. Prints join time, then
/// throughput per room and in aggregate. Run with `--release`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs live Jitsi (JITSI_DOMAIN1, JITSI_DOMAIN2)"]
async fn multi_room() {
    let _ = env_logger::try_init();
    let num = |var: &str, default: usize| {
        std::env::var(var)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let per_server = num("JITSI_ROOMS_PER_SERVER", 2);
    let flow_bytes = num("JITSI_FLOW_MIB", 4) * 1024 * 1024;
    let layouts: [(&str, Layout); 2] = [
        ("JITSI_DOMAIN1", JitsiConfig::docker),
        ("JITSI_DOMAIN2", JitsiConfig::standard),
    ];
    let mut rooms = Vec::new();
    for (server, (var, layout)) in layouts.iter().enumerate() {
        let host = std::env::var(var).unwrap_or_else(|_| panic!("{var} is not set"));
        let host = host.trim_start_matches("https://").trim_end_matches('/');
        for i in 0..per_server {
            let mut config = layout(host, &room(), WAIT);
            config.mode = mode();
            rooms.push((format!("server{}/room{i}", server + 1), config));
        }
    }
    let flows = num("JITSI_FLOWS", 2 * rooms.len());

    // Every room joined from both ends at once.
    let start = Instant::now();
    let mut joins = tokio::task::JoinSet::new();
    for (i, (_, config)) in rooms.iter().enumerate() {
        let config = config.clone();
        joins.spawn(async move {
            let (c, s) = tokio::join!(connect(&config), connect(&config));
            (i, c, s, start.elapsed())
        });
    }
    let mut links = Vec::new();
    while let Some(joined) = joins.join_next().await {
        let (i, c, s, took) = joined.unwrap();
        let name = &rooms[i].0;
        match (c, s) {
            (Ok(c), Ok(s)) => {
                println!("{name}: joined in {took:?}");
                links.push((i, c, s));
            }
            (c, s) => println!("{name}: FAILED to join: {:?} / {:?}", c.err(), s.err()),
        }
    }
    println!(
        "{} of {} rooms joined in {:?}",
        links.len(),
        rooms.len(),
        start.elapsed()
    );
    assert!(!links.is_empty(), "no room joined");
    links.sort_by_key(|l| l.0);

    // The destination: reads one flow, notes when it finished, answers one byte.
    let sink = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = sink.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((mut c, _)) = sink.accept().await {
            tokio::spawn(async move {
                let mut buf = vec![0u8; flow_bytes];
                if c.read_exact(&mut buf).await.is_ok() {
                    let _ = c.write_all(b"k").await;
                }
            });
        }
    });

    // One session and one local entry point per room.
    let mut entries = Vec::new();
    for (i, c, s) in links {
        let (ck, sk) = (generate_keypair(), generate_keypair());
        let (client, server) = tokio::join!(
            Session::connect(Box::new(c), &ck.private, &sk.public, b""),
            Session::accept(Box::new(s), &sk.private, b""),
        );
        tokio::spawn(serve(server.expect("server handshake").0));
        let local = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = local.local_addr().unwrap();
        tokio::spawn(forward(
            Arc::new(client.expect("client handshake").0),
            local,
            target.clone(),
        ));
        entries.push((i, addr));
    }

    // Flow f goes through room f mod N and stays there.
    let data = Arc::new(vec![0x5Au8; flow_bytes]);
    let start = Instant::now();
    let mut uploads = tokio::task::JoinSet::new();
    for f in 0..flows {
        let (room_index, addr) = entries[f % entries.len()];
        let data = data.clone();
        uploads.spawn(async move {
            let run = async {
                let mut conn = TcpStream::connect(addr).await?;
                conn.write_all(&data).await?;
                let mut k = [0u8; 1];
                conn.read_exact(&mut k).await?;
                std::io::Result::Ok(())
            };
            (
                room_index,
                timeout(Duration::from_secs(240), run).await,
                start.elapsed(),
            )
        });
    }
    let mut per_room = vec![(0usize, Duration::ZERO, 0usize); rooms.len()];
    let mbps = |bytes: usize, t: Duration| bytes as f64 * 8.0 / 1e6 / t.as_secs_f64();
    while let Some(done) = uploads.join_next().await {
        let (i, result, took) = done.unwrap();
        match result {
            Ok(Ok(())) => {
                let r = &mut per_room[i];
                r.0 += flow_bytes;
                r.1 = r.1.max(took);
            }
            Ok(Err(e)) => {
                per_room[i].2 += 1;
                println!("{}: flow FAILED after {took:?}: {e}", rooms[i].0);
            }
            Err(_) => {
                per_room[i].2 += 1;
                println!("{}: flow STALLED (no finish in 240 s)", rooms[i].0);
            }
        }
    }
    let total: usize = per_room.iter().map(|r| r.0).sum();
    for (i, (bytes, took, failed)) in per_room.iter().enumerate() {
        if *bytes > 0 || *failed > 0 {
            println!(
                "{}: {:.1} MiB in {took:.1?} = {:.1} Mbit/s, {failed} failed",
                rooms[i].0,
                *bytes as f64 / 1048576.0,
                mbps(*bytes, *took)
            );
        }
    }
    println!(
        "aggregate: {} flows, {:.1} MiB in {:.1?} = {:.1} Mbit/s",
        flows,
        total as f64 / 1048576.0,
        start.elapsed(),
        mbps(total, start.elapsed())
    );
    assert!(per_room.iter().all(|r| r.2 == 0), "some flows failed");
}
