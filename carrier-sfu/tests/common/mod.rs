//! Shared live-test harness: given two already-joined links to the same room, run an MT/1 session
//! over them and measure throughput each way plus idle and loaded RTT (p50/p95). Used by both
//! `jitsi_live` and `kontur_live` (the carriers differ only in how the pair is established).

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mistilteinn_core::handshake::{generate_keypair, generate_psk};
use mistilteinn_core::session::Uid;
use std::collections::HashMap;
use mistilteinn_mux::Session;
use mistilteinn_relay::{forward, serve};
use mistilteinn_transport::Link;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Bytes transferred each way. `BULK_MIB` overrides the 8 MiB default so a run can be made long
/// enough to reach steady-state throughput.
fn bulk() -> usize {
    std::env::var("BULK_MIB")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(8)
        * 1024
        * 1024
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn pct(sorted: &mut [Duration], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted.sort_unstable();
    let i = (((sorted.len() - 1) as f64) * p).round() as usize;
    ms(sorted[i])
}

/// Drives one room: 40 idle ping/pong round trips, then an upload + download of `BULK_MIB` MiB each
/// way through the relay while a second connection keeps pinging (loaded RTT). Prints a single
/// `RESULT` line (throughput each way; idle and loaded p50/p95 in ms); panics if any transfer is
/// corrupted or dropped (the link closes on a numbering gap).
pub async fn measure(client: Box<dyn Link>, server: Box<dyn Link>) {
    let bulk = bulk();
    let sk = generate_keypair();
    let uid = Uid(1);
    let psk = generate_psk();
    let users = HashMap::from([(uid, psk)]);
    let (client, server) = tokio::join!(
        Session::connect(client, uid, &psk, &sk.public, b""),
        Session::accept(server, &sk.private, &users, b""),
    );
    tokio::spawn(serve(server.unwrap().0));

    // Destination: accept-loop. The first 4 bytes of each connection pick its role — "PING" echoes
    // 4-byte pings forever; "BULK" reads one upload (asserting the byte pattern), then streams the
    // same bytes back down.
    let dest = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = dest.local_addr().unwrap().to_string();
    let up_len = bulk;
    tokio::spawn(async move {
        while let Ok((mut c, _)) = dest.accept().await {
            tokio::spawn(async move {
                let mut role = [0u8; 4];
                if c.read_exact(&mut role).await.is_err() {
                    return;
                }
                if &role == b"PING" {
                    let mut b = [0u8; 4];
                    while c.read_exact(&mut b).await.is_ok() {
                        if c.write_all(b"pong").await.is_err() {
                            break;
                        }
                    }
                } else {
                    let mut up = vec![0u8; up_len];
                    if c.read_exact(&mut up).await.is_err() {
                        return;
                    }
                    assert!(up.iter().enumerate().all(|(i, b)| *b == i as u8));
                    let _ = c.write_all(b"done").await;
                    let _ = c.write_all(&up).await;
                    let mut b = [0u8; 4];
                    let _ = c.read(&mut b).await; // hold open until the client is finished
                }
            });
        }
    });
    let local = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = local.local_addr().unwrap();
    tokio::spawn(forward(Arc::new(client.unwrap().0), local, target));

    // Idle RTT: 40 round trips on a dedicated ping connection, nothing else in flight.
    let mut ping = TcpStream::connect(addr).await.unwrap();
    ping.write_all(b"PING").await.unwrap();
    let mut b = [0u8; 4];
    let mut idle = Vec::new();
    for _ in 0..40 {
        let t = Instant::now();
        ping.write_all(b"ping").await.unwrap();
        ping.read_exact(&mut b).await.unwrap();
        assert_eq!(&b, b"pong");
        idle.push(t.elapsed());
    }

    // Loaded phase: keep pinging on that connection while the bulk transfer runs on a second one.
    let stop = Arc::new(AtomicBool::new(false));
    let stop2 = stop.clone();
    let loaded_task = tokio::spawn(async move {
        let mut loaded = Vec::new();
        let mut b = [0u8; 4];
        while !stop2.load(Relaxed) {
            let t = Instant::now();
            if ping.write_all(b"ping").await.is_err() || ping.read_exact(&mut b).await.is_err() {
                break;
            }
            loaded.push(t.elapsed());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        loaded
    });

    let data: Vec<u8> = (0..bulk).map(|i| i as u8).collect();
    let mut conn = TcpStream::connect(addr).await.unwrap();
    conn.write_all(b"BULK").await.unwrap();
    let mbps = |t: Instant| bulk as f64 * 8.0 / 1e6 / t.elapsed().as_secs_f64();

    let t = Instant::now();
    conn.write_all(&data).await.unwrap();
    conn.read_exact(&mut b).await.expect("bulk upload survives"); // "done"
    let up = mbps(t);
    let t = Instant::now();
    let mut down = vec![0u8; bulk];
    conn.read_exact(&mut down)
        .await
        .expect("bulk download survives");
    let down_mbps = mbps(t);

    stop.store(true, Relaxed);
    let mut loaded = loaded_task.await.unwrap();
    assert!(down == data, "download not byte-exact");

    println!(
        "RESULT up={up:.1} down={down_mbps:.1} idle_p50={:.1} idle_p95={:.1} \
         loaded_p50={:.1} loaded_p95={:.1} loaded_n={}",
        pct(&mut idle, 0.50),
        pct(&mut idle, 0.95),
        pct(&mut loaded, 0.50),
        pct(&mut loaded, 0.95),
        loaded.len(),
    );
}
