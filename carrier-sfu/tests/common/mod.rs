//! Shared live-test harness: given two already-joined links to the same room, run an MT/1 session
//! over them and measure TCP round-trip latency and one-room bulk throughput each way. Used by both
//! `jitsi_live` and `kontur_live` (the carriers differ only in how the pair is established).

use std::sync::Arc;
use std::time::Instant;

use mistilteinn_core::handshake::generate_keypair;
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

/// Drives one room: 20 ping/pong round trips, then an 8 MiB upload and 8 MiB download through the
/// relay. Prints median/max round trip and Mbit/s each way; panics if any transfer is corrupted or
/// dropped (the link closes on a numbering gap).
pub async fn measure(client: Box<dyn Link>, server: Box<dyn Link>) {
    let bulk = bulk();
    let (ck, sk) = (generate_keypair(), generate_keypair());
    let (client, server) = tokio::join!(
        Session::connect(client, &ck.private, &sk.public, b""),
        Session::accept(server, &sk.private, b""),
    );
    tokio::spawn(serve(server.unwrap().0));

    // Destination: "ping" is answered "pong"; then it counts BULK bytes up and sends BULK down.
    let dest = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = dest.local_addr().unwrap().to_string();
    let up_len = bulk;
    tokio::spawn(async move {
        let (mut c, _) = dest.accept().await.unwrap();
        let mut b = [0u8; 4];
        for _ in 0..20 {
            c.read_exact(&mut b).await.unwrap();
            c.write_all(b"pong").await.unwrap();
        }
        let mut up = vec![0u8; up_len];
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

    let mbps = |t: Instant| bulk as f64 * 8.0 / 1e6 / t.elapsed().as_secs_f64();
    let data: Vec<u8> = (0..bulk).map(|i| i as u8).collect();
    let t = Instant::now();
    conn.write_all(&data).await.unwrap();
    conn.read_exact(&mut b).await.expect("bulk upload survives");
    println!("bulk up: {:.1} Mbit/s", mbps(t));
    let t = Instant::now();
    let mut down = vec![0u8; bulk];
    conn.read_exact(&mut down)
        .await
        .expect("bulk download survives");
    println!("bulk down: {:.1} Mbit/s", mbps(t));
    assert!(down == data);
}
