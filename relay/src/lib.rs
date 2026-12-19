//! TCP-over-MT/1 relay (spec §7): the client and server endpoints that move real traffic through a
//! [`Session`] over any [`Link`](mistilteinn_transport::Link).
//!
//! This is carrier-agnostic: the same client/server run over the loopback link (tests), a direct
//! WebRTC link, or — the real use case — an SFU `DataChannelLink`, where the client and server both
//! join one Kontur/Jitsi room and the bridge relays between them. Each forwarded TCP connection is
//! one mux stream: the client opens a stream, sends the destination `host:port` as the first
//! message, then both sides pipe bytes. The server dials the destination and egresses.
//!
//! shortcut: a fixed destination per listener (a port-forward), and the destination is sent in the
//! clear inside the already-encrypted MT/1 stream. Upgrade to a SOCKS front end (per-connection
//! destination) and the client's split-routing policy when the client app is built.

use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use mistilteinn_classifier::{Class, Classifier, Flow, Proto};
use mistilteinn_mux::{MuxStream, Session};

pub mod p2p;

/// Max bytes read from TCP per mux message. Kept well under the smallest carrier `max_message`
/// (the SFU's 16 KiB) so one TCP chunk plus MT/1 overhead always fits one carrier message.
const CHUNK: usize = 8 * 1024;

/// Server side: accept mux streams and egress each to the destination the client named.
///
/// Runs until the session's link closes. Spawns a task per stream.
pub async fn serve(session: Session) {
    while let Some(stream) = session.accept_stream().await {
        tokio::spawn(handle_egress(stream));
    }
}

async fn handle_egress(mut stream: MuxStream) {
    // First message on the stream is the destination address.
    let Some(target) = stream.recv().await else {
        return;
    };
    let Ok(addr) = String::from_utf8(target) else {
        return;
    };
    let Ok(tcp) = TcpStream::connect(&addr).await else {
        let _ = stream.close().await; // unreachable destination: end the stream
        return;
    };
    let _ = pipe(stream, tcp).await;
}

/// Client side: forward every connection accepted on `listener` to `target` through the server.
///
/// `target` is a `host:port` the server will dial. Each connection's stream is opened on the
/// interactive or bulk path per the classifier (§15), so the mux writer prioritizes latency-sensitive
/// flows. Runs until `listener` errors. Spawns a task per connection.
pub async fn forward(session: Arc<Session>, listener: TcpListener, target: String) {
    // Fixed target per listener (the port-forward shortcut), so classify once. Per-connection
    // classification (with app id / SNI) comes with the SOCKS/tun ingress.
    let interactive = target_is_interactive(&target);
    while let Ok((tcp, _)) = listener.accept().await {
        let session = session.clone();
        let target = target.clone();
        tokio::spawn(async move {
            let Ok(stream) = session.open_stream_classed(interactive).await else {
                return;
            };
            if stream.send(target.as_bytes()).await.is_err() {
                return;
            }
            let _ = pipe(stream, tcp).await;
        });
    }
}

/// Classifies a `host:port` target as interactive vs bulk (TCP; no app id at this layer).
fn target_is_interactive(target: &str) -> bool {
    match target.rsplit_once(':') {
        Some((h, p)) => classify_tcp(h.trim_matches(['[', ']']), p.parse::<u16>().unwrap_or(0)),
        None => classify_tcp(target, 0),
    }
}

/// Whether a TCP flow to `host:port` is interactive (fast path) vs bulk. App id is unavailable at
/// this ingress — it is attached per-UID by the Android VpnService tun, which also carries UDP
/// (non-443 UDP → fast); both plug into the same [`Classifier`].
fn classify_tcp(host: &str, port: u16) -> bool {
    let flow = Flow {
        proto: Proto::Tcp,
        dst_port: port,
        app: None,
        host: Some(host),
    };
    Classifier::with_defaults().classify(&flow) == Class::Interactive
}

/// Client side, **SOCKS5 front end**: accept SOCKS5 CONNECT on `listener`, classify each connection
/// by its requested target, and forward it through the server on an interactive or bulk lane — the
/// per-connection classifier workflow (spec §16). The classifier runs entirely client-side.
///
/// shortcut: CONNECT (TCP) + no-auth only. UDP ASSOCIATE (so non-443 UDP takes the fast path) and
/// per-UID app-id tagging arrive with the Android VpnService tun ingress.
pub async fn socks5(session: Arc<Session>, listener: TcpListener) {
    while let Ok((tcp, _)) = listener.accept().await {
        let session = session.clone();
        tokio::spawn(async move {
            let _ = handle_socks5(session, tcp).await;
        });
    }
}

/// SOCKS5 reply with the given status and a 0.0.0.0:0 bound address (we expose none).
fn socks_reply(status: u8) -> [u8; 10] {
    [0x05, status, 0x00, 0x01, 0, 0, 0, 0, 0, 0]
}

async fn handle_socks5(session: Arc<Session>, mut tcp: TcpStream) -> std::io::Result<()> {
    // Greeting: [ver=5, nmethods, methods…] → offer no authentication.
    let mut head = [0u8; 2];
    tcp.read_exact(&mut head).await?;
    if head[0] != 0x05 {
        return Ok(());
    }
    let mut methods = vec![0u8; head[1] as usize];
    tcp.read_exact(&mut methods).await?;
    tcp.write_all(&[0x05, 0x00]).await?;

    // Request: [ver=5, cmd, rsv, atyp, addr, port]. Only CONNECT (0x01) is supported.
    let mut req = [0u8; 4];
    tcp.read_exact(&mut req).await?;
    if req[0] != 0x05 || req[1] != 0x01 {
        tcp.write_all(&socks_reply(0x07)).await?; // command not supported
        return Ok(());
    }
    let host = match req[3] {
        0x01 => {
            let mut a = [0u8; 4];
            tcp.read_exact(&mut a).await?;
            std::net::Ipv4Addr::from(a).to_string()
        }
        0x03 => {
            let mut l = [0u8; 1];
            tcp.read_exact(&mut l).await?;
            let mut d = vec![0u8; l[0] as usize];
            tcp.read_exact(&mut d).await?;
            String::from_utf8_lossy(&d).into_owned()
        }
        0x04 => {
            let mut a = [0u8; 16];
            tcp.read_exact(&mut a).await?;
            std::net::Ipv6Addr::from(a).to_string()
        }
        _ => {
            tcp.write_all(&socks_reply(0x08)).await?; // address type not supported
            return Ok(());
        }
    };
    let mut port = [0u8; 2];
    tcp.read_exact(&mut port).await?;
    let target = format!("{host}:{}", u16::from_be_bytes(port));

    let interactive = classify_tcp(&host, u16::from_be_bytes(port));
    let stream = match session.open_stream_classed(interactive).await {
        Ok(s) => s,
        Err(_) => {
            tcp.write_all(&socks_reply(0x01)).await?; // general failure
            return Ok(());
        }
    };
    if stream.send(target.as_bytes()).await.is_err() {
        tcp.write_all(&socks_reply(0x01)).await?;
        return Ok(());
    }
    tcp.write_all(&socks_reply(0x00)).await?; // succeeded
    pipe(stream, tcp).await
}

/// Pipes bytes both ways between one mux stream and one TCP connection until either end closes.
async fn pipe(mut stream: MuxStream, mut tcp: TcpStream) -> std::io::Result<()> {
    let mut buf = [0u8; CHUNK];
    loop {
        tokio::select! {
            msg = stream.recv() => match msg {
                Some(data) => tcp.write_all(&data).await?, // peer → local TCP
                None => {
                    let _ = tcp.shutdown().await; // peer closed the stream
                    break;
                }
            },
            read = tcp.read(&mut buf) => {
                let n = read?;
                if n == 0 {
                    let _ = stream.close().await; // local TCP EOF
                    break;
                }
                if stream.send(&buf[..n]).await.is_err() {
                    break; // link gone
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mistilteinn_mux::Role;
    use mistilteinn_transport::loopback;

    // Starts a TCP echo server, returns its address.
    async fn echo_server() -> String {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                tokio::spawn(async move {
                    let mut b = [0u8; 2048];
                    loop {
                        match c.read(&mut b).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if c.write_all(&b[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        addr
    }

    // Client TCP → mux stream → loopback link → server → echo destination → all the way back.
    #[tokio::test]
    async fn tcp_tunnels_through_mux() {
        let echo = echo_server().await;

        let (la, lb) = loopback::pair();
        let root = [7u8; 32];
        let client = Arc::new(Session::new(la, root, Role::Client));
        let server = Session::new(lb, root, Role::Server);
        tokio::spawn(serve(server));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client_addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(forward(client, listener, echo));

        // Drive a real connection through the tunnel.
        let mut conn = TcpStream::connect(&client_addr).await.unwrap();
        conn.write_all(b"hello through the tunnel").await.unwrap();
        let mut got = vec![0u8; 24];
        conn.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"hello through the tunnel");

        // A second write on the same connection (same stream) still round-trips.
        conn.write_all(b"second chunk").await.unwrap();
        let mut got2 = vec![0u8; 12];
        conn.read_exact(&mut got2).await.unwrap();
        assert_eq!(&got2, b"second chunk");
    }

    // Two concurrent connections use independent streams and don't cross wires.
    #[tokio::test]
    async fn concurrent_connections_are_isolated() {
        let echo = echo_server().await;
        let (la, lb) = loopback::pair();
        let root = [3u8; 32];
        let client = Arc::new(Session::new(la, root, Role::Client));
        tokio::spawn(serve(Session::new(lb, root, Role::Server)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(forward(client, listener, echo));

        let mut a = TcpStream::connect(&addr).await.unwrap();
        let mut b = TcpStream::connect(&addr).await.unwrap();
        a.write_all(b"aaaa").await.unwrap();
        b.write_all(b"bbbb").await.unwrap();
        let (mut ra, mut rb) = ([0u8; 4], [0u8; 4]);
        a.read_exact(&mut ra).await.unwrap();
        b.read_exact(&mut rb).await.unwrap();
        assert_eq!(&ra, b"aaaa");
        assert_eq!(&rb, b"bbbb");
    }

    // A SOCKS5 CONNECT is classified and tunnelled end to end: handshake, request, then bytes
    // round-trip through the mux to the echo destination.
    #[tokio::test]
    async fn socks5_tunnels_a_connection() {
        let echo = echo_server().await; // "127.0.0.1:PORT"
        let (ehost, eport) = echo.rsplit_once(':').unwrap();
        let eport: u16 = eport.parse().unwrap();
        let oct = ehost.parse::<std::net::Ipv4Addr>().unwrap().octets();

        let (la, lb) = loopback::pair();
        let root = [4u8; 32];
        let client = Arc::new(Session::new(la, root, Role::Client));
        tokio::spawn(serve(Session::new(lb, root, Role::Server)));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socks_addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(socks5(client, listener));

        let mut s = TcpStream::connect(&socks_addr).await.unwrap();
        s.write_all(&[0x05, 0x01, 0x00]).await.unwrap(); // greeting: no-auth
        let mut greet = [0u8; 2];
        s.read_exact(&mut greet).await.unwrap();
        assert_eq!(greet, [0x05, 0x00]);
        // CONNECT to the echo over IPv4.
        s.write_all(&[0x05, 0x01, 0x00, 0x01, oct[0], oct[1], oct[2], oct[3]])
            .await
            .unwrap();
        s.write_all(&eport.to_be_bytes()).await.unwrap();
        let mut reply = [0u8; 10];
        s.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply[1], 0x00); // succeeded

        s.write_all(b"through socks").await.unwrap();
        let mut got = vec![0u8; 13];
        s.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"through socks");
    }
}
