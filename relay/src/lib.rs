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
    let (host, port) = match target.rsplit_once(':') {
        Some((h, p)) => (h.trim_matches(['[', ']']), p.parse::<u16>().unwrap_or(0)),
        None => (target, 0),
    };
    let flow = Flow {
        proto: Proto::Tcp,
        dst_port: port,
        app: None,
        host: Some(host),
    };
    Classifier::with_defaults().classify(&flow) == Class::Interactive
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
}
