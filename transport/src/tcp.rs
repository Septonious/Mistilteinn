//! A length-prefixed [`Link`] over a TCP stream: a **dev / baseline** carrier so the server and
//! client can run as two processes (or two machines) without an SFU. Each carrier message is a
//! `u32` big-endian length followed by its bytes.
//!
//! This is **not** a censorship-resistant carrier — it is a direct connection, for plumbing
//! verification and throughput baselines. The real carriers are the SFU and P2P transports; select
//! this one only for local testing or a trusted-path baseline.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

use crate::{Caps, Error, LatencyClass, Link, Result};

/// Guard on one framed message (matches the mux's batching expectations).
const MAX_MESSAGE: usize = 1 << 20;

/// A [`Link`] over one TCP connection.
pub struct TcpLink {
    read: Mutex<OwnedReadHalf>,
    write: Mutex<OwnedWriteHalf>,
}

impl TcpLink {
    /// Wraps an established TCP stream (sets `TCP_NODELAY` for latency).
    pub fn new(stream: TcpStream) -> TcpLink {
        let _ = stream.set_nodelay(true);
        let (read, write) = stream.into_split();
        TcpLink {
            read: Mutex::new(read),
            write: Mutex::new(write),
        }
    }
}

#[async_trait::async_trait]
impl Link for TcpLink {
    fn caps(&self) -> Caps {
        Caps {
            ordered: true,
            max_message: MAX_MESSAGE,
            tier: "tcp".into(),
            bridge: "tcp".into(),
            latency: LatencyClass::Low,
            ..Default::default()
        }
    }

    async fn send(&self, msg: &[u8]) -> Result<()> {
        let len = u32::try_from(msg.len()).map_err(|_| Error::Closed)?;
        let mut w = self.write.lock().await;
        w.write_all(&len.to_be_bytes()).await?;
        w.write_all(msg).await?;
        w.flush().await?;
        Ok(())
    }

    async fn recv(&self) -> Result<Vec<u8>> {
        let mut r = self.read.lock().await;
        let mut len = [0u8; 4];
        r.read_exact(&mut len).await?;
        let n = u32::from_be_bytes(len) as usize;
        if n > MAX_MESSAGE {
            return Err(Error::Closed);
        }
        let mut buf = vec![0u8; n];
        r.read_exact(&mut buf).await?;
        Ok(buf)
    }

    async fn close(&self) {
        if let Ok(mut w) = self.write.try_lock() {
            let _ = w.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn framed_roundtrip_over_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            TcpLink::new(s)
        });
        let client = TcpLink::new(TcpStream::connect(addr).await.unwrap());
        let server = srv.await.unwrap();

        client.send(b"\x01hello").await.unwrap();
        assert_eq!(server.recv().await.unwrap(), b"\x01hello");
        server.send(b"\x02back").await.unwrap();
        assert_eq!(client.recv().await.unwrap(), b"\x02back");
    }
}
