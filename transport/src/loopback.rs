//! In-memory `Link` pair (two cross-wired message channels) for testing without a network.

use tokio::sync::{mpsc, Mutex as AsyncMutex};

use crate::{Caps, Error, LatencyClass, Link, Result};

const QUEUE: usize = 256;
const MAX_MESSAGE: usize = 16 * 1024;

struct MsgLink {
    tx: mpsc::Sender<Vec<u8>>,
    rx: AsyncMutex<mpsc::Receiver<Vec<u8>>>,
}

#[async_trait::async_trait]
impl Link for MsgLink {
    fn caps(&self) -> Caps {
        Caps {
            ordered: true,
            max_message: MAX_MESSAGE,
            tier: "loopback".into(),
            bridge: "loopback".into(),
            latency: LatencyClass::Low,
            ..Default::default()
        }
    }

    async fn send(&self, msg: &[u8]) -> Result<()> {
        if msg.len() > MAX_MESSAGE {
            return Err(Error::Io(std::io::Error::other(
                "message exceeds max_message",
            )));
        }
        self.tx.send(msg.to_vec()).await.map_err(|_| Error::Closed)
    }

    async fn recv(&self) -> Result<Vec<u8>> {
        self.rx.lock().await.recv().await.ok_or(Error::Closed)
    }

    async fn close(&self) {}
}

/// Returns a connected pair of in-memory message links (two ends of one virtual channel).
pub fn pair() -> (Box<dyn Link>, Box<dyn Link>) {
    let (a_tx, a_rx) = mpsc::channel(QUEUE);
    let (b_tx, b_rx) = mpsc::channel(QUEUE);
    let a = MsgLink {
        tx: b_tx, // a sends → b receives
        rx: AsyncMutex::new(a_rx),
    };
    let b = MsgLink {
        tx: a_tx, // b sends → a receives
        rx: AsyncMutex::new(b_rx),
    };
    (Box::new(a), Box::new(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn send_recv_both_ways() {
        let (a, b) = pair();
        a.send(b"ping").await.unwrap();
        assert_eq!(b.recv().await.unwrap(), b"ping");
        b.send(b"pong").await.unwrap();
        assert_eq!(a.recv().await.unwrap(), b"pong");
    }

    #[tokio::test]
    async fn closed_when_peer_dropped() {
        let (a, b) = pair();
        drop(b);
        assert!(a.send(b"x").await.is_err());
        assert!(a.recv().await.is_err());
    }

    #[tokio::test]
    async fn caps_report_loopback() {
        let (a, _b) = pair();
        let c = a.caps();
        assert!(c.ordered);
        assert_eq!(c.tier, "loopback");
        assert_eq!(c.max_message, MAX_MESSAGE);
    }
}
