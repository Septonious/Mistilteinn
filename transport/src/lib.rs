//! The carrier-agnostic transport contract (spec §7, revised to match the carriers).
//!
//! Every Mistilteinn carrier — the SFU bridge (`EndpointMessage`), IMAP, DNS — is a **reliable,
//! ordered message channel**: it moves opaque messages (each an MT/1 batch) and sees no plaintext.
//! A `Link` is one such channel: one native membership of one carrier instance (one room). The
//! session/mux layers logical byte-streams over it using MT/1 lanes; no carrier is special-cased.

use async_trait::async_trait;

/// Coarse selection hints a `Link` reports.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LatencyClass {
    #[default]
    Unknown,
    Low,
    Medium,
    High,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BandwidthClass {
    #[default]
    Unknown,
    Low,
    Medium,
    High,
}

/// Measured and negotiated properties of a live `Link`.
#[derive(Clone, Debug, Default)]
pub struct Caps {
    pub ordered: bool,
    /// Max useful payload per carrier message, bytes (0 = unknown/unbounded).
    pub max_message: usize,
    pub rtt_ms: u32,
    pub tier: String,
    pub bridge: String,
    pub latency: LatencyClass,
    pub bandwidth: BandwidthClass,
}

/// Transport errors.
#[derive(Debug)]
pub enum Error {
    /// The link is closed.
    Closed,
    /// An underlying I/O error.
    Io(std::io::Error),
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Closed => write!(f, "transport: closed"),
            Error::Io(e) => write!(f, "transport: io: {e}"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

/// One native membership of one carrier instance: a reliable, ordered message channel.
#[async_trait]
pub trait Link: Send + Sync {
    /// Measured/negotiated link properties, reported to the estimator.
    fn caps(&self) -> Caps;
    /// Send one carrier message (an MT/1 batch). Reliable and ordered.
    async fn send(&self, msg: &[u8]) -> Result<()>;
    /// Receive the next carrier message.
    async fn recv(&self) -> Result<Vec<u8>>;
    /// Close the link.
    async fn close(&self);
}

pub mod estimate;
pub mod fault;
pub mod loopback;
pub mod probe;
pub mod tcp;
