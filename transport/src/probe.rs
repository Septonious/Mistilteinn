//! Active startup network probing and classification (spec §7, carrier selection).
//!
//! The passive [`estimate`](crate::estimate) module learns link quality from live traffic, but at
//! app startup there is no traffic yet. This module runs a small set of **timed** probes to classify
//! the network and pick a transport tier — above all to detect the regime where only MultiDNS can
//! move data. It runs at startup, and again on demand: when the passive estimator or a carrier
//! monitor flags an unstable or rapidly dying link, a fresh [`assess`] gives a quick, independent
//! read to decide whether to switch carriers (e.g. abandon a failing SFU for MultiDNS).
//!
//! The probes reduce to three anchors: a **foreign** set (any of `google.com` / `yahoo.com` /
//! `microsoft.com`), a **domestic** set (any of `dzen.ru` / `vk.ru` / `mail.ru`) — each a **TLS
//! handshake** (not a bare TCP connect, so SNI-level whitelisting is seen, [`TlsProbe`]) with any one
//! host answering marking its anchor up — and a DNS lookup sent to each **preconfigured resolver**
//! (the MultiDNS resolvers, not the system resolver). [`classify`] maps the outcomes to a
//! [`NetworkState`]:
//!
//! - foreign answers → [`Healthy`](NetworkState::Healthy): open network, all transports available.
//! - foreign blocked, domestic answers → [`Filtered`](NetworkState::Filtered): a whitelist regime;
//!   domestic carriers and DNS are usable, foreign ones are not.
//! - foreign and domestic both dead, a resolver answers → [`DnsOnly`](NetworkState::DnsOnly): only
//!   MultiDNS is viable. This covers two real cases: a near-total shutdown where only port 53
//!   survives, and a highly lossy cellular link (a few kbps) where a multi-RTT TCP+TLS handshake
//!   cannot complete inside the deadline but a single small DNS datagram still round-trips.
//! - nothing answers → [`Offline`](NetworkState::Offline).
//!
//! The deadline is the discriminator: short enough that a handshake over a dead or barely-alive
//! link times out, while the one-shot DNS exchange (which retransmits within the deadline) can land.
//!
//! The classifier is pure and I/O-free; probes sit behind the [`Probe`] trait so carrier-reachability
//! probes drop in later and a platform (Android) can inject its own socket implementations.
//!
//! # Network hardening to respect
//!
//! - **L3/IP whitelisting.** Censorship is usually enforced at the IP layer, not just on SNI/TLS.
//!   That is good for the TCP anchor probe: a SYN to a blocked foreign IP fails or times out, so
//!   L3 whitelisting classifies correctly. SNI-level blocking (SYN allowed, ClientHello reset) is
//!   the case TCP-connect cannot see — see [`TcpProbe`].
//! - **UDP may be blocked entirely.** Some networks drop all UDP. Then DNS-over-UDP dies (so a
//!   resolver that does not answer is a true negative, not just loss) *and* every UDP-based carrier
//!   dies with it — ICE/DTLS/SRTP SFU DataChannels, QUIC. A resolver answering over UDP
//!   ([`Report::udp_egress_ok`]) is therefore also the startup proof that UDP egress works at all,
//!   which the router uses to disqualify UDP carriers before trying them.
//! - **DNS throughput is low** relative to the other transports, so [`DnsOnly`] (and MultiDNS
//!   generally) is the transport of last resort: kept because it survives when nothing else does.
//!   Its actual rate is whatever the link and resolvers allow — learned empirically by the passive
//!   [`estimate`](crate::estimate), never assumed or capped here.
//!
//! [`DnsOnly`]: NetworkState::DnsOnly

use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::{TcpStream, UdpSocket};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

/// Outcome of one probe within its deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reachability {
    /// The peer answered.
    Answered,
    /// No answer before the deadline (dead host, DPI drop, or a link too lossy to complete in time).
    TimedOut,
    /// The peer actively refused or the probe errored before the deadline (e.g. TCP RST).
    Failed,
}

impl Reachability {
    /// Whether the peer answered. `TimedOut` and `Failed` are both "not usable".
    pub fn is_up(self) -> bool {
        matches!(self, Reachability::Answered)
    }
}

/// The three anchor outcomes [`classify`] decides on. `dns` is the best result across all resolvers
/// (`Answered` if any resolver answered).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Anchors {
    pub foreign: Reachability,
    pub domestic: Reachability,
    pub dns: Reachability,
}

/// The classified network regime, deciding the initial transport tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetworkState {
    /// Foreign reachable: open network, no filtering. All carriers available.
    Healthy,
    /// Foreign blocked but domestic reachable: a whitelist regime. Domestic carriers + MultiDNS.
    Filtered,
    /// Only a DNS resolver answered: MultiDNS is the sole viable transport (shutdown or a link so
    /// lossy that only a tiny DNS datagram survives).
    DnsOnly,
    /// Nothing answered: no usable connectivity.
    Offline,
}

/// Maps anchor outcomes to a regime. Total over every combination; see the module docs for the
/// reasoning. The foreign anchor dominates: if it answers the network is open regardless of the
/// rest, so a transient domestic/DNS failure never downgrades an open network.
pub fn classify(a: Anchors) -> NetworkState {
    let (foreign, domestic, dns) = (a.foreign.is_up(), a.domestic.is_up(), a.dns.is_up());
    if foreign {
        NetworkState::Healthy
    } else if domestic {
        NetworkState::Filtered
    } else if dns {
        NetworkState::DnsOnly
    } else {
        NetworkState::Offline
    }
}

/// One reachability probe. `Ok` means the peer answered; `Err` means it refused or errored. The
/// runner ([`run_with_deadline`]) owns the deadline and maps an elapsed deadline to
/// [`Reachability::TimedOut`], so an implementation must NOT impose its own overall timeout (an
/// internal retransmit within the deadline, as the DNS probe does, is fine).
#[async_trait]
pub trait Probe: Send {
    fn label(&self) -> &str;
    async fn probe(&self) -> io::Result<()>;
}

/// Runs one probe under a deadline, collapsing the three outcomes.
pub async fn run_with_deadline<P: Probe>(p: P, deadline: Duration) -> Reachability {
    match tokio::time::timeout(deadline, p.probe()).await {
        Ok(Ok(())) => Reachability::Answered,
        Ok(Err(_)) => Reachability::Failed,
        Err(_) => Reachability::TimedOut,
    }
}

/// A single TCP-connect reachability probe.
///
/// L3/IP whitelisting (the usual mechanism) is caught: a SYN to a blocked IP fails or times out.
///
/// shortcut: a completed TCP handshake proves SYN-level reachability only, so SNI/TLS whitelisting
/// (SYN allowed, ClientHello reset) reads as `Answered` here and `Healthy` vs `Filtered` can be
/// optimistic. `Offline`/`DnsOnly` stay correct (a dead host fails the handshake too). Upgrade:
/// inject a TLS-handshake probe via [`Probe`] once a TLS stack exists. Note `host` is resolved with
/// the system resolver; pass a pinned IP to bypass it (and to isolate reachability from DNS).
pub struct TcpProbe {
    host: String,
    port: u16,
    label: String,
}

impl TcpProbe {
    pub fn new(host: impl Into<String>, port: u16) -> TcpProbe {
        let host = host.into();
        let label = format!("tcp:{host}:{port}");
        TcpProbe { host, port, label }
    }
}

#[async_trait]
impl Probe for TcpProbe {
    fn label(&self) -> &str {
        &self.label
    }
    async fn probe(&self) -> io::Result<()> {
        TcpStream::connect((self.host.as_str(), self.port)).await?;
        Ok(())
    }
}

/// A TLS-handshake reachability probe: opens TCP, sends a real TLS ClientHello carrying `host` as
/// SNI, and treats the peer as reachable **iff the full handshake completes and the certificate
/// verifies** against the webpki roots. This sees **SNI/TLS-level whitelisting** — the common Russian
/// mechanism — which a bare TCP connect ([`TcpProbe`]) cannot: a DPI that resets or drops the
/// ClientHello, replies with a TLS alert, or injects a bogus certificate all read as **not up**.
pub struct TlsProbe {
    host: String,
    port: u16,
    label: String,
}

impl TlsProbe {
    pub fn new(host: impl Into<String>, port: u16) -> TlsProbe {
        let host = host.into();
        let label = format!("tls:{host}:{port}");
        TlsProbe { host, port, label }
    }
}

#[async_trait]
impl Probe for TlsProbe {
    fn label(&self) -> &str {
        &self.label
    }
    async fn probe(&self) -> io::Result<()> {
        let tcp = TcpStream::connect((self.host.as_str(), self.port)).await?;
        let name = ServerName::try_from(self.host.clone())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid SNI host"))?;
        // A completed, verified handshake is the signal; the stream is dropped immediately after.
        tls_connector().connect(name, tcp).await?;
        Ok(())
    }
}

/// A shared TLS client (webpki roots, ring provider). Built once — rebuilding per probe would reparse
/// ~150 root certs each time. The explicit provider avoids relying on a process-wide default.
// The ring provider has no post-quantum key exchange (hence the deprecation), which is irrelevant to
// a reachability probe: the handshake only has to complete and verify, and the session is dropped.
#[allow(deprecated)]
fn tls_connector() -> TlsConnector {
    static CONNECTOR: OnceLock<TlsConnector> = OnceLock::new();
    CONNECTOR
        .get_or_init(|| {
            let mut roots = RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let config = ClientConfig::builder_with_provider(Arc::new(
                tokio_rustls::rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("ring provider supports the safe default protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
            TlsConnector::from(Arc::new(config))
        })
        .clone()
}

/// A DNS A-query probe against one specific resolver. "Answered" means a well-formed DNS response
/// carrying our transaction id came back — the resolver is reachable. The record's contents are not
/// inspected (a poisoned or filtered answer still proves the DNS channel is open, which is what
/// MultiDNS needs). The query is retransmitted within the deadline so a lossy link that drops the
/// first datagram still has a chance to classify as `DnsOnly` rather than `Offline`.
pub struct DnsProbe {
    resolver: SocketAddr,
    qname: String,
    retransmit: Duration,
    label: String,
}

impl DnsProbe {
    pub fn new(resolver: SocketAddr, qname: impl Into<String>) -> DnsProbe {
        let qname = qname.into();
        let label = format!("dns:{resolver}");
        DnsProbe {
            resolver,
            qname,
            retransmit: Duration::from_millis(200),
            label,
        }
    }
}

#[async_trait]
impl Probe for DnsProbe {
    fn label(&self) -> &str {
        &self.label
    }
    async fn probe(&self) -> io::Result<()> {
        let bind: SocketAddr = if self.resolver.is_ipv4() {
            (Ipv4Addr::UNSPECIFIED, 0).into()
        } else {
            (Ipv6Addr::UNSPECIFIED, 0).into()
        };
        let sock = UdpSocket::bind(bind).await?;
        let id = next_qid();
        let query = build_query(id, &self.qname)?;
        let mut buf = [0u8; 512];
        // Resend on each retransmit tick; the outer deadline cancels the loop. The OS already
        // retransmits TCP SYNs, so only DNS needs this — we want TCP to fail on a dead/lossy link.
        loop {
            sock.send_to(&query, self.resolver).await?;
            tokio::select! {
                r = sock.recv_from(&mut buf) => {
                    let (n, _) = r?;
                    if valid_response(&buf[..n], id) {
                        return Ok(());
                    }
                    // A malformed or mismatched datagram: keep waiting for a real answer.
                }
                _ = tokio::time::sleep(self.retransmit) => {}
            }
        }
    }
}

static QID: AtomicU16 = AtomicU16::new(0x4d31); // "M1"

fn next_qid() -> u16 {
    QID.fetch_add(1, Ordering::Relaxed)
}

/// Builds a minimal DNS A-record query (header + one question, recursion desired).
fn build_query(id: u16, name: &str) -> io::Result<Vec<u8>> {
    let mut q = Vec::with_capacity(name.len() + 20);
    q.extend_from_slice(&id.to_be_bytes());
    // flags: RD=1; QDCOUNT=1; AN/NS/AR=0.
    q.extend_from_slice(&[0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0]);
    for label in name.split('.') {
        if label.is_empty() {
            continue; // tolerate a trailing dot
        }
        if label.len() > 63 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "dns label too long",
            ));
        }
        q.push(label.len() as u8);
        q.extend_from_slice(label.as_bytes());
    }
    q.push(0); // root label
    q.extend_from_slice(&[0, 1, 0, 1]); // QTYPE=A, QCLASS=IN
    if q.len() > 512 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "dns query too long",
        ));
    }
    Ok(q)
}

/// A response is "the resolver answered" iff it is header-sized, echoes our id, and has the response
/// (QR) bit set. Rcode and answer count are deliberately ignored.
fn valid_response(buf: &[u8], id: u16) -> bool {
    buf.len() >= 12 && buf[0..2] == id.to_be_bytes() && (buf[2] & 0x80) != 0
}

/// One TCP anchor target.
#[derive(Clone, Debug)]
pub struct Target {
    pub host: String,
    pub port: u16,
}

impl Target {
    pub fn new(host: impl Into<String>, port: u16) -> Target {
        Target {
            host: host.into(),
            port,
        }
    }
}

/// What to probe at startup. Each anchor is a **set** of hosts: any one answering marks the anchor
/// up (so one dead host never downgrades the regime). `resolvers` must be filled from the MultiDNS
/// resolver configuration.
#[derive(Clone, Debug)]
pub struct ProbeConfig {
    pub foreign: Vec<Target>,
    pub domestic: Vec<Target>,
    pub resolvers: Vec<SocketAddr>,
    pub dns_query_name: String,
    pub deadline: Duration,
}

impl Default for ProbeConfig {
    fn default() -> Self {
        ProbeConfig {
            foreign: vec![
                Target::new("google.com", 443),
                Target::new("yahoo.com", 443),
                Target::new("microsoft.com", 443),
            ],
            domestic: vec![
                Target::new("dzen.ru", 443),
                Target::new("vk.ru", 443),
                Target::new("mail.ru", 443),
            ],
            resolvers: Vec::new(),
            dns_query_name: "dzen.ru".to_string(),
            deadline: Duration::from_millis(500),
        }
    }
}

/// Best outcome across a set of probes: `Answered` if any answered, else `TimedOut` if any timed out,
/// else `Failed`. Used to reduce an anchor's host set to one [`Reachability`].
fn aggregate(results: impl IntoIterator<Item = Reachability>) -> Reachability {
    let mut any_timeout = false;
    for r in results {
        match r {
            Reachability::Answered => return Reachability::Answered,
            Reachability::TimedOut => any_timeout = true,
            Reachability::Failed => {}
        }
    }
    if any_timeout {
        Reachability::TimedOut
    } else {
        Reachability::Failed
    }
}

/// The result of one assessment.
#[derive(Clone, Debug)]
pub struct Report {
    pub foreign: Reachability,
    pub domestic: Reachability,
    pub resolvers: Vec<(SocketAddr, Reachability)>,
    pub state: NetworkState,
}

impl Report {
    /// Best DNS outcome across resolvers.
    pub fn dns(&self) -> Reachability {
        if self.resolvers.iter().any(|(_, r)| r.is_up()) {
            Reachability::Answered
        } else if self
            .resolvers
            .iter()
            .any(|(_, r)| *r == Reachability::TimedOut)
        {
            Reachability::TimedOut
        } else {
            Reachability::Failed
        }
    }

    /// Whether UDP egress works at all: a resolver answered over UDP, so a UDP datagram round-tripped.
    /// If false, treat UDP as possibly blocked and skip UDP carriers (ICE/DTLS/SRTP SFU, QUIC) until
    /// a carrier proves otherwise. (The DNS probe is UDP-only, so this coincides with `dns()` being
    /// up today; it stays meaningful if a non-UDP DNS fallback is ever added.)
    pub fn udp_egress_ok(&self) -> bool {
        self.resolvers.iter().any(|(_, r)| r.is_up())
    }
}

/// Runs all probes concurrently under one deadline and classifies the result. Re-entrant: call at
/// startup, and again on demand when monitoring flags an unstable or dying carrier to decide a switch.
pub async fn assess(cfg: ProbeConfig) -> Report {
    let dl = cfg.deadline;
    let foreign_h = spawn_tls_set(cfg.foreign, dl);
    let domestic_h = spawn_tls_set(cfg.domestic, dl);
    let resolver_handles: Vec<(SocketAddr, _)> = cfg
        .resolvers
        .iter()
        .map(|&addr| {
            (
                addr,
                tokio::spawn(run_with_deadline(
                    DnsProbe::new(addr, cfg.dns_query_name.clone()),
                    dl,
                )),
            )
        })
        .collect();

    let mut foreign_rs = Vec::new();
    for h in foreign_h {
        foreign_rs.push(h.await.unwrap_or(Reachability::Failed));
    }
    let mut domestic_rs = Vec::new();
    for h in domestic_h {
        domestic_rs.push(h.await.unwrap_or(Reachability::Failed));
    }
    let foreign = aggregate(foreign_rs); // any host up ⇒ the anchor is up
    let domestic = aggregate(domestic_rs);

    let mut resolvers = Vec::with_capacity(resolver_handles.len());
    for (addr, h) in resolver_handles {
        resolvers.push((addr, h.await.unwrap_or(Reachability::Failed)));
    }

    let dns = if resolvers.iter().any(|(_, r)| r.is_up()) {
        Reachability::Answered
    } else {
        Reachability::Failed
    };
    let state = classify(Anchors {
        foreign,
        domestic,
        dns,
    });
    Report {
        foreign,
        domestic,
        resolvers,
        state,
    }
}

fn spawn_tls_set(targets: Vec<Target>, dl: Duration) -> Vec<tokio::task::JoinHandle<Reachability>> {
    targets
        .into_iter()
        .map(|t| tokio::spawn(run_with_deadline(TlsProbe::new(t.host, t.port), dl)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::{TcpListener, UdpSocket};

    fn anchors(f: Reachability, d: Reachability, n: Reachability) -> Anchors {
        Anchors {
            foreign: f,
            domestic: d,
            dns: n,
        }
    }

    #[test]
    fn classify_decision_table() {
        use NetworkState::*;
        use Reachability::{Answered as A, Failed as X, TimedOut as T};
        // foreign up ⇒ Healthy, whatever the rest.
        assert_eq!(classify(anchors(A, A, A)), Healthy);
        assert_eq!(classify(anchors(A, X, X)), Healthy);
        assert_eq!(classify(anchors(A, T, A)), Healthy);
        // foreign down, domestic up ⇒ Filtered (whitelist), DNS either way.
        assert_eq!(classify(anchors(X, A, A)), Filtered);
        assert_eq!(classify(anchors(T, A, X)), Filtered);
        // foreign & domestic down, a resolver up ⇒ DnsOnly (shutdown or lossy cellular).
        assert_eq!(classify(anchors(T, T, A)), DnsOnly);
        assert_eq!(classify(anchors(X, X, A)), DnsOnly);
        // nothing ⇒ Offline.
        assert_eq!(classify(anchors(T, T, T)), Offline);
        assert_eq!(classify(anchors(X, X, X)), Offline);
    }

    #[test]
    fn aggregate_any_up() {
        use Reachability::{Answered as A, Failed as X, TimedOut as T};
        assert_eq!(aggregate([X, A, T]), A); // any answered wins
        assert_eq!(aggregate([X, T, X]), T); // no answer but a timeout
        assert_eq!(aggregate([X, X]), X); // all failed
        assert_eq!(aggregate(std::iter::empty::<Reachability>()), X); // empty ⇒ Failed
    }

    #[test]
    fn dns_query_and_response_validation() {
        let q = build_query(0x1234, "dzen.ru").unwrap();
        assert_eq!(&q[0..2], &[0x12, 0x34]); // id
        assert_eq!(&q[2..4], &[0x01, 0x00]); // RD
                                             // question: 4 'dzen' 2 'ru' 0  then A/IN
        assert_eq!(
            &q[12..],
            &[4, b'd', b'z', b'e', b'n', 2, b'r', b'u', 0, 0, 1, 0, 1]
        );

        // A valid response echoes the id with the QR bit set.
        let mut resp = q.clone();
        resp[2] |= 0x80;
        assert!(valid_response(&resp, 0x1234));
        assert!(!valid_response(&resp, 0x9999)); // wrong id
        resp[2] &= !0x80;
        assert!(!valid_response(&resp, 0x1234)); // QR clear (a query, not a response)
        assert!(!valid_response(&resp[..8], 0x1234)); // too short

        assert!(build_query(1, &"a".repeat(64)).is_err()); // oversize label
    }

    struct Mock {
        ok: bool,
        delay: Duration,
    }
    #[async_trait]
    impl Probe for Mock {
        fn label(&self) -> &str {
            "mock"
        }
        async fn probe(&self) -> io::Result<()> {
            tokio::time::sleep(self.delay).await;
            if self.ok {
                Ok(())
            } else {
                Err(io::Error::other("refused"))
            }
        }
    }

    #[tokio::test]
    async fn deadline_maps_outcomes() {
        let fast_ok = Mock {
            ok: true,
            delay: Duration::ZERO,
        };
        let fast_err = Mock {
            ok: false,
            delay: Duration::ZERO,
        };
        let slow = Mock {
            ok: true,
            delay: Duration::from_secs(10),
        };
        let dl = Duration::from_millis(50);
        assert_eq!(run_with_deadline(fast_ok, dl).await, Reachability::Answered);
        assert_eq!(run_with_deadline(fast_err, dl).await, Reachability::Failed);
        assert_eq!(run_with_deadline(slow, dl).await, Reachability::TimedOut);
    }

    #[tokio::test]
    async fn tcp_probe_answered_and_failed() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let open = TcpProbe::new("127.0.0.1", addr.port());
        assert_eq!(
            run_with_deadline(open, Duration::from_secs(1)).await,
            Reachability::Answered
        );

        // Drop the listener; that port now refuses.
        drop(listener);
        let closed = TcpProbe::new("127.0.0.1", addr.port());
        assert_eq!(
            run_with_deadline(closed, Duration::from_secs(1)).await,
            Reachability::Failed
        );
    }

    // A tiny UDP responder that turns each query into a valid response (echo id, set QR).
    async fn dns_responder() -> SocketAddr {
        let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = sock.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = [0u8; 512];
            loop {
                let Ok((n, from)) = sock.recv_from(&mut buf).await else {
                    return;
                };
                if n >= 12 {
                    buf[2] |= 0x80; // set QR
                    let _ = sock.send_to(&buf[..n], from).await;
                }
            }
        });
        addr
    }

    #[tokio::test]
    async fn dns_probe_answered_and_timeout() {
        let addr = dns_responder().await;
        let p = DnsProbe::new(addr, "dzen.ru");
        assert_eq!(
            run_with_deadline(p, Duration::from_secs(1)).await,
            Reachability::Answered
        );

        // An address with nothing listening: retransmits, then the deadline wins → TimedOut.
        let dead: SocketAddr = (Ipv4Addr::LOCALHOST, 9).into();
        let p = DnsProbe::new(dead, "dzen.ru");
        assert_eq!(
            run_with_deadline(p, Duration::from_millis(300)).await,
            Reachability::TimedOut
        );
    }

    // End-to-end on loopback: both TLS anchors refuse (dead ports) and a resolver answers ⇒ DnsOnly.
    // (The Healthy/Filtered paths need a real TLS server and are exercised live on the VPS; here we
    // prove the anchor aggregation + DNS fallback + udp_egress_ok wiring end to end.)
    #[tokio::test]
    async fn assess_dns_only_on_loopback() {
        let resolver = dns_responder().await;

        // Two refused ports (bind then drop); a TLS handshake to them fails fast.
        let d1 = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let p1 = d1.local_addr().unwrap().port();
        drop(d1);
        let d2 = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let p2 = d2.local_addr().unwrap().port();
        drop(d2);

        let cfg = ProbeConfig {
            foreign: vec![Target::new("127.0.0.1", p1)],
            domestic: vec![Target::new("127.0.0.1", p2)],
            resolvers: vec![resolver],
            dns_query_name: "dzen.ru".to_string(),
            deadline: Duration::from_secs(1),
        };
        let r = assess(cfg).await;
        assert_eq!(r.foreign, Reachability::Failed);
        assert_eq!(r.domestic, Reachability::Failed);
        assert_eq!(r.dns(), Reachability::Answered);
        assert!(r.udp_egress_ok()); // the resolver answered over UDP
        assert_eq!(r.state, NetworkState::DnsOnly);
    }

    // Live probe harness (scenario 9): runs the real anchors against the open internet and prints the
    // classification. `#[ignore]` so the gate never depends on the network; run it manually, with
    // iptables toggled around it, to confirm Healthy → Filtered (foreign anchors blocked) → DnsOnly
    // (all six blocked). Public resolver so it works from any VPS.
    #[tokio::test]
    #[ignore]
    async fn scenario9_probe_live() {
        let cfg = ProbeConfig {
            resolvers: vec!["8.8.8.8:53".parse().unwrap()],
            ..ProbeConfig::default()
        };
        let r = assess(cfg).await;
        println!(
            "[S9] state={:?} foreign={:?} domestic={:?} dns={:?} udp_ok={}",
            r.state,
            r.foreign,
            r.domestic,
            r.dns(),
            r.udp_egress_ok()
        );
    }
}
