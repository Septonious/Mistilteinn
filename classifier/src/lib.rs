//! Per-flow traffic classifier (spec §15): tags each outbound flow **Interactive** (small,
//! latency-sensitive — games, calls, DNS, SSH, chat) or **Bulk** (throughput-sensitive — downloads,
//! streaming, large uploads). The router (§16) then steers Interactive to the low-latency path and
//! Bulk to the high-goodput one; which carrier can carry which class is decided there.
//!
//! Classification uses the signals available when a flow opens — transport + destination port, the
//! originating app id (Android supplies it per UID), and the destination host/SNI — plus caller
//! overrides (e.g. YouTube → Bulk, Telegram → Interactive). The **reserved** Interactive path has
//! limited capacity, so the default is **Bulk**: only a clearly latency-sensitive flow is promoted.
//!
//! shortcut: static per-flow signals only (no packet size/cadence yet). A sustained-vs-bursty refiner
//! that reclassifies from observed packet sizes/timings is the upgrade when host/app hints are
//! absent (e.g. splitting QUIC-443 web-nav from video); add it in the data path where packets are seen.

/// The path class a flow is routed on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// Small, latency-sensitive: reserved fast path.
    Interactive,
    /// Throughput-sensitive: bulk path (the default for unknown flows).
    Bulk,
}

/// L4 transport of a flow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Proto {
    Tcp,
    Udp,
}

/// What is known about a flow when it opens. `app` (Android package id) and `host` (SNI/destination)
/// are optional — absent on the server side or before a TLS ClientHello.
#[derive(Clone, Copy, Debug)]
pub struct Flow<'a> {
    pub proto: Proto,
    pub dst_port: u16,
    pub app: Option<&'a str>,
    pub host: Option<&'a str>,
}

/// Classifier rules. Overrides win over the port/proto heuristic; order within overrides is
/// app first (most specific), then host suffix. Lists are lowercased on construction.
#[derive(Clone, Debug, Default)]
pub struct Classifier {
    interactive_apps: Vec<String>,
    bulk_apps: Vec<String>,
    interactive_hosts: Vec<String>, // matched as a suffix of the destination host
    bulk_hosts: Vec<String>,
    interactive_ports: Vec<u16>, // always-fast ports (SSH/DNS/game/remote-desktop + configured)
}

/// Ports that always take the fast path regardless of transport: SSH (22/2222/22222), DNS (53),
/// RDP (3389), VNC (5900), Minecraft (25565). Web (80/443) is deliberately absent — it is classified
/// by packets/host/app, not by port. The caller extends this list for its own specialized traffic.
const DEFAULT_INTERACTIVE_PORTS: &[u16] = &[22, 53, 2222, 3389, 5900, 22222, 25565];

impl Classifier {
    /// No app/host overrides, but the built-in always-fast ports apply.
    pub fn new() -> Classifier {
        Classifier {
            interactive_ports: DEFAULT_INTERACTIVE_PORTS.to_vec(),
            ..Default::default()
        }
    }

    /// Seeds the examples called out in the design: Telegram → Interactive, YouTube → Bulk, plus the
    /// built-in fast ports. The caller extends these from its app/destination/port catalog.
    pub fn with_defaults() -> Classifier {
        Classifier {
            interactive_apps: vec![
                "org.telegram.messenger".into(),
                "org.thunderdog.challegram".into(),
            ],
            bulk_apps: vec!["com.google.android.youtube".into()],
            interactive_hosts: vec!["t.me".into(), "telegram.org".into()],
            bulk_hosts: vec![
                "youtube.com".into(),
                "googlevideo.com".into(),
                "ytimg.com".into(),
            ],
            interactive_ports: DEFAULT_INTERACTIVE_PORTS.to_vec(),
        }
    }

    pub fn add_interactive_app(&mut self, app: &str) {
        self.interactive_apps.push(app.to_ascii_lowercase());
    }
    pub fn add_bulk_app(&mut self, app: &str) {
        self.bulk_apps.push(app.to_ascii_lowercase());
    }
    pub fn add_interactive_host(&mut self, host: &str) {
        self.interactive_hosts.push(host.to_ascii_lowercase());
    }
    pub fn add_bulk_host(&mut self, host: &str) {
        self.bulk_hosts.push(host.to_ascii_lowercase());
    }
    /// Adds a port that always takes the fast path (specialized traffic beyond the built-in set).
    pub fn add_interactive_port(&mut self, port: u16) {
        self.interactive_ports.push(port);
    }

    /// Classifies one flow.
    pub fn classify(&self, f: &Flow) -> Class {
        // 1. App override (most specific).
        if let Some(app) = f.app {
            let app = app.to_ascii_lowercase();
            if self.interactive_apps.contains(&app) {
                return Class::Interactive;
            }
            if self.bulk_apps.contains(&app) {
                return Class::Bulk;
            }
        }
        // 2. Host suffix override.
        if let Some(host) = f.host {
            let host = host.to_ascii_lowercase();
            if self
                .interactive_hosts
                .iter()
                .any(|h| host_matches(&host, h))
            {
                return Class::Interactive;
            }
            if self.bulk_hosts.iter().any(|h| host_matches(&host, h)) {
                return Class::Bulk;
            }
        }
        // 3. Always-fast ports (SSH/DNS/game/remote-desktop + configured specialized traffic).
        if self.interactive_ports.contains(&f.dst_port) {
            return Class::Interactive;
        }
        // 4. Port / proto heuristic.
        heuristic(f)
    }
}

/// `host` is `suffix` or ends with `.suffix` (so "googlevideo.com" matches "r1---sn.googlevideo.com").
fn host_matches(host: &str, suffix: &str) -> bool {
    host == suffix || host.ends_with(&format!(".{suffix}"))
}

/// Default class from transport + port, after the always-fast ports (checked in `classify`). Web
/// (80/443) is Bulk here — it is "classified by packets" (the size/cadence refiner, pending) and by
/// host/app (already applied); non-QUIC UDP is interactive (ephemeral games/VoIP/RTP); other TCP is
/// bulk (downloads/browsing).
fn heuristic(f: &Flow) -> Class {
    match f.dst_port {
        80 | 443 => Class::Bulk, // web: packet/host/app-classified, default bulk
        _ => match f.proto {
            Proto::Udp => Class::Interactive, // ephemeral UDP: real-time media / games / VoIP
            Proto::Tcp => Class::Bulk,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flow(
        proto: Proto,
        port: u16,
        app: Option<&'static str>,
        host: Option<&'static str>,
    ) -> Flow<'static> {
        Flow {
            proto,
            dst_port: port,
            app,
            host,
        }
    }

    #[test]
    fn heuristic_defaults() {
        let c = Classifier::new();
        // DNS and SSH are interactive.
        assert_eq!(
            c.classify(&flow(Proto::Udp, 53, None, None)),
            Class::Interactive
        );
        assert_eq!(
            c.classify(&flow(Proto::Tcp, 22, None, None)),
            Class::Interactive
        );
        // Ephemeral UDP (a game / call) is interactive; QUIC-443 and TCP browsing are bulk.
        assert_eq!(
            c.classify(&flow(Proto::Udp, 40000, None, None)),
            Class::Interactive
        );
        assert_eq!(c.classify(&flow(Proto::Udp, 443, None, None)), Class::Bulk);
        assert_eq!(c.classify(&flow(Proto::Tcp, 443, None, None)), Class::Bulk);
        assert_eq!(c.classify(&flow(Proto::Tcp, 80, None, None)), Class::Bulk);
        // Unknown TCP leans bulk (the interactive path is reserved).
        assert_eq!(c.classify(&flow(Proto::Tcp, 8080, None, None)), Class::Bulk);
        // Hardcoded specialized ports always take the fast path (SSH alt, Minecraft).
        assert_eq!(
            c.classify(&flow(Proto::Tcp, 2222, None, None)),
            Class::Interactive
        );
        assert_eq!(
            c.classify(&flow(Proto::Tcp, 25565, None, None)),
            Class::Interactive
        );
    }

    #[test]
    fn app_override_wins_over_port() {
        let c = Classifier::with_defaults();
        // YouTube over TCP-443 is bulk anyway, but the app pins it even if the port suggested otherwise.
        assert_eq!(
            c.classify(&flow(
                Proto::Udp,
                40000,
                Some("com.google.android.youtube"),
                None
            )),
            Class::Bulk // a YouTube flow on ephemeral UDP is still bulk, not interactive
        );
        // Telegram is interactive even on TCP-443, which the heuristic alone calls bulk.
        assert_eq!(
            c.classify(&flow(Proto::Tcp, 443, Some("org.telegram.messenger"), None)),
            Class::Interactive
        );
    }

    #[test]
    fn host_suffix_override() {
        let c = Classifier::with_defaults();
        // A googlevideo CDN subdomain on TCP-443: host pins bulk (it already is), subdomain matches.
        assert_eq!(
            c.classify(&flow(
                Proto::Tcp,
                443,
                None,
                Some("r1---sn-abc.googlevideo.com")
            )),
            Class::Bulk
        );
        // t.me on TCP-443 → interactive via host, overriding the bulk default for 443.
        assert_eq!(
            c.classify(&flow(Proto::Tcp, 443, None, Some("t.me"))),
            Class::Interactive
        );
    }

    #[test]
    fn app_beats_host() {
        let mut c = Classifier::new();
        c.add_interactive_app("com.example.chat");
        c.add_bulk_host("example.com");
        // App (interactive) is checked before host (bulk) → interactive.
        assert_eq!(
            c.classify(&flow(
                Proto::Tcp,
                443,
                Some("com.example.chat"),
                Some("cdn.example.com")
            )),
            Class::Interactive
        );
    }
}
