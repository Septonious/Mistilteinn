//! Live check against a real Kontur room. Get a room URL from the provisioning worker first, then:
//! `KONTUR_ROOM_URL=https://<space>.ktalk.ru/<short> \
//!    cargo test -p mistilteinn-carrier-sfu --test kontur_live -- --ignored --nocapture`
//!
//! Two anonymous endpoints bootstrap a guest session, join the one room, relay a TCP stream, and the
//! shared harness measures per-room round-trip and throughput. If the join stalls after the WS
//! upgrade, the XMPP domains in `KonturConfig` (default `meet.jitsi`) likely differ from this
//! deployment — capture a web-client join and adjust (see `docs/KONTUR_PLAN.md` §1).

use std::time::{Duration, Instant};

use mistilteinn_carrier_sfu::jitsi::DataMode;
use mistilteinn_carrier_sfu::kontur::{connect, KonturConfig};

mod common;

const WAIT: Duration = Duration::from_secs(40);

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Kontur room (KONTUR_ROOM_URL)"]
async fn two_anonymous_endpoints_relay_one_room() {
    let _ = env_logger::try_init(); // RUST_LOG=info shows how far the join gets
    let url = std::env::var("KONTUR_ROOM_URL").expect("KONTUR_ROOM_URL is not set");
    let mut cfg = KonturConfig::from_url(&url, WAIT).expect("valid room URL");
    // Default is VP8 (bulk over a VP8 track); KONTUR_MODE=datachannel forces the reliable-channel
    // data plane, KONTUR_MODE=vp8 is explicit VP8.
    match std::env::var("KONTUR_MODE").as_deref() {
        Ok("datachannel") => cfg.mode = DataMode::DataChannel,
        Ok("vp8") => cfg.mode = DataMode::Vp8,
        _ => {}
    }

    let start = Instant::now();
    let (client, server) = tokio::join!(connect(&cfg), connect(&cfg));
    let client = client.expect("client joins the room");
    let server = server.expect("server joins the room");
    println!("both joined in {:?}", start.elapsed());

    common::measure(client, server).await;
}
