//! `mistilteinn-client <config.json>` — connects and serves a local SOCKS5 proxy.

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let Some(path) = std::env::args().nth(1) else {
        eprintln!("usage: mistilteinn-client <config.json>");
        return ExitCode::FAILURE;
    };
    let cfg = match std::fs::read(&path) {
        Ok(bytes) => match serde_json::from_slice(&bytes) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("config {path}: {e}");
                return ExitCode::FAILURE;
            }
        },
        Err(e) => {
            eprintln!("config {path}: {e}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(e) = mistilteinn_client::run_client(cfg).await {
        eprintln!("client: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
