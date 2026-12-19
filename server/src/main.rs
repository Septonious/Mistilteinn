//! `mistilteinn-server <config.json>` — runs the tunnel exit; `mistilteinn-server keygen` prints a
//! fresh server keypair.

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args: Vec<String> = std::env::args().collect();

    if args.get(1).map(String::as_str) == Some("keygen") {
        let (private, public) = mistilteinn_server::keygen();
        println!("server_key (private): {private}");
        println!("server_pub (public):  {public}");
        return ExitCode::SUCCESS;
    }

    if args.get(1).map(String::as_str) == Some("user-keygen") {
        println!(
            "{}",
            hex::encode(mistilteinn_core::handshake::generate_psk())
        );
        return ExitCode::SUCCESS;
    }

    let Some(path) = args.get(1) else {
        eprintln!("usage: mistilteinn-server <config.json> | keygen | user-keygen");
        return ExitCode::FAILURE;
    };
    let cfg = match std::fs::read(path) {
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
    if let Err(e) = mistilteinn_server::run_server(cfg).await {
        eprintln!("server: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
