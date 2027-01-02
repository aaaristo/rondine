//! # rondine-local
//!
//! Runs a rondine [`App`] as one native process with nothing to install:
//! documents, the change feed, queues and schedule state live in SQLite, blobs on the
//! filesystem. The same adapter runs fully in memory for tests and the conformance suite.
//!
//! It enforces the same portable limits as the cloud adapters, because those limits are
//! checked by the `rondine` core.
//!
//! ```ignore
//! // a generated wrapper is just this:
//! fn main() { rondine_local::run(orders::app()) }
//! ```

mod blobs;
mod client;
mod clock;
mod db;
mod docs;
mod emails;
mod jobs;
mod mime;
mod pieces;
mod platform;
mod queue;
mod runtime;
mod serve;
mod test_users;

pub use clock::Clock;
pub use pieces::{Fate, PieceStart};
pub use platform::LocalPlatform;
pub use runtime::{DeadLetter, DrainReport, LocalBuilder, LocalRuntime, Peer};

use rondine::{App, Error};
use std::net::SocketAddr;

/// Serves `app` locally. Configuration comes from the environment (the CLI sets it):
///
/// - `RONDINE_PORT` (default 8700), `RONDINE_REGION` (default `local`)
/// - `RONDINE_DATA_DIR` (default `.rondine/local/<region>`)
/// - `RONDINE_PEERS`: `region=http://host:port,...` regions to replicate with
/// - `RONDINE_REPLICATION_TOKEN`: shared secret for the replication endpoints
/// - `RONDINE_LEADER`: `0` if `run = once_globally` schedules must not fire here
/// - `RONDINE_CHAOS`: `1` for duplicate and delayed deliveries and replication lag
/// - `RONDINE_LOCAL_SERVERS`: `1` if users may add MCP servers on this computer
/// - `RONDINE_SECRETS_FILE`: JSON object of secrets (default `.rondine/secrets.local.json`)
///
/// On SIGTERM it stops as [`LocalRuntime::serve_until`] describes, and waits as long as the app's slowest endpoint may
/// take. Ctrl+C ends it at once.
///
/// Always exits the process.
pub fn run(app: App) {
    let port: u16 = std::env::var("RONDINE_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8700);
    let region = std::env::var("RONDINE_REGION").unwrap_or_else(|_| "local".to_owned());
    let dir = std::env::var("RONDINE_DATA_DIR").unwrap_or_else(|_| format!(".rondine/local/{region}"));
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("rondine-local: cannot start the async runtime: {e}");
            std::process::exit(1);
        }
    };
    let result = rt.block_on(async move {
        let name = app.name().to_owned();
        let sends_email = !app.manifest().emails.is_empty();
        let peers: Vec<Peer> = std::env::var("RONDINE_PEERS")
            .unwrap_or_default()
            .split(',')
            .filter_map(|p| p.split_once('='))
            .map(|(r, u)| Peer { region: r.trim().to_owned(), url: u.trim().trim_end_matches('/').to_owned() })
            .collect();
        let leader = std::env::var("RONDINE_LEADER").map_or(true, |v| v != "0");
        let chaos = std::env::var("RONDINE_CHAOS").is_ok_and(|v| v == "1");
        let secrets_file =
            std::env::var("RONDINE_SECRETS_FILE").unwrap_or_else(|_| ".rondine/secrets.local.json".to_owned());
        let mut builder = LocalRuntime::builder(app)
            .data_dir(&dir)
            .region(&region)
            .leader(leader)
            .chaos(chaos)
            .allow_local_servers(std::env::var("RONDINE_LOCAL_SERVERS").is_ok_and(|v| v == "1"))
            .secrets_file(secrets_file);
        if let Ok(token) = std::env::var("RONDINE_REPLICATION_TOKEN") {
            builder = builder.replication_token(token);
        }
        let npeers = peers.len();
        let runtime = builder.peers(peers).build()?;
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        println!(
            "rondine-local: `{name}` on http://{addr}  region={region}  peers={npeers}  leader={leader}  chaos={chaos}  data={dir}"
        );
        if runtime.has_test_users() && runtime.manifest().endpoints.iter().any(|e| e.user != rondine::sign_in::TakesUser::No) {
            println!("rondine-local: tokens of test users: curl -X POST http://{addr}{} -d '{{\"sub\":\"ada\"}}'", test_users::TOKEN_PATH);
        }
        if sends_email {
            println!("rondine-local: emails are kept, not sent: http://{addr}{}", emails::PAGE);
        }
        if let Some(m) = runtime.app().mailboxes().first() {
            println!("rondine-local: let an email arrive: curl -T mail.eml \"http://{addr}{}?to={}\"", emails::PAGE, runtime.address_of(m));
        }
        let limit = runtime.app().longest_deadline();
        let stop = rondine_fetch::server::sigterm("rondine-local", limit).map_err(|e| Error::internal(format!("cannot listen for SIGTERM: {e}")))?;
        let listener = serve::listen(addr).await?;
        runtime.serve_until(listener, stop, limit).await
    });
    if let Err(e) = result {
        eprintln!("rondine-local: {e}");
        std::process::exit(1);
    }
    // without waiting for threads that a handler or a job holds
    std::process::exit(0);
}
