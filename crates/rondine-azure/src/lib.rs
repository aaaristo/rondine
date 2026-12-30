//! # rondine-azure
//!
//! Runs a rondine [`App`] on Azure:
//!
//! | rondine | Azure |
//! |---|---|
//! | endpoints | one Flex Consumption function app, custom handler, one HTTP function forwarding every request |
//! | documents | Cosmos DB for NoSQL: one container per logical table (partition key `/pk`, TTL on), REST API |
//! | change feed | Cosmos DB change feed trigger (latest version) → the same handler |
//! | blobs | Blob Storage: one container per logical bucket, SAS URLs (user delegation SAS in production) |
//! | queues | Storage Queues: one queue per logical queue plus `<queue>-poison`, queue trigger → the same handler |
//! | cron | timer triggers (NCRONTAB, UTC) → the same handler |
//! | secrets | Key Vault, read with the app's managed identity, cached for 5 minutes |
//!
//! A generated wrapper is just `fn main() { rondine_azure::run(orders::app()) }`. The binary
//! is the custom handler: an HTTP server on `FUNCTIONS_CUSTOMHANDLER_PORT` (see [`handler`]).
//! It learns its physical resources from app settings set by the provisioner (the bindings
//! contract, [`Bindings::from_env`]) and authenticates with the function app's system-assigned
//! managed identity; it never needs a state file or a stored credential.
//!
//! ## Semantics worth knowing
//!
//! - Deletes write tombstones (kept 7 days, removed by Cosmos DB TTL) because the latest-version
//!   change feed does not report deletes.
//! - The latest-version change feed reports the newest version of a document at the time it is
//!   read: several writes to one document in quick succession can reach handlers as one change.
//! - Index queries span partitions: each partition key range is queried and the results merged
//!   on a unique order key, so pages are stable and cursors opaque.
//! - Queue messages are raw JSON text (no base64), at most 64 KB (the Storage Queues limit).
//!   `max_attempts` is enforced per queue by the handler using the trigger's `DequeueCount`.
//!
//! ## Provisioning (feature `provision`)
//!
//! [`provision`] reconciles one target: [`provision::plan`] (read-only),
//! [`provision::apply`], [`provision::down`], [`provision::status`], [`provision::secret_set`],
//! [`provision::secret_status`], and [`provision::package`], which builds the deployment zip
//! from a compiled Linux x86_64 handler binary.
//!
//! ## Tests against emulators
//!
//! `tests/conformance.rs` runs the conformance suite against the Cosmos DB Linux emulator,
//! Azurite and Lowkey Vault when `RONDINE_TEST_AZURE_EMULATORS=1` is set (see that file).

mod arrivals;
pub mod auth;
mod bindings;
mod blobs;
pub mod cosmos;
pub mod docs;
pub mod handler;
mod foundry;
pub mod keyvault;
mod platform;
#[cfg(feature = "provision")]
pub mod provision;
#[cfg(feature = "pump")]
pub mod pump;
pub mod queues;
pub mod storage;
mod jobs;
mod util;

pub use bindings::{env_key, Bindings, CONTRACT};
pub use platform::{http_client, AzurePlatform, SecretSource};

use rondine::App;
use std::net::SocketAddr;
use std::sync::Arc;

/// Custom handler entry point: serves the Functions host on `127.0.0.1:$FUNCTIONS_CUSTOMHANDLER_PORT`.
/// Configuration comes from the app settings the provisioner sets.
pub fn run(app: App) {
    // the same program is also the container of a job
    if std::env::var_os(rondine::jobs::JOB_VAR).is_some() {
        return rondine_fetch::job::run(app);
    }
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("rondine-azure: cannot start the async runtime: {e}");
            std::process::exit(1);
        }
    };
    let result: Result<(), String> = rt.block_on(async move {
        if let Err(errs) = app.validate() {
            return Err(format!("app is invalid: {}", errs.join("; ")));
        }
        let platform = Arc::new(AzurePlatform::new(Bindings::from_env()).map_err(|e| e.to_string())?);
        let port: u16 = std::env::var("FUNCTIONS_CUSTOMHANDLER_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);
        let handler = Arc::new(handler::Handler::new(app, platform));
        handler.serve(SocketAddr::from(([127, 0, 0, 1], port))).await.map_err(|e| e.to_string())
    });
    if let Err(e) = result {
        eprintln!("rondine-azure: {e}");
        std::process::exit(1);
    }
}
