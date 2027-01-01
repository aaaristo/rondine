//! # rondine-gcp
//!
//! Runs a rondine [`App`] on Google Cloud:
//!
//! | rondine | GCP |
//! |---|---|
//! | endpoints | one Cloud Run service (this crate's HTTP server on `PORT`) |
//! | documents | Firestore (Native mode), one collection per logical table |
//! | change feed | a transactional outbox collection → Eventarc → the same service |
//! | blobs | one Cloud Storage bucket per logical bucket, V4 signed URLs |
//! | queues | one Pub/Sub topic per queue, push subscription → the same service, dead-letter topic; delays via Cloud Tasks |
//! | cron | Cloud Scheduler HTTP jobs (UTC) → the same service |
//! | jobs | one execution of a Cloud Run job per attempt, with the same image |
//! | secrets | Secret Manager, cached for 5 minutes |
//!
//! A generated wrapper is just `fn main() { rondine_gcp::run(orders::app()) }`. The
//! service learns its physical resources from environment variables set by the provisioner
//! (the bindings contract, see [`Bindings`]); it never needs a state file. Credentials come
//! from the Cloud Run metadata server.
//!
//! ## Internal events
//!
//! Pub/Sub, Eventarc, Cloud Scheduler and Cloud Tasks deliver to reserved paths under
//! `/_rondine/events/` (see [`events`]). The service is public (the app authenticates its
//! own users), so these deliveries must carry a Google-signed OIDC token whose audience is
//! a URL of the service and whose email is the event invoker service account
//! (`RONDINE_EVENTS_INVOKER`); anything else is rejected with 401 (see [`oidc`]).
//!
//! ## Change feed ordering
//!
//! Firestore events via Eventarc are not ordered, so each write commits an outbox entry
//! atomically with the document, stamped with the commit time; deliveries drain a
//! partition's entries in commit order under a lease. See [`outbox`].
//!
//! ## Delayed messages
//!
//! Pub/Sub has no per-message delay. `send_delayed` creates a Cloud Tasks task that, after
//! the delay, POSTs the message to `/_rondine/events/delayed/<queue>`, which publishes it
//! to the topic. Retries and dead-lettering are then Pub/Sub's for every message.
//!
//! ## Provisioning
//!
//! With the `provision` feature, [`provision`] reconciles a target's project with what the
//! app declares (plan, apply, down, status, secrets) and builds and pushes the container
//! image. See its module docs for the public API.

mod arrivals;
pub mod bindings;
mod blobs;
mod docs;
pub mod events;
mod firestore;
mod jobs;
pub mod oidc;
pub mod outbox;
mod platform;
#[cfg(feature = "provision")]
pub mod provision;
#[cfg(feature = "pump")]
pub mod pump;
mod queue;
pub mod rest;
pub mod secrets;
pub mod server;
pub mod sign;
mod vertex;

pub use bindings::{env_key, Bindings, Endpoints};
pub use docs::{decode_doc_id, doc_id};
pub use platform::{GcpPlatform, Services};
pub use server::{EventAuth, Service};

use rondine::App;
use std::sync::Arc;
use std::time::Duration;

/// How long running requests may take after SIGTERM. Cloud Run kills the process 10 seconds after the signal
/// (<https://docs.cloud.google.com/run/docs/container-contract>), and that can't be changed. The rest is for noting what was
/// cut off and sending telemetry, which take up to 3.5 seconds.
const STOP_LIMIT: Duration = Duration::from_secs(6);

/// Cloud Run entry point: serves on `PORT` (default 8080) with configuration from the
/// environment the provisioner sets. On SIGTERM it stops as [`Service::serve_until`] describes, within
/// the 10 seconds that Cloud Run allows.
pub fn run(app: App) {
    // the same program is also the container of a job
    if std::env::var_os(rondine::jobs::JOB_VAR).is_some() {
        return rondine_fetch::job::run(app);
    }
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("rondine-gcp: cannot start the async runtime: {e}");
            std::process::exit(1);
        }
    };
    let result = rt.block_on(async move {
        if let Err(errs) = app.validate() {
            return Err(format!("app is invalid: {}", errs.join("; ")));
        }
        let mut bindings = Bindings::from_env();
        if bindings.project.is_empty() {
            bindings.project = rest::MetadataServer::new()
                .project_id()
                .await
                .map_err(|e| format!("RONDINE_GCP_PROJECT is not set and the metadata server did not say: {e}"))?;
        }
        let services = Services::production(&bindings);
        let platform = Arc::new(GcpPlatform::new(bindings, services).with_var_defaults(app.var_descriptors()));
        let auth = if std::env::var("RONDINE_EVENTS_INSECURE").as_deref() == Ok("1") {
            eprintln!("rondine-gcp: WARNING: internal event deliveries are not authenticated (RONDINE_EVENTS_INSECURE=1)");
            EventAuth::InsecureNone
        } else {
            Service::oidc_from_bindings(&platform)
        };
        let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);
        let service = Service::new(Arc::new(app), platform, auth);
        let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await.map_err(|e| format!("cannot listen on port {port}: {e}"))?;
        let stop = rondine_fetch::server::sigterm("rondine-gcp", STOP_LIMIT).map_err(|e| format!("cannot listen for SIGTERM: {e}"))?;
        service.serve_until(listener, stop, STOP_LIMIT).await;
        Ok(())
    });
    if let Err(e) = result {
        eprintln!("rondine-gcp: {e}");
        std::process::exit(1);
    }
    // without waiting for threads that a handler holds
    std::process::exit(0);
}
