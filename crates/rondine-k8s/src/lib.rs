//! # rondine-k8s
//!
//! Kubernetes for rondine. [`run`] is the program in an app's pods, which Knative starts and stops:
//!
//! | rondine | Kubernetes |
//! |---|---|
//! | endpoints, pieces of a fan-out | the Knative Service `web` |
//! | changes, messages, schedules, new files | the Knative Service `work`, from the same image |
//! | documents, queues | a database of the app's own, see `rondine-postgres` |
//! | files | any storage that speaks the protocol of S3, see `rondine-s3` |
//! | secrets | a Secret, as a volume |
//! | long jobs | a Kubernetes Job for each attempt, from the same image, or one with a base of its own |
//!
//! Both stop when nobody needs them. [`dispatcher`] wakes `work`: one program for the whole cluster, from the feature `dispatcher`.
//!
//! With the feature `provision` it installs what all apps of a cluster share: Knative with its gateway, PostgreSQL with
//! CloudNativePG, and a storage for files. At some providers it creates the cluster too. The `rondine cluster` commands use it.

#[cfg(feature = "dispatcher")]
pub mod dispatcher;
pub mod jobs;
pub mod platform;
#[cfg(feature = "provision")]
pub mod provision;
mod server;
pub mod sign;

pub use platform::{K8sPlatform, Settings};
pub use server::{Service, SETTLE};

use rondine::App;
use std::time::Duration;

/// How long requests and handlers may go on after SIGTERM. Kubernetes waits a little longer, see the `timeoutSeconds` of the
/// Knative Services.
pub const STOP_LIMIT: Duration = Duration::from_secs(870);
/// How often a pod tries to reach the database before it gives up, and Kubernetes starts it again.
const TRIES: u32 = 30;

/// The entry point of the image that `rondine up` builds.
pub fn run(app: App) {
    if std::env::var_os(rondine::jobs::JOB_VAR).is_some() {
        return rondine_fetch::job::run(app);
    }
    finish(serve(app))
}

/// Runs the program until its end.
fn finish(program: impl std::future::Future<Output = Result<(), String>>) {
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("rondine-k8s: cannot start the async runtime: {e}");
            std::process::exit(1);
        }
    };
    if let Err(e) = rt.block_on(program) {
        eprintln!("rondine-k8s: {e}");
        std::process::exit(1);
    }
    // without waiting for threads that a handler holds
    std::process::exit(0);
}

async fn serve(app: App) -> Result<(), String> {
    if let Err(errs) = app.validate() {
        return Err(format!("app is invalid: {}", errs.join("; ")));
    }
    let text = |e: rondine::Error| e.message().to_owned();
    let is = |name: &str, value: &str| std::env::var(name).is_ok_and(|v| v == value);
    let platform = K8sPlatform::new(Settings::from_env().map_err(text)?, platform::database().map_err(text)?).with_var_defaults(app.var_descriptors()).watching(&app);
    let service = Service::new(app, platform, is(platform::LEADER_VAR, "1"));
    let stop = rondine_fetch::server::sigterm("rondine-k8s", STOP_LIMIT).map_err(|e| format!("cannot listen for SIGTERM: {e}"))?;
    let mut stop = std::pin::pin!(stop);

    // the port opens when the app can work, and only then does Knative send requests
    let prepare = async {
        for n in 1.. {
            match service.prepare().await {
                Ok(()) => break,
                Err(e) if n == TRIES => return Err(text(e)),
                Err(e) => eprintln!("rondine-k8s: not ready yet: {}", e.message()),
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        Ok(())
    };
    tokio::select! {
        done = prepare => done?,
        () = &mut stop => return Ok(()),
    }
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await.map_err(|e| format!("cannot listen on port {port}: {e}"))?;
    service.serve_until(listener, stop, STOP_LIMIT).await;
    Ok(())
}
