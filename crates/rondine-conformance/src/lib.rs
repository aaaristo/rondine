//! # rondine-conformance
//!
//! The behavior every adapter must show. An adapter's test suite implements
//! [`Harness`] and calls [`run`]; a feature joins the rondine core only when
//! this suite passes on every adapter.
//!
//! The suite brings its own [`app`] (entities, a bucket, a queue consumer, a change
//! handler, a schedule, a variable and a secret). Handlers record what they saw in the
//! `rn-seen` table, so every check goes through the portable API only.
//!
//! Harnesses must provide the secrets in [`SECRETS`], and allow the
//! website [`ALLOWED_ORIGIN`] by setting [`rondine::cors::ALLOWED_ORIGINS_VAR`] to it. If they have an HTTP client, they
//! also need a server that answers with [`outside`], and [`rondine::sign_in::SIGN_IN_VAR`] set to [`sign_in_setting`].

mod blobs;
mod changes;
mod docs;
mod encrypted;
mod fan_out;
mod fixtures;
mod http;
mod jobs;
mod mcp;
mod platform;
mod queues;
mod replication;
mod sign_in;
mod workflows;

use async_trait::async_trait;
use blobs::*;
use changes::*;
use docs::*;
use encrypted::*;
use fan_out::*;
use fixtures::{arrived, item_changed, login_changed, ping, rn_child, rn_events, rn_flow, rn_hello, rn_piece, yearly};
pub use fixtures::{Bank, Files, Item, Login, OtherFiles, Ping, Seen};
pub use http::check_http;
use http::http_streaming;
use jobs::*;
use platform::*;
use queues::*;
use replication::*;
use rondine::app::Cloud;
use rondine::prelude::*;
use rondine::ErrorKind;
use mcp::{mcp_server, rn_note, rn_private_note};
use rondine_jobs::prelude::*;
use rondine_mcp::AppMcpServer;
use rondine_workflows::prelude::*;
pub use sign_in::{outside, sign_in_setting};
use sign_in::{on_behalf_of, rn_issuer, rn_on_behalf, rn_user, rn_visitor, sign_in};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use workflows::*;

/// What the suite needs from an adapter, beyond [`Ctx`].
#[async_trait]
pub trait Harness: Send + Sync {
    fn ctx(&self) -> Ctx;
    /// The cloud whose defaults of variables apply; `None` for an adapter that is for none.
    fn cloud(&self) -> Option<Cloud> {
        None
    }
    /// Delivers pending changes and ready queue messages until nothing is left.
    async fn drain(&self) -> Result<()>;
    /// Runs a schedule now.
    async fn tick(&self, schedule: &str) -> Result<()>;
    /// Moves time forward. Return `false` if the adapter cannot; time-based checks are then skipped.
    fn advance(&self, d: Duration) -> bool;
    /// Tells the app about a new file the way its cloud does, for emulators that don't. Called right after the
    /// file was written; the message goes to the queue [`rondine::arrivals::QUEUE`].
    async fn uploaded(&self, _bucket: &str, _key: &str, _size: u64) -> Result<()> {
        Ok(())
    }
    /// A URL that answers `GET` with the JSON `{"greeting": "hello"}` (such as the app's own
    /// `/rn/hello` on the harness's server), for the outbound HTTP check. `None` skips it.
    fn fetch_url(&self) -> Option<String> {
        None
    }
    /// Sends `req` through the adapter's real HTTP path (its server, or the platform's front end)
    /// and records when each body chunk arrived. `None` if the harness has no HTTP client; the
    /// HTTP checks are then skipped. [`trace`] does the recording for in-process harnesses.
    async fn http(&self, _req: RawRequest) -> Option<Result<HttpTrace>> {
        None
    }
}

/// An HTTP response as a client saw it: each body chunk with the time it arrived, measured
/// from when the request was sent.
#[derive(Debug)]
pub struct HttpTrace {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub chunks: Vec<(Duration, Bytes)>,
}

impl HttpTrace {
    pub fn body(&self) -> Vec<u8> {
        self.chunks.iter().flat_map(|(_, c)| c.iter().copied()).collect()
    }
    /// When the chunk holding byte `needle` first arrived.
    fn arrival_of(&self, needle: &str) -> Option<Duration> {
        let mut seen = Vec::new();
        for (at, chunk) in &self.chunks {
            seen.extend_from_slice(chunk);
            if String::from_utf8_lossy(&seen).contains(needle) {
                return Some(*at);
            }
        }
        None
    }
}

/// Records an in-process response: polls its body and notes when each chunk arrives.
pub async fn trace(started: std::time::Instant, res: RawResponse) -> Result<HttpTrace> {
    let RawResponse { status, headers, body, .. } = res;
    let mut stream = body.into_stream();
    let mut chunks = Vec::new();
    while let Some(chunk) = stream.next().await {
        chunks.push((started.elapsed(), chunk?));
    }
    Ok(HttpTrace { status, headers, chunks })
}

// ----------------------------------------------------------------- the test app

/// Pause between the events of `/rn/events`.
pub const STREAM_GAP: Duration = Duration::from_millis(500);

pub const SECRET_NAME: &str = "RN_TOKEN";
pub const SECRET_VALUE: &str = "conformance-token";
/// Every secret with its value: [`SECRET_NAME`], and the key of the encrypted fields, which
/// `rondine up` creates for a real app.
pub const SECRETS: [(&str, &str); 2] = [(SECRET_NAME, SECRET_VALUE), ("RONDINE_ENCRYPTION_KEY", "cm9uZGluZS1jb25mb3JtYW5jZS1rZXktMzItYnl0ZXM=")];
/// The website harnesses allow (CORS).
pub const ALLOWED_ORIGIN: &str = "https://conformance.example.com";

/// The app every adapter runs for the suite.
pub fn app() -> App {
    App::new("conformance")
        .var_or("RN_GREETING", "hello")
        .var_or("RN_CLOUD", "none")
        .var_on(Cloud::Aws, "RN_CLOUD", "aws")
        .var_on(Cloud::Azure, "RN_CLOUD", "azure")
        .var_on(Cloud::Gcp, "RN_CLOUD", "gcp")
        .var_on(Cloud::Cloudflare, "RN_CLOUD", "cloudflare")
        .var_on(Cloud::K8s, "RN_CLOUD", "k8s")
        .secret(SECRET_NAME)
        .endpoints(endpoints![rn_events, rn_hello, rn_user, rn_visitor, rn_issuer, rn_on_behalf, rn_private_note, rn_note])
        .mcp_server(mcp::PATH)
        .tables(tables![Item, Seen, Bank, Login])
        .bucket::<Files>()
        .bucket::<OtherFiles>()
        .on_change(item_changed)
        .on_change(login_changed)
        .on_message(ping)
        .on_upload(arrived)
        .schedule(yearly)
        .piece(rn_piece)
        .workflows(workflows![rn_flow, rn_child])
        .jobs(rondine_jobs::jobs![rn_job, rn_talk])
}

// -------------------------------------------------------------------- the suite

type Check = fn(Arc<dyn Harness>) -> futures::future::BoxFuture<'static, std::result::Result<Outcome, String>>;

/// A check either passes or is skipped because the adapter lacks a test hook.
pub enum Outcome {
    Passed,
    Skipped(&'static str),
}

macro_rules! ensure {
    ($cond:expr, $($msg:tt)+) => {
        if !$cond {
            return Err(format!($($msg)+));
        }
    };
}
pub(crate) use ensure;

fn kind<T: std::fmt::Debug>(r: Result<T>, expected: ErrorKind) -> std::result::Result<(), String> {
    match r {
        Err(e) if e.kind() == expected => Ok(()),
        other => Err(format!("expected {expected:?}, got {other:?}")),
    }
}

fn e2s(e: Error) -> String {
    e.to_string()
}

macro_rules! checks {
    ($($name:ident),* $(,)?) => {
        const CHECKS: &[(&str, Check)] = &[$((stringify!($name), |h| Box::pin($name(h)))),*];
    };
}

checks![
    docs_crud,
    docs_conditional_writes,
    docs_update,
    docs_query_partition,
    docs_query_index,
    docs_batch,
    docs_batch_limits,
    docs_batch_patch,
    docs_transfers,
    docs_kinds,
    docs_encrypted,
    docs_ttl,
    docs_limits,
    blobs_basic,
    queue_delivery,
    queue_retry,
    queue_limits,
    change_feed,
    change_trace,
    replication_apply,
    schedule_tick,
    config_and_secrets,
    http_streaming,
    docs_patch,
    docs_patch_concurrent,
    docs_get_many,
    blobs_range,
    blobs_upload,
    blobs_writer,
    blobs_on_upload,
    fetch_outbound,
    docs_versions_monotonic,
    workflows,
    jobs,
    fan_out,
    sign_in,
    on_behalf_of,
    mcp_server,
];

/// Results of a suite run.
#[derive(Debug, Default)]
pub struct Report {
    pub passed: Vec<&'static str>,
    pub skipped: Vec<(&'static str, &'static str)>,
    pub failed: Vec<(&'static str, String)>,
}

impl Report {
    /// Panics with every failure listed.
    pub fn assert_all_passed(&self) {
        for (name, why) in &self.skipped {
            eprintln!("conformance: skipped {name}: {why}");
        }
        if !self.failed.is_empty() {
            let list: Vec<String> = self.failed.iter().map(|(n, e)| format!("  - {n}: {e}")).collect();
            panic!("{} of {} conformance checks failed:\n{}", self.failed.len(), self.passed.len() + self.skipped.len() + self.failed.len(), list.join("\n"));
        }
    }
}

/// Runs every check, each against a fresh harness built by `make` from [`app`].
pub async fn run<H, F, Fut>(make: F) -> Report
where
    H: Harness + 'static,
    F: Fn(App) -> Fut,
    Fut: Future<Output = H>,
{
    run_only("", make).await
}

/// Runs the checks whose names start with `prefix`, such as `blobs_`: for a part that several adapters share.
pub async fn run_only<H, F, Fut>(prefix: &str, make: F) -> Report
where
    H: Harness + 'static,
    F: Fn(App) -> Fut,
    Fut: Future<Output = H>,
{
    let mut report = Report::default();
    for (name, check) in CHECKS.iter().filter(|(name, _)| name.starts_with(prefix)) {
        let h: Arc<dyn Harness> = Arc::new(make(app()).await);
        match check(h).await {
            Ok(Outcome::Passed) => report.passed.push(name),
            Ok(Outcome::Skipped(why)) => report.skipped.push((name, why)),
            Err(e) => report.failed.push((name, e)),
        }
    }
    report
}

type R = std::result::Result<Outcome, String>;
