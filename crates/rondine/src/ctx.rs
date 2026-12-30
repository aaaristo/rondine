use crate::blob::{BlobStore, Bucket, BucketHandle};
use crate::encrypted::Seal;
use crate::entity::Entity;
use crate::fetch::{Fetch, FetchRequest, FetchResponse, FetchStream};
use crate::http::Method;
use crate::error::{Error, Result};
use crate::id::Ulid;
use crate::limits::{MAX_MESSAGE_BYTES, MAX_MESSAGE_DELAY};
use crate::log::{Level, Trace};
use crate::otel::Otel;
use crate::queue::{Message, QueueStore};
use crate::store::DocStore;
use crate::table::Table;
use crate::time::Timestamp;
use crate::watch::{Hide, Watch};
use crate::BoxFuture;
use std::sync::Arc;
use std::time::Duration;

/// What an adapter provides. Implemented by `rondine-local`, `rondine-aws`, ...
pub trait Platform: Send + Sync + 'static {
    fn docs(&self) -> Arc<dyn DocStore>;
    fn blobs(&self) -> Arc<dyn BlobStore>;
    fn queues(&self) -> Arc<dyn QueueStore>;
    /// What runs the containers of jobs, if this target can.
    fn jobs(&self) -> Option<Arc<dyn crate::jobs::JobRunner>> {
        None
    }
    /// Region name, used as the origin of writes for replication.
    fn region(&self) -> &str;
    /// Target name from the topology (`aws-eu`, `local`, ...).
    fn target(&self) -> &str;
    fn now(&self) -> Timestamp;
    fn random_u128(&self) -> u128;
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()>;
    /// Writes a log line where this target keeps them. The core has already checked the level.
    fn log(&self, line: &crate::log::Line) {
        println!("{}", line.json());
    }
    /// Configuration value for the target (defaults declared by the app applied).
    fn var(&self, name: &str) -> Option<String>;
    /// A secret's value from the target's secret store. `Internal` if it is not configured
    /// (a misconfiguration, so clients see a generic 500 and the details go to the logs).
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>>;
    /// Sends an outbound HTTP request (see [`crate::fetch`]). The core has already checked the
    /// URL, timeout and body size; adapters apply the timeout and follow redirects. Network
    /// failures and timeouts are `Unavailable`.
    fn fetch(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>>;
    /// The same, but returns when the answer starts. The core applies the timeouts and limits to it;
    /// `req.timeout` is the longest pause, not the time for all of it. Dropping the body ends the request.
    fn fetch_stream(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchStream>> {
        let sent = self.fetch(req);
        Box::pin(async move { Ok(sent.await?.into()) })
    }
    /// Completes a request to a service of the target's own cloud (see [`crate::hosted`]): `req.url` is only
    /// the path; the adapter adds the address and what proves the app's identity.
    fn authorize(&self, service: &str, _req: FetchRequest) -> BoxFuture<'static, Result<FetchRequest>> {
        let e = Error::internal(format!("this target has no `{service}`"));
        Box::pin(async move { Err(e) })
    }
    /// Calls another app with the cloud's own identity (see [`crate::calls`]). `address` is what this
    /// adapter's provisioner wrote; `req.url` is only the path and query. Must not repeat the
    /// request by itself. Failing to reach the app is `Unavailable`.
    fn call(&self, address: &str, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        let e = Error::internal(format!("this platform cannot call `{address}` ({})", req.url));
        Box::pin(async move { Err(e) })
    }
}

/// The handle every handler receives: tables, buckets, queues, time and config.
#[derive(Clone)]
pub struct Ctx {
    platform: Arc<dyn Platform>,
    trace: Trace,
    /// What caused this work, if it is known.
    pub(crate) parent: Option<Trace>,
    pub(crate) otel: Option<Arc<Otel>>,
    pub(crate) watch: Option<Watch>,
}

impl Ctx {
    pub fn new(platform: Arc<dyn Platform>) -> Self {
        let trace = Trace::new(platform.random_u128());
        Ctx { platform, trace, parent: None, otel: None, watch: None }
    }

    /// The same, for one piece of work: in the trace it came with, or in a new one.
    pub(crate) fn for_work(&self, parent: Option<Trace>, otel: Option<Arc<Otel>>) -> Self {
        let random = self.platform.random_u128();
        Ctx { platform: self.platform.clone(), trace: parent.map_or_else(|| Trace::new(random), |t| t.child(random)), parent, otel, watch: None }
    }

    /// Notices everything this work does: for telemetry, and with `lines` for the log. `hide` adds the
    /// contents to the log.
    pub(crate) fn watched(self, lines: bool, hide: Option<Hide>) -> Self {
        let watch = Watch::new(self.platform, self.trace, self.otel.clone(), lines, hide.map(Arc::new));
        Ctx { platform: watch.clone().platform(), watch: Some(watch), ..self }
    }

    /// The trace this work belongs to; see [`mod@crate::log`].
    pub fn trace(&self) -> Trace {
        self.trace
    }

    /// Whether lines of this level are written.
    pub fn logs(&self, level: Level) -> bool {
        level >= crate::watch::lowest(&*self.platform)
    }

    #[doc(hidden)]
    pub fn write(&self, line: crate::log::Line) {
        if let Some(o) = &self.otel {
            o.line(self.trace, &line);
        }
        self.platform.log(&line);
    }

    /// Typed access to the table of `T`.
    pub fn table<T: Entity>(&self) -> Table<T> {
        Table::new(Seal::new(self.platform.clone(), T::ENCRYPTED).over(self.platform.docs()), Some(self.trace.traceparent()))
    }

    /// Typed access to bucket `B`.
    pub fn bucket<B: Bucket>(&self) -> BucketHandle<B> {
        BucketHandle::new(self.platform.blobs())
    }

    /// Sends a message to the queue its type declares.
    pub async fn send<M: Message>(&self, message: M) -> Result<()> {
        self.send_delayed(message, Duration::ZERO).await
    }

    /// Sends a message that becomes visible after `delay` (at most 15 minutes).
    pub async fn send_delayed<M: Message>(&self, message: M, delay: Duration) -> Result<()> {
        if delay > MAX_MESSAGE_DELAY {
            return Err(Error::limit_exceeded("message delay is longer than the portable 15 minutes"));
        }
        let body = serde_json::to_vec(&message)?;
        if body.len() > MAX_MESSAGE_BYTES {
            return Err(Error::limit_exceeded(format!(
                "{}: message is {} bytes, the portable limit is {MAX_MESSAGE_BYTES}",
                M::QUEUE,
                body.len()
            )));
        }
        let body = crate::log::into_message(self.trace, body);
        self.platform.queues().send(M::QUEUE, body.into(), delay).await
    }

    pub fn now(&self) -> Timestamp {
        self.platform.now()
    }

    /// A new ULID based on [`Ctx::now`].
    pub fn ulid(&self) -> Ulid {
        Ulid::from_parts(self.now().as_millis().max(0) as u64, self.platform.random_u128())
    }

    pub fn region(&self) -> &str {
        self.platform.region()
    }

    pub fn target(&self) -> &str {
        self.platform.target()
    }

    pub async fn sleep(&self, d: Duration) {
        self.platform.sleep(d).await
    }

    /// A configuration variable the app declared with `.var(..)` or `.var_or(..)`.
    pub fn var(&self, name: &str) -> Option<String> {
        self.platform.var(name)
    }

    /// A secret the app declared with `.secret(..)`, from the target's secret store
    /// (AWS Secrets Manager, Azure Key Vault, GCP Secret Manager, ...). Adapters cache values briefly.
    pub async fn secret(&self, name: &str) -> Result<String> {
        self.platform.secret(name).await
    }

    /// An outbound HTTP request that works on every target: build it, then `.await` it.
    /// See [`crate::fetch`].
    pub fn fetch(&self, method: Method, url: impl Into<String>) -> Fetch {
        Fetch::new(self.platform.clone(), method, url)
    }

    /// Another Rondine app that this one declared with [`App::calls`](crate::App::calls): see
    /// [`crate::calls`].
    pub fn app(&self, name: &str) -> crate::calls::OtherApp {
        crate::calls::OtherApp::new(self, name)
    }

    pub fn platform(&self) -> &Arc<dyn Platform> {
        &self.platform
    }
}
