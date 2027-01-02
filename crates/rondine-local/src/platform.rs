use crate::blobs::SqliteBlobStore;
use crate::clock::Clock;
use crate::db::random_bytes;
use crate::docs::SqliteDocStore;
use crate::queue::SqliteQueue;
use rondine::blob::BlobStore;
use rondine::queue::QueueStore;
use rondine::store::DocStore;
use rondine::fan_out::{Outcome, PieceCall};
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::{BoxFuture, Error, Platform, Result, Timestamp};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// The local implementation of [`rondine::Platform`].
pub struct LocalPlatform {
    pub(crate) docs: Arc<SqliteDocStore>,
    pub(crate) blobs: Arc<SqliteBlobStore>,
    pub(crate) queues: Arc<SqliteQueue>,
    pub(crate) jobs: Arc<crate::jobs::LocalJobs>,
    /// Whether the fetch handler plays the email provider (tests).
    pub(crate) emails_as_in: Option<&'static str>,
    pub(crate) outbox: Arc<crate::emails::LocalOutbox>,
    pub(crate) region: String,
    pub(crate) clock: Clock,
    /// Defaults the app declared with `.var_or(..)`.
    pub(crate) var_defaults: HashMap<String, String>,
    /// Variables set directly (tests).
    pub(crate) vars: HashMap<String, String>,
    /// Secrets set directly (tests).
    pub(crate) secrets: HashMap<String, String>,
    /// `{ "NAME": "value" }`, written by `rondine secret set` for local environments.
    pub(crate) secrets_file: Option<PathBuf>,
    /// Answers `ctx.fetch` instead of the network (tests).
    pub(crate) fetch_handler: Option<FetchHandler>,
    pub(crate) pieces: crate::pieces::LocalPieces,
    /// No OpenID Connect service is set up, so the one in [`crate::test_users`] is.
    pub(crate) test_users: bool,
    pub(crate) local_servers: bool,
    /// The name of this app.
    pub(crate) app: String,
    /// Other apps running in this process (tests).
    pub(crate) called_apps: HashMap<String, crate::LocalRuntime>,
    /// Gets the log lines instead of the terminal (tests).
    pub(crate) on_log: Option<LogHandler>,
}

/// Gets the log lines of a runtime: see [`crate::LocalBuilder::on_log`].
pub type LogHandler = Arc<dyn Fn(&rondine::log::Line) + Send + Sync>;

/// Stands in for the network in tests: see [`crate::LocalBuilder::fetch_handler`].
pub type FetchHandler = Arc<dyn Fn(FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> + Send + Sync>;

impl Platform for LocalPlatform {
    fn docs(&self) -> Arc<dyn DocStore> {
        self.docs.clone()
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.blobs.clone()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.queues.clone()
    }
    fn jobs(&self) -> Option<Arc<dyn rondine::jobs::JobRunner>> {
        Some(self.jobs.clone())
    }
    fn outbox(&self) -> Option<Arc<dyn rondine::email::Outbox>> {
        if self.emails_as_in.is_some() {
            return None;
        }
        Some(self.outbox.clone())
    }
    fn email_service(&self) -> Option<&'static str> {
        let smtp = self.var(rondine::email::SMTP_VAR).unwrap_or_default();
        self.emails_as_in.and_then(|cloud| rondine::email::service_of(cloud, &smtp))
    }
    /// There is no way to send one from here: the `fetch_handler` gets a request with its text, and plays the server.
    fn send_by_smtp(&self, server: rondine::email::SmtpServer, _: String, email: rondine::email::Email) -> BoxFuture<'static, Result<String>> {
        let url = format!("{}://{}:{}", if server.tls_first { "smtps" } else { "smtp" }, server.host, server.port);
        let asked = self.fetch_handler.as_ref().map(|h| {
            let (method, body) = (rondine::http::Method::POST, email.text.unwrap_or_default().into());
            h(FetchRequest { method, url, headers: Default::default(), body, timeout: std::time::Duration::from_secs(20), follow_redirects: false, service: None, confidential: true, public_only: false })
        });
        Box::pin(async move {
            let res = asked.ok_or_else(|| Error::internal("a local target never sends an email"))?.await?;
            if res.status.is_success() { Ok("<1@smtp>".into()) } else { Err(Error::invalid(format!("the mail server refuses the email (code {})", res.status.as_u16()))) }
        })
    }
    fn region(&self) -> &str {
        &self.region
    }
    fn target(&self) -> &str {
        "local"
    }
    fn now(&self) -> Timestamp {
        self.clock.now()
    }
    fn random_u128(&self) -> u128 {
        u128::from_le_bytes(random_bytes::<16>())
    }
    fn log(&self, line: &rondine::log::Line) {
        match &self.on_log {
            Some(f) => f(line),
            None => println!("{}", line.text()),
        }
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn pause(&self, d: Duration) -> BoxFuture<'static, ()> {
        match self.clock {
            Clock::System => self.sleep(d),
            Clock::Manual(_) => Box::pin(tokio::task::yield_now()),
        }
    }
    fn allows_localhost(&self) -> bool {
        self.local_servers
    }
    fn var(&self, name: &str) -> Option<String> {
        self.vars
            .get(name)
            .cloned()
            .or_else(|| std::env::var(name).ok())
            .or_else(|| self.var_defaults.get(name).cloned())
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if let Some(v) = self.secrets.get(name) {
                return Ok(v.clone());
            }
            if self.test_users && name == crate::test_users::SECRET.0 {
                return Ok(crate::test_users::SECRET.1.to_owned());
            }
            // read on every call so `rondine secret set` applies without a restart
            if let Some(path) = &self.secrets_file {
                if let Ok(text) = std::fs::read_to_string(path) {
                    let map: HashMap<String, String> = serde_json::from_str(&text)
                        .map_err(|e| Error::internal(format!("{} is not a JSON object of strings: {e}", path.display())))?;
                    if let Some(v) = map.get(name) {
                        return Ok(v.clone());
                    }
                }
            }
            // the same for everyone, so that local data stays readable in every region and after a restart
            if rondine::encrypted::is_key_name(name) {
                use sha2::Digest;
                return Ok(rondine::encrypted::key_text(sha2::Sha256::digest(format!("only for development: {name}")).into()));
            }
            Err(Error::internal(format!("secret `{name}` is not set; run `rondine secret set <env> {name}`")))
        })
    }
    fn authorize(&self, service: &str, mut req: FetchRequest) -> BoxFuture<'static, Result<FetchRequest>> {
        let done = if service == rondine::hosted::FAKE {
            // `rondine-models` answers itself, and only wants to know whether it may
            Ok(req)
        } else if self.fetch_handler.is_some() {
            req.url = format!("https://{service}.test{}", req.url);
            Ok(req)
        } else {
            Err(Error::internal(format!("`{service}` only works in its own cloud; choose another model for the local environment")))
        };
        Box::pin(async move { done })
    }
    fn fetch(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        if let Some(answer) = self.test_users.then(|| crate::test_users::answer(&req, self.clock.now())).flatten() {
            return Box::pin(async move { Ok(answer) });
        }
        match &self.fetch_handler {
            Some(h) => match req.check_address() {
                Ok(()) => h(req),
                Err(e) => Box::pin(async move { Err(e) }),
            },
            None => rondine_fetch::fetch(req),
        }
    }
    fn fetch_stream(&self, req: FetchRequest) -> BoxFuture<'static, Result<rondine::fetch::FetchStream>> {
        match &self.fetch_handler {
            Some(h) => {
                let answer = req.check_address().map(|()| h(req));
                Box::pin(async move { Ok(answer?.await?.into()) })
            }
            None => rondine_fetch::fetch_stream(req),
        }
    }
    fn run_piece(&self, call: PieceCall) -> BoxFuture<'static, Outcome> {
        self.pieces.run(call)
    }
    fn call(&self, address: &str, mut req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        // another app of `rondine start`, which learns that this one is an app too
        if address.starts_with("http://") {
            req.url = format!("{}{}", address.trim_end_matches('/'), req.url);
            let proof = crate::test_users::prove_app(&self.app, self.clock.now());
            return match proof.parse() {
                Ok(value) => {
                    req.headers.insert(crate::test_users::APP_HEADER, value);
                    self.fetch(req)
                }
                Err(_) => Box::pin(async { Err(Error::internal("malformed proof of the app")) }),
            };
        }
        let app = address.strip_prefix("test:").and_then(|name| self.called_apps.get(name)).cloned();
        let address = address.to_owned();
        Box::pin(async move {
            let app = app.ok_or_else(|| Error::internal(format!("unknown address `{address}`")))?;
            let mut raw = rondine::http::RawRequest::new(req.method, &req.url).with_body(req.body);
            raw.headers = req.headers;
            raw.set_from_app();
            let res = app.call(raw).await;
            let (status, headers) = (res.status, res.headers);
            Ok(FetchResponse { status, headers, body: res.body.collect().await? })
        })
    }
}
