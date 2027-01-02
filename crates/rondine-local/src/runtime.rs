use crate::blobs::{Presigner, SqliteBlobStore};
use crate::clock::Clock;
use crate::db::{self, lock, random_bytes, sql, Db};
use crate::docs::SqliteDocStore;
use crate::pieces::{Fate, PieceStart};
use crate::platform::LocalPlatform;
use crate::queue::SqliteQueue;
use rondine::cors::Cors;
use rondine::app::{Manifest, ScheduleDef};
use rondine::change::RawChange;
use rondine::entity::Meta;
use rondine::http::{ApiError, IntoResponse, RawRequest, RawResponse, StatusCode};
use rondine::mailbox::{self, Checks, MailboxInfo};
use rondine::queue::{QueueStore, RawMessage};
use rondine::schedule::{RunPolicy, Tick};
use rondine::sign_in::SIGN_IN_VAR;
use rondine::entity::Replicate;
use rondine::store::{ReplicatedWrite, StoredDoc};
use rondine::http::Method;
use rondine::blob::BlobStore;
use rondine::entity::IndexKey;
use rondine::{App, Ctx, Error, Result, Timestamp};
use rondine_fetch::server::Stop;
use futures::stream::{FuturesUnordered, StreamExt};
use rusqlite::{params, OptionalExtension};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use bytes::Bytes;

/// Change deliveries attempted before a change is set aside in `failed_changes`.
const MAX_CHANGE_ATTEMPTS: u32 = 5;
/// Attempts at one run of a schedule, as on AWS and Google Cloud.
const MAX_TICK_ATTEMPTS: u32 = 4;
/// The pause after the first failed attempt; each further one is twice as long.
const TICK_PAUSE: Duration = Duration::from_secs(10);
/// How long a run stays reserved after its process has died. A living process renews it.
const TICK_LEASE: Duration = Duration::from_secs(60);
/// Messages the background loop handles at the same time.
const MESSAGES_AT_ONCE: usize = 16;
/// ID, queue, body and earlier attempts.
type Ready = (String, String, Vec<u8>, u32);

/// Another local region to replicate with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peer {
    pub region: String,
    /// Base URL, e.g. `http://127.0.0.1:8701`.
    pub url: String,
}

/// Builds a [`LocalRuntime`].
pub struct LocalBuilder {
    app: App,
    data_dir: Option<PathBuf>,
    region: String,
    clock: Clock,
    leader: bool,
    peers: Vec<Peer>,
    token: Option<String>,
    chaos: bool,
    secrets: HashMap<String, String>,
    secrets_file: Option<PathBuf>,
    vars: HashMap<String, String>,
    fetch_handler: Option<crate::platform::FetchHandler>,
    fetch_handlers_at: Vec<(String, crate::platform::FetchHandler)>,
    local_servers: bool,
    emails_as_in: Option<&'static str>,
    called_apps: HashMap<String, LocalRuntime>,
    on_log: Option<crate::platform::LogHandler>,
    on_piece: Option<crate::pieces::OnPiece>,
    pieces_at_once: usize,
}

impl LocalBuilder {
    /// Answers `ctx.app(name)` with an app running in this process (tests).
    pub fn called_app(mut self, name: impl Into<String>, app: LocalRuntime) -> Self {
        self.called_apps.insert(name.into(), app);
        self
    }
    /// Sets a configuration variable directly (tests); it wins over the process environment.
    pub fn var(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.vars.insert(name.into(), value.into());
        self
    }
    /// Answers `ctx.fetch` with `handler` instead of the network, so tests need no outside
    /// services: `.fetch_handler(|req| async move { Ok(FetchResponse { .. }) })`.
    pub fn fetch_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(rondine::fetch::FetchRequest) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<rondine::fetch::FetchResponse>> + Send + 'static,
    {
        self.fetch_handler = Some(Arc::new(move |req| Box::pin(handler(req))));
        self
    }
    /// Lets users add MCP servers on this computer, which is refused otherwise: what `local::target().allow_local_servers()` does for
    /// `rondine start`.
    pub fn allow_local_servers(mut self, allow: bool) -> Self {
        self.local_servers = allow;
        self
    }
    /// Like [`fetch_handler`](Self::fetch_handler), only for addresses that begin with `address`, such as `https://api.acme.com/`. So a test can
    /// play several services: a model, an MCP server and a webhook, for example. The longest address that fits wins, then
    /// `fetch_handler` answers. Without one, other requests fail: with a handler, a test never reaches the network.
    pub fn fetch_handler_at<F, Fut>(mut self, address: impl Into<String>, handler: F) -> Self
    where
        F: Fn(rondine::fetch::FetchRequest) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<rondine::fetch::FetchResponse>> + Send + 'static,
    {
        self.fetch_handlers_at.push((address.into(), Arc::new(move |req| Box::pin(handler(req)))));
        self
    }
    /// Gives emails to a provider, as in the cloud, instead of keeping them: to try what the
    /// app does when a provider refuses one. Needs a [`fetch_handler`](Self::fetch_handler), which plays the provider;
    /// there is no way to send an email from here. `cloud` is the one that the target pretends to be in, such as `aws`: it
    /// decides who sends (tests).
    pub fn emails_to_fetch_handler(mut self, cloud: &'static str) -> Self {
        self.emails_as_in = Some(cloud);
        self
    }
    /// Decides what happens to each piece of a fan-out that is about to start: it can fail, be refused as by a busy
    /// cloud, or start late (tests).
    pub fn on_piece(mut self, f: impl Fn(&PieceStart) -> Fate + Send + Sync + 'static) -> Self {
        self.on_piece = Some(Arc::new(f));
        self
    }
    /// The most pieces that run at once in the whole app; more are refused, as by a cloud that allows only so many
    /// functions (tests).
    pub fn pieces_at_once(mut self, n: usize) -> Self {
        self.pieces_at_once = n;
        self
    }
    /// Hands log lines to `f` instead of printing them (tests).
    pub fn on_log(mut self, f: impl Fn(&rondine::log::Line) + Send + Sync + 'static) -> Self {
        self.on_log = Some(Arc::new(f));
        self
    }
    /// Sets a secret directly (tests).
    pub fn secret(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.secrets.insert(name.into(), value.into());
        self
    }
    /// Reads secrets from a JSON file of `{ "NAME": "value" }`, on every access.
    pub fn secrets_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.secrets_file = Some(path.into());
        self
    }
    /// Keep everything in memory (the default).
    pub fn in_memory(mut self) -> Self {
        self.data_dir = None;
        self
    }
    /// Persist to `dir/db.sqlite` and `dir/blobs/`.
    pub fn data_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.data_dir = Some(dir.into());
        self
    }
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.region = region.into();
        self
    }
    /// Use a manual clock starting at `start`; move it with [`LocalRuntime::advance`]. Pauses before something is tried again take no time
    /// then, such as those of `rondine-models` and `rondine-mcp`.
    pub fn manual_clock(mut self, start: Timestamp) -> Self {
        self.clock = Clock::manual(start);
        self
    }
    /// Whether `run = once_globally` schedules fire here (default true).
    pub fn leader(mut self, leader: bool) -> Self {
        self.leader = leader;
        self
    }
    /// Regions to replicate documents and blobs with (both ways once every region lists the others).
    pub fn peers(mut self, peers: Vec<Peer>) -> Self {
        self.peers = peers;
        self
    }
    /// Shared secret that peers present on the replication endpoints.
    pub fn replication_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }
    /// Duplicate and delayed deliveries plus replication lag, to surface handlers that aren't idempotent.
    pub fn chaos(mut self, chaos: bool) -> Self {
        self.chaos = chaos;
        self
    }

    pub fn build(mut self) -> Result<LocalRuntime> {
        if !self.called_apps.is_empty() {
            let addresses: HashMap<&String, String> = self.called_apps.keys().map(|n| (n, format!("test:{n}"))).collect();
            let json = serde_json::to_string(&addresses).map_err(|e| Error::internal(e.to_string()))?;
            self.vars.insert(rondine::calls::CALLS_VAR.to_owned(), json);
        }
        if !self.fetch_handlers_at.is_empty() {
            let (mut at, rest) = (std::mem::take(&mut self.fetch_handlers_at), self.fetch_handler.take());
            at.sort_by_key(|(address, _)| std::cmp::Reverse(address.len()));
            self.fetch_handler = Some(Arc::new(move |req| match at.iter().find(|(a, _)| req.url.starts_with(a)).map(|(_, h)| h).or(rest.as_ref()) {
                Some(h) => h(req),
                None => {
                    let e = Error::internal(format!("the test has no fetch handler for {}", req.url));
                    Box::pin(async move { Err(e) })
                }
            }));
        }
        if self.emails_as_in.is_some() && self.fetch_handler.is_none() {
            return Err(Error::invalid("`emails_to_fetch_handler` needs a `fetch_handler`, because a local target never sends an email"));
        }
        self.app
            .validate()
            .map_err(|errs| Error::invalid(format!("app `{}` is invalid:\n  - {}", self.app.name(), errs.join("\n  - "))))?;
        let db = db::open(self.data_dir.as_ref().map(|d| d.join("db.sqlite")).as_deref())?;
        let secret = load_or_create_secret(&db)?;
        let docs = Arc::new(SqliteDocStore::new(db.clone(), self.clock.clone(), self.region.clone()));
        let blobs = Arc::new(SqliteBlobStore::new(
            db.clone(),
            self.data_dir.as_ref().map(|d| d.join("blobs")),
            self.clock.clone(),
            Presigner::new(secret, "http://127.0.0.1:8700".to_owned()),
            self.app.upload_handlers().to_vec(),
        ));
        let queues = Arc::new(SqliteQueue::new(db.clone(), self.clock.clone()));
        let var_defaults = self
            .app
            .var_descriptors()
            .iter()
            .filter_map(|v| v.default.map(|d| (v.name.to_owned(), d.to_owned())))
            .collect();
        let test_users = !self.vars.contains_key(SIGN_IN_VAR) && std::env::var_os(SIGN_IN_VAR).is_none();
        if test_users {
            let manifest = self.app.manifest();
            // another app's audience is its name, also if this one calls it something else
            let declared = manifest.calls.iter().map(|n| ((*n).to_owned(), (*n).to_owned())).collect::<Vec<_>>();
            let calls = declared.into_iter().chain(self.called_apps.iter().map(|(n, rt)| (n.clone(), rt.app().name().to_owned())));
            let config = serde_json::to_string(&crate::test_users::config(self.app.name(), calls, &manifest.mcp)).map_err(|e| Error::internal(e.to_string()))?;
            self.vars.insert(SIGN_IN_VAR.to_owned(), config);
        }
        let jobs = Arc::new(crate::jobs::LocalJobs {
            defs: self.app.job_defs().to_vec(),
            blobs: blobs.clone(),
            clock: self.clock.clone(),
            fetch_handler: self.fetch_handler.clone(),
            on_log: self.on_log.clone(),
            containers: Default::default(),
        });
        let platform = Arc::new_cyclic(|me| LocalPlatform {
            pieces: crate::pieces::LocalPieces::new(self.app.clone(), me.clone(), self.pieces_at_once, self.on_piece),
            jobs,
            docs,
            blobs,
            queues,
            emails_as_in: self.emails_as_in,
            outbox: Arc::new(crate::emails::LocalOutbox { db: db.clone(), clock: self.clock.clone() }),
            region: self.region,
            clock: self.clock,
            var_defaults,
            vars: self.vars,
            secrets: self.secrets,
            secrets_file: self.secrets_file,
            fetch_handler: self.fetch_handler,
            local_servers: self.local_servers,
            app: self.app.name().to_owned(),
            called_apps: self.called_apps,
            on_log: self.on_log,
            test_users,
        });
        let ctx = Ctx::new(platform.clone());
        Ok(LocalRuntime {
            inner: Arc::new(Inner {
                app: self.app,
                ctx,
                platform,
                db,
                change_failures: Mutex::new(HashMap::new()),
                schedules_at_work: Mutex::new(HashSet::new()),
                leader: self.leader,
                peers: self.peers,
                token: self.token,
                chaos: self.chaos,
            }),
        })
    }
}

fn load_or_create_secret(db: &Db) -> Result<Vec<u8>> {
    let conn = lock(db);
    let existing: Option<Vec<u8>> = conn
        .query_row("SELECT v FROM settings WHERE k = 'presign_secret'", [], |r| r.get(0))
        .optional()
        .map_err(sql)?;
    if let Some(s) = existing {
        return Ok(s);
    }
    let s = random_bytes::<32>().to_vec();
    conn.execute("INSERT INTO settings (k, v) VALUES ('presign_secret', ?1)", params![s]).map_err(sql)?;
    Ok(s)
}

struct Inner {
    app: App,
    ctx: Ctx,
    platform: Arc<LocalPlatform>,
    db: Db,
    change_failures: Mutex<HashMap<i64, u32>>,
    /// The schedules that work in this process at the moment.
    schedules_at_work: Mutex<HashSet<&'static str>>,
    leader: bool,
    peers: Vec<Peer>,
    token: Option<String>,
    chaos: bool,
}

/// True with probability `p`.
fn chance(p: f64) -> bool {
    (u32::from_le_bytes(random_bytes::<4>()) as f64 / u32::MAX as f64) < p
}

fn random_ms(max: u64) -> u64 {
    u64::from_le_bytes(random_bytes::<8>()) % max.max(1)
}

/// One attempt at a run of a schedule. While it exists, this process doesn't start the schedule again.
struct TickRun {
    name: &'static str,
    due: Timestamp,
    attempt: u32,
    inner: Arc<Inner>,
}

impl Drop for TickRun {
    fn drop(&mut self) {
        self.inner.schedules_at_work.lock().unwrap_or_else(|p| p.into_inner()).remove(self.name);
    }
}

/// What a [`LocalRuntime::drain`] call delivered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DrainReport {
    pub changes: usize,
    pub messages: usize,
}

/// A message that exhausted its attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetter {
    pub id: String,
    pub queue: String,
    pub body: Vec<u8>,
    pub attempts: u32,
    pub error: String,
}

/// Runs an [`App`] in this process: HTTP calls, change feed, queues and schedules.
#[derive(Clone)]
pub struct LocalRuntime {
    inner: Arc<Inner>,
}

impl LocalRuntime {
    pub fn builder(app: App) -> LocalBuilder {
        LocalBuilder {
            app,
            data_dir: None,
            region: "local".to_owned(),
            clock: Clock::System,
            leader: true,
            peers: Vec::new(),
            token: None,
            chaos: false,
            secrets: HashMap::new(),
            secrets_file: None,
            vars: HashMap::new(),
            fetch_handler: None,
            fetch_handlers_at: Vec::new(),
            local_servers: false,
            emails_as_in: None,
            called_apps: HashMap::new(),
            on_log: None,
            on_piece: None,
            pieces_at_once: usize::MAX,
        }
    }

    /// An in-memory runtime with the system clock.
    pub fn in_memory(app: App) -> Result<Self> {
        Self::builder(app).build()
    }

    pub fn ctx(&self) -> &Ctx {
        &self.inner.ctx
    }

    pub fn app(&self) -> &App {
        &self.inner.app
    }

    pub fn manifest(&self) -> Manifest {
        self.inner.app.manifest()
    }

    pub fn now(&self) -> Timestamp {
        self.inner.platform.clock.now()
    }

    /// Moves a manual clock forward (see [`LocalBuilder::manual_clock`]).
    pub fn advance(&self, d: Duration) {
        self.inner.platform.clock.advance(d)
    }

    pub(crate) fn set_base_url(&self, url: String) {
        self.inner.platform.blobs.presigner.set_base_url(url);
    }

    /// A token of the test user `id`, for endpoints that take a `User`; it is valid for an hour:
    /// `rt.call(RawRequest::get("/me").bearer(&rt.test_token("ada")))`. Only for runtimes without another issuer.
    pub fn test_token(&self, id: &str) -> String {
        self.test_token_with(id, serde_json::json!({}))
    }

    /// The same with more claims, or other ones: `rt.test_token_with("ada", json!({ "email": "ada@example.com" }))`.
    pub fn test_token_with(&self, id: &str, claims: serde_json::Value) -> String {
        let serde_json::Value::Object(claims) = claims else { panic!("claims are a JSON object, not {claims}") };
        crate::test_users::token(self.inner.app.name(), self.now(), id, claims)
    }

    pub(crate) fn has_test_users(&self) -> bool {
        self.inner.platform.test_users
    }

    /// Handles one HTTP request in-process, with the response deadline.
    pub async fn call(&self, req: RawRequest) -> RawResponse {
        let cors = Cors::new(&self.inner.ctx, &req.headers);
        let deadline = self.inner.app.deadline(&req);
        match tokio::time::timeout(deadline, self.inner.app.handle_http(&self.inner.ctx, req)).await {
            Ok(res) => res,
            Err(_) => cors.apply(
                ApiError::new(StatusCode::GATEWAY_TIMEOUT, rondine::app::too_late(deadline)).into_response(),
            ),
        }
    }

    pub(crate) fn cors(&self, headers: &rondine::http::HeaderMap) -> Cors {
        Cors::new(&self.inner.ctx, headers)
    }

    /// Delivers pending changes and ready messages until nothing is left.
    /// Messages waiting for a retry delay stay queued; [`LocalRuntime::advance`] the clock to release them.
    pub async fn drain(&self) -> Result<DrainReport> {
        let mut report = DrainReport::default();
        for _ in 0..10_000 {
            let c = self.process_changes(&Stop::never()).await?;
            let m = self.process_messages().await?;
            report.changes += c;
            report.messages += m;
            if c == 0 && m == 0 {
                self.inner.platform.docs.purge_expired()?;
                return Ok(report);
            }
        }
        Err(Error::internal("drain did not settle: handlers keep producing work"))
    }

    /// Like [`LocalRuntime::drain`], and waits for the jobs that are running (tests). A job that waits for
    /// something keeps it waiting.
    pub async fn drain_jobs(&self) -> Result<()> {
        loop {
            // before, so that the last report is delivered too
            let running = self.inner.platform.jobs.running();
            self.drain().await?;
            if running == 0 && self.inner.platform.jobs.running() == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// How many containers of jobs are running (tests).
    pub fn running_jobs(&self) -> usize {
        self.inner.platform.jobs.running()
    }

    /// Ends the containers of all running jobs without a warning, as when a machine fails (tests). Returns how
    /// many there were. The app notices when it looks after its jobs next: [`LocalRuntime::advance`] the clock.
    pub fn kill_jobs(&self) -> usize {
        self.inner.platform.jobs.kill_all()
    }

    /// The emails the app has sent, oldest first (tests). Nothing leaves this computer; `rondine start` shows them at
    /// `/_rondine/emails`. The newest 1000 are kept.
    pub fn emails(&self) -> Result<Vec<rondine::email::Kept>> {
        self.inner.platform.outbox.all()
    }

    /// Lets an email arrive (tests), for every address in `to`, `cc` and `bcc` that is one of the app's mailboxes. `checks` is what a
    /// provider found out about it: `Checks::default()` if that doesn't matter. Then [`LocalRuntime::drain`] runs the handler.
    ///
    /// The address of a mailbox is what its variable says. Without one, everything before the `@` has to be the mailbox's name.
    pub async fn receive(&self, email: &rondine::email::Email, checks: Checks) -> Result<()> {
        let raw = crate::mime::write(email, self.now(), self.inner.ctx.ulid())?;
        let mut found = false;
        for to in email.to.iter().chain(&email.cc).chain(&email.bcc).filter(|a| self.mailbox_of(a.email()).is_some()) {
            found = true;
            self.receive_raw(to.email(), raw.clone(), checks).await?;
        }
        if !found {
            return Err(self.no_mailbox());
        }
        Ok(())
    }

    /// Like [`LocalRuntime::receive`], with an email as it travels: the contents of an `.eml` file.
    pub async fn receive_raw(&self, to: &str, raw: impl Into<Bytes>, checks: Checks) -> Result<()> {
        let raw = raw.into();
        let mailbox = self.mailbox_of(to).ok_or_else(|| self.no_mailbox())?;
        if raw.len() > mailbox::MAX_BYTES {
            return Err(Error::limit_exceeded(format!("the email has {} bytes, the portable limit is {}", raw.len(), mailbox::MAX_BYTES)));
        }
        let key = format!("{}.eml", self.inner.ctx.ulid());
        let platform = &self.inner.platform;
        platform.blobs.put(mailbox::BUCKET, &key, raw, Some("message/rfc822".to_owned())).await?;
        let arrived = mailbox::Arrived { key, to: to.to_owned(), returns_to: None, checks, results_by: None };
        platform.queues.send(&mailbox::queue(&mailbox.name), arrived.to_message(), Duration::ZERO).await
    }

    /// Where a mailbox is: what the environment says, or its name at `localhost`.
    pub(crate) fn address_of(&self, m: &MailboxInfo) -> String {
        let set = self.inner.ctx.var(&m.var).and_then(|s| mailbox::Setting::parse(&s).ok());
        set.as_ref().and_then(|s| s.address()).map_or_else(|| format!("{}@localhost", m.name), |a| a.email().to_owned())
    }

    fn mailbox_of(&self, to: &str) -> Option<&MailboxInfo> {
        let (wanted, _) = mailbox::without_tag(to);
        self.inner.app.mailboxes().iter().find(|m| {
            let address = self.address_of(m);
            address == wanted || (address.ends_with("@localhost") && wanted.split_once('@').is_some_and(|(user, _)| user == m.name))
        })
    }

    fn no_mailbox(&self) -> Error {
        let all: Vec<String> = self.inner.app.mailboxes().iter().map(|m| self.address_of(m)).collect();
        Error::not_found(match &all[..] {
            [] => "the app has no mailbox: add one with `.on_email(..)`".to_owned(),
            _ => format!("the email is for none of the app's mailboxes: {}", all.join(", ")),
        })
    }

    /// Runs a schedule now, regardless of its cron expression.
    pub async fn tick(&self, schedule: &str) -> Result<()> {
        let tick = Tick::new(schedule.to_owned(), self.now());
        self.inner.app.handle_tick(&self.inner.ctx, tick).await
    }

    /// Messages that exhausted their attempts.
    pub fn dead_letters(&self) -> Result<Vec<DeadLetter>> {
        let conn = lock(&self.inner.db);
        let mut stmt = conn
            .prepare("SELECT id, queue, body, attempts, error FROM dead_letters ORDER BY failed_at, id")
            .map_err(sql)?;
        let rows = stmt
            .query_map([], |r| {
                Ok(DeadLetter { id: r.get(0)?, queue: r.get(1)?, body: r.get(2)?, attempts: r.get(3)?, error: r.get(4)? })
            })
            .map_err(sql)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql)?;
        Ok(rows)
    }

    async fn process_changes(&self, stop: &Stop) -> Result<usize> {
        let rows: Vec<(i64, RawChange)> = {
            let conn = lock(&self.inner.db);
            let cursor: i64 = conn
                .query_row("SELECT seq FROM cursors WHERE name = 'changes'", [], |r| r.get(0))
                .optional()
                .map_err(sql)?
                .unwrap_or(0);
            let mut stmt = conn
                .prepare("SELECT seq, tbl, pk, sk, body, meta FROM changes WHERE seq > ?1 ORDER BY seq LIMIT 100")
                .map_err(sql)?;
            let raw = stmt
                .query_map(params![cursor], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, String>(5)?,
                    ))
                })
                .map_err(sql)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql)?;
            let mut out = Vec::with_capacity(raw.len());
            for (seq, table, pk, sk, body, meta) in raw {
                let body = body.map(|b| serde_json::from_str(&b)).transpose()?;
                let meta: Meta = serde_json::from_str(&meta)?;
                out.push((seq, RawChange { table, doc: StoredDoc { pk, sk, body, meta } }));
            }
            out
        };

        let mut processed = 0;
        for (seq, change) in rows {
            if stop.is_stopping() {
                return Ok(0);
            }
            let (table, pk, sk) = (change.table.clone(), change.doc.pk.clone(), change.doc.sk.clone());
            let result = self.inner.app.handle_change(&self.inner.ctx, change).await;
            processed += 1;
            match result {
                Ok(()) => {
                    self.inner.change_failures.lock().unwrap_or_else(|p| p.into_inner()).remove(&seq);
                    if self.inner.chaos && chance(0.1) {
                        // chaos: deliver this change again
                        break;
                    }
                    self.set_change_cursor(seq)?;
                }
                Err(e) => {
                    let attempts = {
                        let mut f = self.inner.change_failures.lock().unwrap_or_else(|p| p.into_inner());
                        let n = f.entry(seq).or_insert(0);
                        *n += 1;
                        *n
                    };
                    if attempts >= MAX_CHANGE_ATTEMPTS {
                        eprintln!("rondine-local: change {seq} on {table} failed {attempts} times, setting it aside: {e}");
                        lock(&self.inner.db)
                            .execute(
                                "INSERT OR REPLACE INTO failed_changes (seq, tbl, pk, sk, error, failed_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                                params![seq, table, pk, sk, e.to_string(), self.now().as_millis()],
                            )
                            .map_err(sql)?;
                        self.set_change_cursor(seq)?;
                    } else {
                        // keep per-partition order: retry this change before later ones
                        break;
                    }
                }
            }
        }
        Ok(processed)
    }

    fn set_change_cursor(&self, seq: i64) -> Result<()> {
        lock(&self.inner.db)
            .execute(
                "INSERT INTO cursors (name, seq) VALUES ('changes', ?1) ON CONFLICT (name) DO UPDATE SET seq = excluded.seq",
                params![seq],
            )
            .map_err(sql)?;
        Ok(())
    }

    /// One after the other, so tests always see the same order.
    async fn process_messages(&self) -> Result<usize> {
        let ready = self.ready_messages()?;
        let processed = ready.len();
        for m in ready {
            self.deliver(m, &Stop::never()).await?;
        }
        Ok(processed)
    }

    /// Several at the same time, as in the cloud, so a slow handler doesn't hold up the others.
    async fn deliver_messages(&self, stop: &Stop) {
        let mut under_way = FuturesUnordered::new();
        let mut ids = HashSet::new();
        while !stop.is_stopping() {
            match self.ready_messages() {
                Ok(ready) => {
                    for m in ready {
                        if ids.len() < MESSAGES_AT_ONCE && ids.insert(m.0.clone()) {
                            under_way.push(async move { (m.0.clone(), self.deliver(m, stop).await) });
                        }
                    }
                }
                Err(e) => eprintln!("rondine-local: background delivery: {e}"),
            }
            let pause = tokio::time::sleep(Duration::from_millis(200));
            tokio::select! {
                Some((id, done)) = under_way.next() => {
                    ids.remove(&id);
                    if let Err(e) = done {
                        eprintln!("rondine-local: background delivery: {e}");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
                _ = pause => {}
                _ = stop.stopping() => {}
            }
        }
        while let Some((_, done)) = under_way.next().await {
            if let Err(e) = done {
                eprintln!("rondine-local: background delivery: {e}");
            }
        }
    }

    fn ready_messages(&self) -> Result<Vec<Ready>> {
        let conn = lock(&self.inner.db);
        let mut stmt = conn
            .prepare("SELECT id, queue, body, attempts FROM messages WHERE visible_at <= ?1 ORDER BY visible_at, id LIMIT 50")
            .map_err(sql)?;
        let rows = stmt
            .query_map(params![self.now().as_millis()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .map_err(sql)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql)?;
        Ok(rows)
    }

    async fn deliver(&self, (id, queue, body, attempts): Ready, stop: &Stop) -> Result<()> {
        let attempt = attempts + 1;
        if !self.inner.app.has_consumer(&queue) {
            self.dead_letter(&id, &queue, &body, attempt, &format!("no consumer for queue `{queue}`"))?;
            return Ok(());
        }
        if self.inner.chaos && chance(0.1) {
            // chaos: delay this delivery
            let later = self.now() + Duration::from_millis(100 + random_ms(2000));
            lock(&self.inner.db)
                .execute("UPDATE messages SET visible_at = ?1 WHERE id = ?2", params![later.as_millis(), id])
                .map_err(sql)?;
            return Ok(());
        }
        let max_attempts = self.inner.app.max_attempts(&queue);
        if attempts >= max_attempts {
            return self.dead_letter(&id, &queue, &body, attempts, "the process ended during its last attempt");
        }
        // exponential backoff: 1 s, 2 s, 4 s ... capped at 60 s
        let backoff = Duration::from_secs((1u64 << (attempt - 1).min(6)).min(60));
        // counted before the handler runs, in case it takes the whole process down
        self.count_attempt(&id, attempt, backoff)?;
        let msg = RawMessage { queue: queue.clone(), id: id.clone(), body: body.clone().into(), attempt };
        let done = tokio::select! {
            biased;
            done = self.inner.app.handle_message(&self.inner.ctx, msg) => done,
            // not the message's fault, so the attempt doesn't count
            _ = stop.over() => return self.count_attempt(&id, attempts, Duration::ZERO),
        };
        match done {
            Ok(()) if self.inner.chaos && chance(0.1) => {
                // chaos: deliver the same message again shortly
                let later = self.now() + Duration::from_millis(500);
                lock(&self.inner.db)
                    .execute("UPDATE messages SET visible_at = ?1 WHERE id = ?2", params![later.as_millis(), id])
                    .map_err(sql)?;
            }
            Ok(()) => {
                lock(&self.inner.db).execute("DELETE FROM messages WHERE id = ?1", params![id]).map_err(sql)?;
            }
            Err(e) if attempt >= max_attempts => self.dead_letter(&id, &queue, &body, attempt, &e.to_string())?,
            Err(_) => self.count_attempt(&id, attempt, backoff)?,
        }
        Ok(())
    }

    /// The next attempt at the message waits for `pause`.
    fn count_attempt(&self, id: &str, attempts: u32, pause: Duration) -> Result<()> {
        lock(&self.inner.db)
            .execute("UPDATE messages SET attempts = ?1, visible_at = ?2 WHERE id = ?3", params![attempts, (self.now() + pause).as_millis(), id])
            .map_err(sql)?;
        Ok(())
    }

    fn dead_letter(&self, id: &str, queue: &str, body: &[u8], attempts: u32, error: &str) -> Result<()> {
        eprintln!("rondine-local: message {id} on `{queue}` moved to dead letters after {attempts} attempt(s): {error}");
        let mut conn = lock(&self.inner.db);
        let tx = conn.transaction().map_err(sql)?;
        tx.execute(
            "INSERT OR REPLACE INTO dead_letters (id, queue, body, attempts, error, failed_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![id, queue, body, attempts, error, self.now().as_millis()],
        )
        .map_err(sql)?;
        tx.execute("DELETE FROM messages WHERE id = ?1", params![id]).map_err(sql)?;
        tx.commit().map_err(sql)
    }

    /// Runs the schedules that are due, one after the other. The first time a schedule is seen it starts counting
    /// from now. A run that failed, or whose process died, is tried again later, up to 4 times in all.
    pub async fn process_schedules(&self) -> Result<usize> {
        let mut fired = 0;
        for s in self.inner.app.schedules() {
            if let Some(run) = self.claim_schedule(s)? {
                self.run_schedule(run, &Stop::never()).await?;
                fired += 1;
            }
        }
        Ok(fired)
    }

    /// Several at the same time, as in the cloud, so a slow schedule doesn't hold up the others.
    async fn run_schedules(&self, stop: &Stop) {
        let mut under_way = FuturesUnordered::new();
        while !stop.is_stopping() {
            for s in self.inner.app.schedules() {
                match self.claim_schedule(s) {
                    Ok(Some(run)) => under_way.push(self.run_schedule(run, stop)),
                    Ok(None) => {}
                    Err(e) => eprintln!("rondine-local: schedules: {e}"),
                }
            }
            let pause = tokio::time::sleep(Duration::from_millis(200));
            tokio::select! {
                Some(done) = under_way.next() => {
                    if let Err(e) = done {
                        eprintln!("rondine-local: schedules: {e}");
                    }
                }
                _ = pause => {}
                _ = stop.stopping() => {}
            }
        }
        while let Some(done) = under_way.next().await {
            if let Err(e) = done {
                eprintln!("rondine-local: schedules: {e}");
            }
        }
    }

    /// Reserves the run of `s` that is due, if there is one and nobody works on it.
    fn claim_schedule(&self, s: &ScheduleDef) -> Result<Option<TickRun>> {
        if s.run == RunPolicy::OnceGlobally && !self.inner.leader {
            return Ok(None);
        }
        let Ok(cron) = &s.cron else { return Ok(None) };
        let mut at_work = self.inner.schedules_at_work.lock().unwrap_or_else(|p| p.into_inner());
        if at_work.contains(s.name) {
            return Ok(None);
        }
        let now = self.now();
        let mut conn = lock(&self.inner.db);
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(sql)?;
        let state: Option<(i64, Option<i64>, u32, i64)> = tx
            .query_row("SELECT last_fired, due, attempts, free_at FROM schedule_state WHERE name = ?1", params![s.name], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })
            .optional()
            .map_err(sql)?;
        let Some((last, pending, mut attempts, free_at)) = state else {
            tx.execute("INSERT INTO schedule_state (name, last_fired) VALUES (?1, ?2)", params![s.name, now.as_millis()]).map_err(sql)?;
            tx.commit().map_err(sql)?;
            return Ok(None);
        };
        let mut last = Timestamp::from_millis(last);
        let mut due = pending.map(Timestamp::from_millis);
        if let Some(at) = due {
            if free_at > now.as_millis() {
                return Ok(None);
            }
            if attempts >= MAX_TICK_ATTEMPTS {
                eprintln!("rondine-local: schedule `{}`: the process ended during the last attempt; waiting for its next time", s.name);
                (last, due) = (at, None);
            }
        }
        if due.is_none() {
            attempts = 0;
            // the latest due time at or before now (missed runs collapse into one)
            let mut t = last;
            while let Some(next) = cron.next_after(t).filter(|next| *next <= now) {
                due = Some(next);
                t = next;
            }
        }
        if due.is_none() && pending.is_none() {
            return Ok(None);
        }
        let attempt = attempts + 1;
        tx.execute(
            "UPDATE schedule_state SET last_fired = ?2, due = ?3, attempts = ?4, free_at = ?5 WHERE name = ?1",
            params![s.name, last.as_millis(), due.map(|d| d.as_millis()), attempt, (now + TICK_LEASE).as_millis()],
        )
        .map_err(sql)?;
        tx.commit().map_err(sql)?;
        let Some(due) = due else { return Ok(None) };
        at_work.insert(s.name);
        Ok(Some(TickRun { name: s.name, due, attempt, inner: self.inner.clone() }))
    }

    async fn run_schedule(&self, run: TickRun, stop: &Stop) -> Result<()> {
        let work = self.inner.app.handle_tick(&self.inner.ctx, Tick::new(run.name.to_owned(), run.due));
        tokio::pin!(work);
        let done = loop {
            tokio::select! {
                biased;
                done = &mut work => break done,
                // not the schedule's fault, so the attempt doesn't count
                _ = stop.over() => {
                    lock(&self.inner.db)
                        .execute("UPDATE schedule_state SET attempts = ?2, free_at = 0 WHERE name = ?1", params![run.name, run.attempt - 1])
                        .map_err(sql)?;
                    return Ok(());
                }
                _ = tokio::time::sleep(TICK_LEASE / 3) => self.free_schedule(&run, TICK_LEASE)?,
            }
        };
        match done {
            Err(e) if run.attempt < MAX_TICK_ATTEMPTS => {
                let pause = TICK_PAUSE * 2u32.pow(run.attempt - 1);
                eprintln!("rondine-local: schedule `{}` failed, trying again in {} s: {e}", run.name, pause.as_secs());
                return self.free_schedule(&run, pause);
            }
            Err(e) => eprintln!("rondine-local: schedule `{}` failed {} times; waiting for its next time: {e}", run.name, run.attempt),
            Ok(()) => {}
        }
        lock(&self.inner.db)
            .execute("UPDATE schedule_state SET last_fired = ?2, due = NULL, attempts = 0 WHERE name = ?1", params![run.name, run.due.as_millis()])
            .map_err(sql)?;
        Ok(())
    }

    /// Nobody may start this run before `after` has passed.
    fn free_schedule(&self, run: &TickRun, after: Duration) -> Result<()> {
        lock(&self.inner.db)
            .execute("UPDATE schedule_state SET free_at = ?2 WHERE name = ?1", params![run.name, (self.now() + after).as_millis()])
            .map_err(sql)?;
        Ok(())
    }

    /// Background loop used by [`LocalRuntime::serve`]: schedules, change feed and queues.
    pub async fn run_background(&self) {
        self.work_until(&Stop::never()).await
    }

    /// The same until `stop` says so. Returns when what had started is done; stops waiting for it once the limit has passed.
    pub(crate) async fn work_until(&self, stop: &Stop) {
        let rest = async {
            tokio::select! {
                biased;
                _ = self.run_the_rest(stop) => {}
                _ = stop.over() => {}
            }
        };
        futures::join!(self.deliver_messages(stop), self.run_schedules(stop), rest);
    }

    async fn run_the_rest(&self, stop: &Stop) {
        let mut telemetry = tokio::task::JoinSet::new();
        while !stop.is_stopping() {
            let changes = async {
                while self.process_changes(stop).await? > 0 {}
                self.inner.platform.docs.purge_expired()
            };
            if let Err(e) = changes.await {
                eprintln!("rondine-local: background delivery: {e}");
            }
            // chaos: replication lag (skip half of the rounds)
            let skip = self.inner.peers.is_empty() || (self.inner.chaos && chance(0.5));
            if !skip {
                if let Err(e) = self.replicate_once().await {
                    eprintln!("rondine-local: replication: {e}");
                }
            }
            telemetry.spawn(self.inner.app.flush(&self.inner.ctx));
            while telemetry.try_join_next().is_some() {}
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                _ = stop.stopping() => {}
            }
        }
        // it is on its way, and would be lost with the process
        while telemetry.join_next().await.is_some() {}
    }

    /// Sends the telemetry that waits (see [`rondine::otel`]); [`LocalRuntime::serve`] does it by itself.
    pub async fn flush_telemetry(&self) {
        self.inner.app.flush(&self.inner.ctx).await
    }

    pub(crate) fn platform(&self) -> &Arc<LocalPlatform> {
        &self.inner.platform
    }

    pub(crate) fn replication_token(&self) -> Option<&str> {
        self.inner.token.as_deref()
    }

    fn cursor(&self, name: &str) -> Result<i64> {
        Ok(lock(&self.inner.db)
            .query_row("SELECT seq FROM cursors WHERE name = ?1", params![name], |r| r.get(0))
            .optional()
            .map_err(sql)?
            .unwrap_or(0))
    }

    fn set_cursor(&self, name: &str, seq: i64) -> Result<()> {
        lock(&self.inner.db)
            .execute(
                "INSERT INTO cursors (name, seq) VALUES (?1, ?2) ON CONFLICT (name) DO UPDATE SET seq = excluded.seq",
                params![name, seq],
            )
            .map_err(sql)?;
        Ok(())
    }

    fn auth_headers(&self) -> Vec<(&'static str, String)> {
        let mut h = vec![("x-rondine-origin", self.inner.platform.region.clone())];
        if let Some(t) = &self.inner.token {
            h.push(("authorization", format!("Bearer {t}")));
        }
        h
    }

    /// Relays writes made in this region to every peer: documents of `replicate = lww`
    /// tables and blobs of `replicate = true` buckets. Peers apply them last-writer-wins.
    pub async fn replicate_once(&self) -> Result<usize> {
        let region = self.inner.platform.region.clone();
        let tables: Vec<&str> = self
            .inner
            .app
            .table_descriptors()
            .iter()
            .filter(|t| t.replicate == Replicate::Lww)
            .map(|t| t.name)
            .collect();
        let buckets: Vec<&str> =
            self.inner.app.bucket_descriptors().iter().filter(|b| b.replicate).map(|b| b.name).collect();
        let mut sent = 0;
        for peer in &self.inner.peers {
            sent += self.replicate_docs(peer, &region, &tables).await?;
            sent += self.replicate_blobs(peer, &buckets).await?;
        }
        Ok(sent)
    }

    async fn replicate_docs(&self, peer: &Peer, region: &str, tables: &[&str]) -> Result<usize> {
        let cursor_name = format!("replicate:{}", peer.region);
        let cursor = self.cursor(&cursor_name)?;
        type Row = (i64, String, String, String, Option<String>, String, Option<String>, Option<i64>);
        let rows: Vec<Row> = {
            let conn = lock(&self.inner.db);
            let mut stmt = conn
                .prepare(
                    "SELECT seq, tbl, pk, sk, body, meta, indexes, expires_at FROM changes
                     WHERE seq > ?1 ORDER BY seq LIMIT 200",
                )
                .map_err(sql)?;
            let rows = stmt
                .query_map(params![cursor], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?))
                })
                .map_err(sql)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql)?;
            rows
        };
        let Some(last) = rows.last().map(|r| r.0) else { return Ok(0) };
        let mut writes = Vec::new();
        for (_, table, pk, sk, body, meta, indexes, expires_at) in rows {
            let meta: Meta = serde_json::from_str(&meta)?;
            if meta.origin != region || !tables.contains(&table.as_str()) {
                continue;
            }
            let indexes: Vec<IndexKey> = indexes.map(|i| serde_json::from_str(&i)).transpose()?.unwrap_or_default();
            writes.push(ReplicatedWrite {
                table,
                pk,
                sk,
                body: body.map(|b| serde_json::from_str(&b)).transpose()?,
                meta,
                indexes,
                expires_at: expires_at.map(Timestamp::from_millis),
            });
        }
        let n = writes.len();
        if n > 0 {
            let body = serde_json::to_vec(&serde_json::json!({ "writes": writes }))?;
            let mut headers = self.auth_headers();
            headers.push(("content-type", "application/json".to_owned()));
            let (status, resp) = crate::client::request(
                Method::POST,
                &format!("{}/_rondine/replicate", peer.url),
                &headers,
                body.into(),
            )
            .await?;
            if !status.is_success() {
                return Err(Error::unavailable(format!(
                    "peer {} rejected replication: {status} {}",
                    peer.region,
                    String::from_utf8_lossy(&resp)
                )));
            }
        }
        self.set_cursor(&cursor_name, last)?;
        Ok(n)
    }

    async fn replicate_blobs(&self, peer: &Peer, buckets: &[&str]) -> Result<usize> {
        let cursor_name = format!("replicate-blobs:{}", peer.region);
        let cursor = self.cursor(&cursor_name)?;
        let rows: Vec<(i64, String, String, bool)> = {
            let conn = lock(&self.inner.db);
            let mut stmt = conn
                .prepare("SELECT seq, bucket, key, deleted FROM blob_changes WHERE seq > ?1 ORDER BY seq LIMIT 50")
                .map_err(sql)?;
            let rows = stmt
                .query_map(params![cursor], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                .map_err(sql)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql)?;
            rows
        };
        let mut sent = 0;
        for (seq, bucket, key, deleted) in rows {
            if buckets.contains(&bucket.as_str()) {
                let query = serde_urlencoded::to_string([("bucket", &bucket), ("key", &key)])
                    .map_err(|e| Error::internal(e.to_string()))?;
                let url = format!("{}/_rondine/replicate/blob?{query}", peer.url);
                let mut headers = self.auth_headers();
                let result = if deleted {
                    Some(crate::client::request(Method::DELETE, &url, &headers, Bytes::new()).await?)
                } else {
                    match self.inner.platform.blobs.get(&bucket, &key).await? {
                        Some(blob) => {
                            if let Some(ct) = blob.content_type {
                                headers.push(("content-type", ct));
                            }
                            Some(crate::client::request(Method::PUT, &url, &headers, blob.bytes).await?)
                        }
                        None => None, // deleted since; the delete is a later outbox entry
                    }
                };
                if let Some((status, resp)) = result {
                    if !status.is_success() {
                        return Err(Error::unavailable(format!(
                            "peer {} rejected blob replication: {status} {}",
                            peer.region,
                            String::from_utf8_lossy(&resp)
                        )));
                    }
                    sent += 1;
                }
            }
            self.set_cursor(&cursor_name, seq)?;
        }
        Ok(sent)
    }
}
