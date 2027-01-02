//! Wakes the apps of a cluster when they have something to do, so that they can sleep otherwise.
//!
//! It knows when that is from the app's database, where it may read nothing but the times at which something is due
//! ([`rondine_postgres::Due`]). It asks
//!
//! - when the app says that it has left work: after a commit, until the dispatcher hears it
//! - when the next thing is due: a delayed message, a schedule, or work of a pod that has died
//! - when a handler has ended
//! - and every app once a minute, in case a process died between its commit and saying so
//!
//! For each piece of work, it sends a request to the app's service `work`, which Knative starts for it, and which takes the work itself.
//! The dispatcher keeps nothing that would be lost with it, and any number of copies can run at the same time.

use crate::server::EVENTS;
use crate::sign::{allows, sign, Purpose, HEADER};
use rondine::http::{Method, RawRequest, RawResponse, StatusCode};
use rondine::Timestamp;
use rondine_fetch::server::{self, Stop};
use rondine_postgres::{Db, Due, Waiting, UPKEEP};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

const NAME: &str = "rondine-dispatcher";
/// The user of each database, who may only see when something is due.
pub const ROLE: &str = crate::server::DISPATCHER;
/// The Secret with an [`Entry`] for each app, under the name of its namespace.
pub const APPS: &str = "dispatcher-apps";
/// How often each app is asked, in seconds.
pub const INTERVAL_VAR: &str = "RONDINE_INTERVAL";
pub const INTERVAL: Duration = Duration::from_secs(60);
/// Where an app says that it has left work: followed by the name of its namespace.
pub const TELL: &str = "/tell/";
pub const READY: &str = "/ready";

/// How often it reads which apps there are.
const APPS_EVERY: Duration = Duration::from_secs(10);
/// How many databases it asks at the same time.
const ASKS: usize = 20;
/// An app that leaves work all the time isn't asked more often than this.
const GAP: Duration = Duration::from_millis(20);
/// A connection that wasn't needed for so long is closed. One for each app would be too many for PostgreSQL.
const IDLE: Duration = Duration::from_secs(5);
/// How long the app may take until it has begun, with the start of a pod.
const BEGIN: Duration = Duration::from_secs(120);
/// A little longer than Knative lets a request go on.
const END: Duration = Duration::from_secs(930);

/// How to reach an app.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    /// Its database, as [`ROLE`].
    pub database: String,
    /// Who signed the certificate of that server (PEM). Without one, the connection isn't encrypted (tests).
    pub ca: Option<String>,
    /// See [`crate::sign::waking`].
    pub key: String,
    /// The address of its service `work`.
    pub work: String,
    /// How many pieces of work may run at the same time.
    pub limit: u32,
}

/// An app that is looked after.
struct App {
    entry: Entry,
    told: Arc<Notify>,
    task: JoinHandle<()>,
}

/// Looks after any number of apps.
pub struct Dispatcher {
    every: Duration,
    asks: Arc<Semaphore>,
    http: reqwest::Client,
    apps: Mutex<HashMap<String, App>>,
    /// An app that it doesn't know has called.
    unknown: Notify,
    /// Whether [`set`](Self::set) was called.
    ready: AtomicBool,
}

impl Drop for Dispatcher {
    fn drop(&mut self) {
        self.set_all(BTreeMap::new());
    }
}

impl Dispatcher {
    /// `every`: how often an app is asked without a reason.
    pub fn new(every: Duration) -> Result<Self, String> {
        // the address of an app is in the cluster
        let http = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none()).tcp_keepalive(Duration::from_secs(15));
        let http = http.timeout(END).build().map_err(|e| format!("the HTTP client: {e}"))?;
        Ok(Dispatcher { every, asks: Arc::new(Semaphore::new(ASKS)), http, apps: Mutex::default(), unknown: Notify::new(), ready: false.into() })
    }

    /// From now on it looks after these apps, and no others.
    pub fn set(&self, wanted: BTreeMap<String, Entry>) {
        self.set_all(wanted);
        self.ready.store(true, SeqCst);
    }

    fn set_all(&self, wanted: BTreeMap<String, Entry>) {
        let mut apps = self.apps.lock().unwrap_or_else(|p| p.into_inner());
        apps.retain(|name, app| {
            let stays = wanted.get(name) == Some(&app.entry);
            if !stays {
                // what runs for it goes on in its pods
                app.task.abort();
            }
            stays
        });
        for (name, entry) in wanted {
            apps.entry(name.clone()).or_insert_with(|| {
                let told = Arc::new(Notify::new());
                let one = One { name, entry: entry.clone(), told: told.clone(), every: self.every, asks: self.asks.clone(), http: self.http.clone(), open: Default::default() };
                App { entry, told, task: tokio::spawn(one.run()) }
            });
        }
    }

    /// Answers the calls of apps until `stop` returns. What it has started goes on in the pods.
    pub async fn serve(self: Arc<Self>, listener: TcpListener, stop: impl Future<Output = ()>) {
        let handle = move |req: hyper::Request<hyper::body::Incoming>| {
            let own = self.clone();
            async move {
                let mut raw = RawRequest::new(req.method().clone(), req.uri().path());
                raw.headers = req.headers().clone();
                own.answer(&raw)
            }
        };
        server::serve(NAME, listener, stop, Duration::from_secs(5), handle, |_: Stop| async {}, async {}).await
    }

    fn answer(&self, req: &RawRequest) -> RawResponse {
        if req.path == READY {
            return RawResponse::new(if self.ready.load(SeqCst) { StatusCode::NO_CONTENT } else { StatusCode::SERVICE_UNAVAILABLE });
        }
        let Some(name) = req.path.strip_prefix(TELL).filter(|_| req.method == Method::POST) else { return RawResponse::new(StatusCode::NOT_FOUND) };
        let apps = self.apps.lock().unwrap_or_else(|p| p.into_inner());
        match apps.get(name) {
            Some(app) if allows(app.entry.key.as_bytes(), Purpose::Tell, req, now()) => {
                app.told.notify_one();
                RawResponse::new(StatusCode::NO_CONTENT)
            }
            // it may be new, or have a new key; it will call again
            _ => {
                self.unknown.notify_one();
                RawResponse::new(StatusCode::NOT_FOUND)
            }
        }
    }
}

fn now() -> Timestamp {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    Timestamp::from_millis(since.as_millis() as i64)
}

/// 1 s, 2 s, 4 s, ... up to a minute.
fn backoff(n: u32) -> Duration {
    Duration::from_secs((1 << n.saturating_sub(1).min(6)).min(60))
}

const KINDS: usize = Due::KINDS.len();

/// Requests of one kind.
#[derive(Default)]
struct Open {
    /// Those that the app has not yet taken work for. What is due without them needs more.
    waiting: AtomicU32,
    /// Whether one has found work since the last look at this.
    found: AtomicBool,
}

/// Counts as waiting as long as this exists.
struct Waits<'a>(&'a AtomicU32);

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

/// Looks after one app.
struct One {
    name: String,
    entry: Entry,
    told: Arc<Notify>,
    every: Duration,
    asks: Arc<Semaphore>,
    http: reqwest::Client,
    open: Arc<[Open; KINDS]>,
}

impl One {
    /// How many requests of a kind may be open. No kind can keep the others from getting one.
    fn most(&self, kind: usize) -> u32 {
        if Due::KINDS[kind] == UPKEEP { 1 } else { self.entry.limit.saturating_sub(KINDS as u32 - 1).max(1) }
    }

    async fn run(self) {
        let mut running = JoinSet::new();
        let mut count = [0u32; KINDS];
        // after requests that found nothing or failed, although there was work: what the last one said, how often, and until when
        let (mut missed, mut misses, mut blocked) = ([None::<bool>; KINDS], [0u32; KINDS], [Instant::now(); KINDS]);
        let mut fails = 0;
        let mut database: Option<Due> = None;
        // not all apps in the same second
        let mut b = [0u8; 4];
        let _ = getrandom::getrandom(&mut b);
        let mut routine = Instant::now() + self.every.mul_f64(f64::from(u32::from_le_bytes(b)) / f64::from(u32::MAX));
        loop {
            let asked = Instant::now();
            while routine <= asked {
                routine += self.every;
            }
            let mut next = routine;
            match self.ask(&mut database).await {
                Ok(all) => {
                    fails = 0;
                    for (i, Waiting { now, next: later, .. }) in all.into_iter().enumerate() {
                        next = later.map_or(next, |l| next.min(asked + l));
                        let open = &self.open[i];
                        let more = now.saturating_sub(open.waiting.load(SeqCst)).min(self.most(i).saturating_sub(count[i]));
                        match (missed[i].take(), open.found.swap(false, SeqCst)) {
                            (Some(failed), false) if now > 0 => {
                                misses[i] += 1;
                                // once is normal: another copy of the dispatcher was faster
                                if failed || misses[i] > 1 {
                                    blocked[i] = asked + backoff(misses[i]);
                                }
                            }
                            (None, false) if now > 0 => {}
                            _ => misses[i] = 0,
                        }
                        if more == 0 {
                            continue;
                        }
                        if blocked[i] > asked {
                            next = next.min(blocked[i]);
                            continue;
                        }
                        count[i] += more;
                        open.waiting.fetch_add(more, SeqCst);
                        for _ in 0..more {
                            running.spawn(work(self.http.clone(), self.entry.clone(), self.open.clone(), i));
                        }
                    }
                }
                Err(e) => {
                    fails += 1;
                    database = None;
                    next = next.min(asked + backoff(fails));
                    eprintln!("{NAME}: {}: could not ask what is due: {e}", self.name);
                }
            }
            loop {
                tokio::select! {
                    () = self.told.notified() => break,
                    () = tokio::time::sleep_until(next) => break,
                    () = tokio::time::sleep(IDLE), if database.is_some() => database = None,
                    Some(done) = running.join_next() => {
                        // others may have ended too
                        for done in std::iter::once(done).chain(std::iter::from_fn(|| running.try_join_next())) {
                            let Ok((kind, done)) = done else { continue };
                            count[kind] -= 1;
                            if let Err(e) = &done {
                                eprintln!("{NAME}: {}: waking it for {}: {e}", self.name, Due::KINDS[kind]);
                            }
                            missed[kind] = Some(done.is_err() || missed[kind] == Some(true));
                        }
                        break;
                    }
                }
            }
            tokio::time::sleep_until(asked + GAP).await;
        }
    }

    async fn ask(&self, database: &mut Option<Due>) -> Result<Vec<Waiting>, String> {
        let _turn = self.asks.acquire().await;
        let text = |e: rondine::Error| e.message().to_owned();
        let due = match database {
            Some(due) => due,
            None => {
                let e = &self.entry;
                let db = match &e.ca {
                    Some(ca) => Db::with_ca(&e.database, 1, ca),
                    None => Db::new(&e.database, 1),
                };
                database.insert(Due::new(db.map_err(text)?))
            }
        };
        tokio::time::timeout(Duration::from_secs(20), due.ask(self.entry.limit.max(1))).await.map_err(|_| "no answer for 20 s".to_owned())?.map_err(text)
    }
}

/// Lets the app do one piece of work after the other, until there is none.
async fn work(http: reqwest::Client, entry: Entry, open: Arc<[Open; KINDS]>, kind: usize) -> (usize, Result<(), String>) {
    let of = &open[kind];
    let url = format!("{}{EVENTS}{}", entry.work, Due::KINDS[kind]);
    let mut waits = Some(Waits(&of.waiting));
    let done = loop {
        let request = http.post(&url).header(HEADER, sign(entry.key.as_bytes(), Purpose::Work, b"", now())).send();
        let answer = tokio::time::timeout(BEGIN, request).await;
        drop(waits.take());
        match answer {
            Ok(Ok(mut res)) if res.status().as_u16() == 200 => {
                of.found.store(true, SeqCst);
                // it ends with the work. If it breaks off, the work is due again when its lease ends
                while let Ok(Some(_)) = res.chunk().await {}
            }
            Ok(Ok(res)) if res.status().as_u16() == 204 => break Ok(()),
            Ok(Ok(res)) => break Err(format!("it answers with HTTP {}", res.status().as_u16())),
            Ok(Err(e)) => break Err(format!("{e:?}")),
            Err(_) => break Err(format!("it hasn't begun after {} s", BEGIN.as_secs())),
        }
        of.waiting.fetch_add(1, SeqCst);
        waits = Some(Waits(&of.waiting));
    };
    (kind, done)
}

/// Where Kubernetes puts what a pod needs to talk to its API.
const ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

/// The Secret with the apps, in the namespace of this pod.
struct Apps {
    http: reqwest::Client,
    url: String,
}

impl Apps {
    fn new() -> Result<Self, String> {
        let read = |name: &str| std::fs::read_to_string(format!("{ACCOUNT}/{name}")).map_err(|e| format!("{ACCOUNT}/{name}: {e}"));
        let ca = reqwest::Certificate::from_pem(read("ca.crt")?.as_bytes()).map_err(|e| format!("the certificate of Kubernetes: {e}"))?;
        let http = reqwest::Client::builder().no_proxy().add_root_certificate(ca).timeout(Duration::from_secs(10)).build().map_err(|e| format!("the HTTP client: {e}"))?;
        Ok(Apps { http, url: format!("https://kubernetes.default.svc/api/v1/namespaces/{}/secrets/{APPS}", read("namespace")?.trim()) })
    }

    async fn read(&self) -> Result<BTreeMap<String, Entry>, String> {
        #[derive(Deserialize)]
        struct Secret {
            #[serde(default)]
            data: BTreeMap<String, String>,
        }
        // Kubernetes replaces it from time to time
        let token = tokio::fs::read_to_string(format!("{ACCOUNT}/token")).await.map_err(|e| format!("{ACCOUNT}/token: {e}"))?;
        let res = self.http.get(&self.url).bearer_auth(token.trim()).send().await.and_then(reqwest::Response::error_for_status);
        let secret: Secret = res.map_err(|e| format!("{e:?}"))?.json().await.map_err(|e| format!("{e:?}"))?;
        let entry = |v: &str| serde_json::from_slice(&base64::Engine::decode(&base64::engine::general_purpose::STANDARD, v).ok()?).ok();
        Ok(secret
            .data
            .into_iter()
            .filter_map(|(name, v)| {
                let entry = entry(&v);
                if entry.is_none() {
                    eprintln!("{NAME}: the entry of {name} can't be read");
                }
                Some((name, entry?))
            })
            .collect())
    }
}

/// The program in the cluster.
pub fn run() {
    crate::finish(async {
        let var = |name: &str| std::env::var(name).ok();
        let every = var(INTERVAL_VAR).and_then(|v| v.parse().ok()).map_or(INTERVAL, Duration::from_secs);
        let (own, apps) = (Arc::new(Dispatcher::new(every)?), Apps::new()?);
        let stop = server::sigterm(NAME, Duration::from_secs(5)).map_err(|e| format!("cannot listen for SIGTERM: {e}"))?;
        let port: u16 = var("PORT").and_then(|p| p.parse().ok()).unwrap_or(8080);
        let listener = TcpListener::bind(("0.0.0.0", port)).await.map_err(|e| format!("cannot listen on port {port}: {e}"))?;
        let reading = async {
            loop {
                match apps.read().await {
                    Ok(all) => own.set(all),
                    Err(e) => eprintln!("{NAME}: could not read which apps there are: {e}"),
                }
                // not more often than once a second, whoever calls
                tokio::time::sleep(Duration::from_secs(1)).await;
                let _ = tokio::time::timeout(APPS_EVERY, own.unknown.notified()).await;
            }
        };
        tokio::select! {
            () = own.clone().serve(listener, stop) => Ok(()),
            () = reading => Ok(()),
        }
    })
}
