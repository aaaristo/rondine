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
//! website [`ALLOWED_ORIGIN`] by setting [`rondine::cors::ALLOWED_ORIGINS_VAR`] to it.

use async_trait::async_trait;
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_workflows::prelude::*;
use rondine_workflows::State;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// What the suite needs from an adapter, beyond [`Ctx`].
#[async_trait]
pub trait Harness: Send + Sync {
    fn ctx(&self) -> Ctx;
    /// Delivers pending changes and ready queue messages until nothing is left.
    async fn drain(&self) -> Result<()>;
    /// Runs a schedule now.
    async fn tick(&self, schedule: &str) -> Result<()>;
    /// Moves time forward. Return `false` if the adapter cannot; time-based checks are then skipped.
    fn advance(&self, d: Duration) -> bool;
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(
    table = "rn-items",
    partition_key = group,
    sort_key = id,
    index(name = by_color, partition_key = color, sort_key = rank),
    ttl = expires_at,
)]
pub struct Item {
    pub group: String,
    pub id: String,
    pub color: String,
    pub rank: i64,
    pub note: String,
    pub expires_at: Option<Timestamp>,
    /// A counter for patch checks.
    #[serde(default)]
    pub count: i64,
}

impl Item {
    pub fn new(group: &str, id: &str, color: &str, rank: i64) -> Self {
        Item { group: group.into(), id: id.into(), color: color.into(), rank, note: String::new(), expires_at: None, count: 0 }
    }
}

/// What handlers saw, keyed by kind (`change`, `message`, `attempt`, `tick`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "rn-seen", partition_key = kind, sort_key = id, replicate = none)]
pub struct Seen {
    pub kind: String,
    pub id: String,
    pub count: u32,
}

/// Several kinds of documents in one table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[entity(table = "rn-bank", partition_key = bank, sort_key = id, index(name = by_owner, partition_key = owner))]
pub enum Bank {
    /// One per bank: it has no sort key.
    Info { bank: String, transfers: i64 },
    Account { bank: String, id: u32, owner: String, balance: i64 },
    BankTransfer { bank: String, id: u32, from: u32, to: u32, amount: i64 },
}

/// With encrypted fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "rn-logins", partition_key = customer, sort_key = site)]
pub struct Login {
    pub customer: String,
    pub site: String,
    pub password: Encrypted<String>,
    pub recovery: Option<Encrypted<Vec<String>>>,
}

/// The table of [`Login`] as it is stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "rn-logins", partition_key = customer, sort_key = site)]
struct StoredLogin {
    customer: String,
    site: String,
    password: serde_json::Value,
    recovery: serde_json::Value,
}

#[on_change(Login)]
async fn login_changed(ctx: Ctx, change: Change<Login>) -> Result<()> {
    if let Change::Upsert(l) = change {
        // only for the check: a real app must not write an exposed value anywhere
        let id = format!("{}-{}", l.site, l.password.expose());
        ctx.table::<Seen>().put(&Seen { kind: "login".into(), id, count: 1 }).await?;
    }
    Ok(())
}

#[derive(Bucket)]
#[bucket(name = "rn-files")]
pub struct Files;

#[derive(Bucket)]
#[bucket(name = "rn-other")]
pub struct OtherFiles;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "rn-ping", max_attempts = 3)]
pub struct Ping {
    pub id: String,
    /// The handler fails this many times before succeeding.
    pub fail_times: u32,
    pub padding: String,
}

async fn record(ctx: &Ctx, kind: &str, id: &str) -> Result<u32> {
    let seen = ctx.table::<Seen>();
    let key = Seen::key(&kind.to_owned(), &id.to_owned());
    match seen.get(&key).await? {
        Some(_) => Ok(seen.update(&key, |s| s.count += 1).await?.count),
        None => {
            seen.put(&Seen { kind: kind.into(), id: id.into(), count: 1 }).await?;
            Ok(1)
        }
    }
}

async fn seen(ctx: &Ctx, kind: &str, id: &str) -> Result<Option<u32>> {
    Ok(ctx.table::<Seen>().get(&Seen::key(&kind.to_owned(), &id.to_owned())).await?.map(|d| d.count))
}

#[on_change]
async fn item_changed(ctx: Ctx, change: Change<Item>) -> Result<()> {
    let key = match &change {
        Change::Upsert(doc) => doc.key(),
        Change::Delete(key) => key.clone(),
    };
    record(&ctx, "change-trace", &format!("{key}/{}", ctx.trace().id())).await?;
    match change {
        Change::Upsert(doc) => record(&ctx, "change", &format!("upsert/{}/{}/{}", doc.group, doc.id, doc.note)).await?,
        Change::Delete(key) => record(&ctx, "change", &format!("delete/{key}")).await?,
    };
    Ok(())
}

#[on_message]
async fn ping(ctx: Ctx, msg: Ping) -> Result<()> {
    let attempt = record(&ctx, "attempt", &msg.id).await?;
    if attempt <= msg.fail_times {
        return Err(Error::unavailable(format!("planned failure {attempt}")));
    }
    record(&ctx, "message", &msg.id).await?;
    Ok(())
}

#[schedule(cron = "0 0 1 1 *", run = once_globally)]
async fn yearly(ctx: Ctx, tick: Tick) -> Result<()> {
    record(&ctx, "tick", &tick.name).await?;
    // the portable deadline: 14 minutes after the run started
    let left = tick.time_left(ctx.now());
    if left > Duration::from_secs(13 * 60) && left <= rondine::limits::MAX_TICK_DURATION {
        record(&ctx, "tick", "deadline-ok").await?;
    }
    Ok(())
}

/// One of everything a workflow can do, twice, with a history that needs more than one row.
#[workflow]
async fn rn_flow(wf: Wf, start: i64) -> Result<i64> {
    let parts = wf.all((0..4).map(|i| wf.step("part", move |_| async move { Ok((i, "x".repeat(12_000))) }))).await?;
    let mut sum = start + parts.iter().map(|(i, _)| i).sum::<i64>();
    sum += wf
        .step("flaky", |s| async move {
            record(&s, "step", s.key()).await?;
            if s.attempt() < 2 { Err(Error::unavailable("planned failure")) } else { Ok(10) }
        })
        .backoff(Duration::from_millis(100), Duration::from_secs(1))
        .await?;
    wf.sleep("nap", Duration::from_secs(1)).await;
    sum += wf.child(rn_child, &format!("{}-{}", wf.id(), wf.round()), &100).await?;
    sum += wf.event::<i64>("add").await?;
    if wf.round() == 0 { wf.restart(&sum) } else { Ok(sum) }
}

#[workflow]
async fn rn_child(wf: Wf, n: i64) -> Result<i64> {
    wf.step("double", move |_| async move { Ok(n * 2) }).await
}

/// Pause between the events of `/rn/events`.
pub const STREAM_GAP: Duration = Duration::from_millis(500);

/// Three SSE events, [`STREAM_GAP`] apart, resuming after `Last-Event-ID`.
#[endpoint(GET "/rn/events")]
async fn rn_events(ctx: Ctx, last: LastEventId) -> Sse<impl Stream<Item = Event>> {
    let first = last.0.and_then(|id| id.parse::<u32>().ok()).map_or(1, |n| n + 1);
    Sse::new(rondine::stream::unfold(first, move |n| {
        let ctx = ctx.clone();
        async move {
            if n > 3 {
                return None;
            }
            if n > first {
                ctx.sleep(STREAM_GAP).await;
            }
            Some((Event::data(format!("event {n}")).id(n.to_string()), n + 1))
        }
    }))
}

/// A buffered response on the same HTTP path as the stream.
#[endpoint(GET "/rn/hello")]
async fn rn_hello(ctx: Ctx) -> Json<serde_json::Value> {
    Json(serde_json::json!({ "greeting": ctx.var("RN_GREETING") }))
}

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
        .secret(SECRET_NAME)
        .endpoints(endpoints![rn_events, rn_hello])
        .tables(tables![Item, Seen, Bank, Login])
        .bucket::<Files>()
        .bucket::<OtherFiles>()
        .on_change(item_changed)
        .on_change(login_changed)
        .on_message(ping)
        .schedule(yearly)
        .workflows(workflows![rn_flow, rn_child])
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
    fetch_outbound,
    docs_versions_monotonic,
    workflows,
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
            panic!("{} of {} conformance checks failed:\n{}", self.failed.len(), CHECKS.len(), list.join("\n"));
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
    let mut report = Report::default();
    for (name, check) in CHECKS {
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

async fn docs_crud(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let a = Item::new("g", "a", "red", 1);
    t.insert(&a).await.map_err(e2s)?;
    let got = t.get(&a.key()).await.map_err(e2s)?.ok_or("inserted item not found")?;
    ensure!(*got == a, "read back {:?}, wrote {:?}", *got, a);
    kind(t.insert(&a).await, ErrorKind::Conflict)?;
    let mut b = a.clone();
    b.note = "changed".into();
    t.put(&b).await.map_err(e2s)?;
    ensure!(t.get(&a.key()).await.map_err(e2s)?.map(Doc::into_inner) == Some(b), "put did not replace the item");
    t.delete(&a.key()).await.map_err(e2s)?;
    ensure!(t.get(&a.key()).await.map_err(e2s)?.is_none(), "deleted item is still visible");
    t.delete(&a.key()).await.map_err(e2s)?; // idempotent
    t.insert(&a).await.map_err(e2s)?; // insert after delete works
    Ok(Outcome::Passed)
}

async fn docs_conditional_writes(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let a = Item::new("g", "a", "red", 1);
    t.insert(&a).await.map_err(e2s)?;
    let mut first = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    let stale = first.clone();
    first.note = "v2".into();
    let meta = t.replace(&first).await.map_err(e2s)?;
    ensure!(meta.etag != stale.meta().etag, "etag did not change on write");
    kind(t.replace(&stale).await, ErrorKind::PreconditionFailed)?;
    Ok(Outcome::Passed)
}

async fn docs_update(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let a = Item::new("g", "a", "red", 1);
    t.insert(&a).await.map_err(e2s)?;
    let d = t.update(&a.key(), |i| i.rank = 7).await.map_err(e2s)?;
    ensure!(d.rank == 7, "update result has rank {}", d.rank);
    ensure!(t.get(&a.key()).await.map_err(e2s)?.map(|d| d.rank) == Some(7), "update not stored");
    kind(t.update(&Item::key(&"g".into(), &"missing".into()), |_| ()).await, ErrorKind::NotFound)?;
    kind(t.update(&a.key(), |i| i.id = "other".into()).await, ErrorKind::Invalid)?;
    kind(t.update(&a.key(), |_| Err::<(), _>(Error::conflict("domain rule"))).await, ErrorKind::Conflict)?;
    Ok(Outcome::Passed)
}

async fn docs_query_partition(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    for id in ["a", "b", "c", "d", "e", "x1", "x2"] {
        t.insert(&Item::new("g", id, "red", 1)).await.map_err(e2s)?;
    }
    t.insert(&Item::new("other", "a", "red", 1)).await.map_err(e2s)?;
    let ids = |p: &Page<Doc<Item>>| p.items.iter().map(|d| d.id.clone()).collect::<Vec<_>>();
    let g = || Item::partition(&"g".to_owned());

    let p1 = t.query(g()).limit(3).await.map_err(e2s)?;
    ensure!(ids(&p1) == ["a", "b", "c"], "first page was {:?}", ids(&p1));
    ensure!(p1.cursor.is_some(), "first page has no cursor");
    let p2 = t.query(g()).limit(3).cursor(p1.cursor).await.map_err(e2s)?;
    ensure!(ids(&p2) == ["d", "e", "x1"], "second page was {:?}", ids(&p2));
    let p3 = t.query(g()).limit(3).cursor(p2.cursor).await.map_err(e2s)?;
    ensure!(ids(&p3) == ["x2"] && p3.cursor.is_none(), "last page was {:?} cursor {:?}", ids(&p3), p3.cursor);

    let desc = t.query(g()).desc().limit(2).await.map_err(e2s)?;
    ensure!(ids(&desc) == ["x2", "x1"], "descending page was {:?}", ids(&desc));
    let gt = t.query(g()).sort_key(SortKey::gt("d")).await.map_err(e2s)?;
    ensure!(ids(&gt) == ["e", "x1", "x2"], "gt(d) gave {:?}", ids(&gt));
    let between = t.query(g()).sort_key(SortKey::between("b", "d")).await.map_err(e2s)?;
    ensure!(ids(&between) == ["b", "c", "d"], "between(b, d) gave {:?}", ids(&between));
    let prefix = t.query(g()).sort_key(SortKey::begins_with("x")).await.map_err(e2s)?;
    ensure!(ids(&prefix) == ["x1", "x2"], "begins_with(x) gave {:?}", ids(&prefix));

    let all: Vec<_> = t.query(g()).limit(2).stream().try_collect().await.map_err(e2s)?;
    ensure!(all.len() == 7, "stream returned {} items, expected 7", all.len());
    Ok(Outcome::Passed)
}

async fn docs_query_index(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    t.insert(&Item::new("g1", "a", "red", 30)).await.map_err(e2s)?;
    t.insert(&Item::new("g2", "b", "red", -5)).await.map_err(e2s)?;
    t.insert(&Item::new("g1", "c", "blue", 10)).await.map_err(e2s)?;
    t.insert(&Item::new("g3", "d", "red", 10)).await.map_err(e2s)?;
    let red = || Item::by_color(&"red".to_owned());
    let ranks = |p: &Page<Doc<Item>>| p.items.iter().map(|d| d.rank).collect::<Vec<_>>();

    let all = t.query(red()).await.map_err(e2s)?;
    ensure!(ranks(&all) == [-5, 10, 30], "index order by rank was {:?}", ranks(&all));
    let p1 = t.query(red()).limit(2).await.map_err(e2s)?;
    let p2 = t.query(red()).limit(2).cursor(p1.cursor.clone()).await.map_err(e2s)?;
    ensure!(ranks(&p1) == [-5, 10] && ranks(&p2) == [30], "index pages were {:?} / {:?}", ranks(&p1), ranks(&p2));
    let ge = t.query(red()).sort_key(SortKey::ge(&10i64)).await.map_err(e2s)?;
    ensure!(ranks(&ge) == [10, 30], "index ge(10) gave {:?}", ranks(&ge));

    t.update(&Item::key(&"g1".into(), &"a".into()), |i| i.color = "blue".into()).await.map_err(e2s)?;
    t.delete(&Item::key(&"g2".into(), &"b".into())).await.map_err(e2s)?;
    let after = t.query(red()).await.map_err(e2s)?;
    ensure!(ranks(&after) == [10], "index after update and delete was {:?}", ranks(&after));
    Ok(Outcome::Passed)
}

async fn docs_batch(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let g = "g".to_owned();
    t.insert(&Item::new("g", "old", "red", 1)).await.map_err(e2s)?;
    t.batch(Item::partition(&g))
        .put(&Item::new("g", "a", "red", 1))
        .put(&Item::new("g", "b", "red", 2))
        .delete(&Item::key(&g, &"old".into()))
        .commit()
        .await
        .map_err(e2s)?;
    let ids: Vec<String> = t.query(Item::partition(&g)).await.map_err(e2s)?.items.into_iter().map(|d| d.into_inner().id).collect();
    ensure!(ids == ["a", "b"], "after batch the partition holds {ids:?}");

    // atomic: the failing insert rolls back the put before it
    let r = t
        .batch(Item::partition(&g))
        .put(&Item::new("g", "c", "red", 3))
        .insert(&Item::new("g", "a", "red", 1))
        .commit()
        .await;
    kind(r, ErrorKind::Conflict)?;
    ensure!(t.get(&Item::key(&g, &"c".into())).await.map_err(e2s)?.is_none(), "a failed batch was partly applied");

    kind(t.batch(Item::partition(&g)).put(&Item::new("other", "x", "red", 1)).commit().await, ErrorKind::Invalid)?;
    let mut big = t.batch(Item::partition(&g));
    for i in 0..26 {
        big = big.put(&Item::new("g", &format!("n{i:02}"), "red", i));
    }
    kind(big.commit().await, ErrorKind::LimitExceeded)?;
    Ok(Outcome::Passed)
}

async fn docs_batch_patch(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let g = "g".to_owned();
    let batch = || t.batch(Item::partition(&g));
    let (a, b) = (Item::new("g", "bp-a", "red", 1), Item::new("g", "bp-b", "red", 2));
    batch().insert(&a).insert(&b).commit().await.map_err(e2s)?;
    let read = t.get(&b.key()).await.map_err(e2s)?.ok_or("missing")?;

    // a patch, a patch of a new document, an insert and a delete of an unchanged document
    let new = Item::new("g", "bp-new", "red", 7);
    let metas = batch()
        .patch(&a.key(), |p| p.when(rondine::field!(Item::count).lt(&5)).add(rondine::field!(Item::count), 2).set(rondine::field!(Item::note), &"patched".to_owned()))
        .patch(&new.key(), |p| p.or_insert(&new).add(rondine::field!(Item::count), 3))
        .insert(&Item::new("g", "bp-c", "red", 3))
        .delete_unchanged(&read)
        .commit()
        .await
        .map_err(e2s)?;
    let now = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing after a patch in a batch")?;
    ensure!(now.count == 2 && now.note == "patched" && now.color == "red", "after the batch: {:?}", *now);
    ensure!(metas.len() == 4 && now.meta().etag == metas[0].etag, "the batch returned other versions: {metas:?}, stored {:?}", now.meta());
    ensure!(t.get(&new.key()).await.map_err(e2s)?.is_some_and(|d| d.count == 3), "or_insert in a batch");
    ensure!(t.get(&b.key()).await.map_err(e2s)?.is_none(), "delete_unchanged left the document");
    let red = t.query(Item::by_color(&"red".to_owned())).await.map_err(e2s)?;
    ensure!(red.items.iter().any(|d| d.id == "bp-a" && d.count == 2) && red.items.iter().any(|d| d.id == "bp-new"), "index after patches in a batch: {:?}", red.items);
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "change", "upsert/g/bp-a/patched").await.map_err(e2s)?.is_some(), "a patch in a batch did not reach the change feed");

    // each reason to fail, and nothing of the batch happens
    let c = Item::new("g", "bp-c", "red", 3);
    let old = t.get(&c.key()).await.map_err(e2s)?.ok_or("missing")?;
    t.patch(&c.key()).add(rondine::field!(Item::count), 1).await.map_err(e2s)?;
    let first = || batch().patch(&a.key(), |p| p.add(rondine::field!(Item::count), 100));
    kind(first().patch(&c.key(), |p| p.when(rondine::field!(Item::count).gt(&50)).add(rondine::field!(Item::count), 1)).commit().await, ErrorKind::PreconditionFailed)?;
    kind(first().patch(&b.key(), |p| p.add(rondine::field!(Item::count), 1)).commit().await, ErrorKind::NotFound)?;
    kind(first().delete_unchanged(&old).commit().await, ErrorKind::PreconditionFailed)?;
    kind(first().insert(&c).commit().await, ErrorKind::Conflict)?;
    kind(first().patch(&c.key(), |p| p).commit().await, ErrorKind::Invalid)?;
    kind(first().put(&a).commit().await, ErrorKind::Invalid)?; // the same document twice
    kind(t.delete_unchanged(&old).await, ErrorKind::PreconditionFailed)?;
    let now = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(now.count == 2, "a failed batch was partly applied: {:?}", *now);
    Ok(Outcome::Passed)
}

/// Transfers between two accounts at the same time: nothing is lost, and no account goes below zero.
async fn docs_transfers(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let g = "transfers".to_owned();
    let (a, b) = (Item::new("transfers", "a", "red", 1), Item::new("transfers", "b", "red", 1));
    let field = || rondine::field!(Item::count);
    t.batch(Item::partition(&g)).insert(&a).insert(&b).commit().await.map_err(e2s)?;
    t.patch(&a.key()).set(field(), &10).await.map_err(e2s)?;
    t.patch(&b.key()).set(field(), &10).await.map_err(e2s)?;
    let transfer = |i: usize| {
        let (from, to) = if i % 4 == 0 { (b.key(), a.key()) } else { (a.key(), b.key()) };
        let batch = t.batch(Item::partition(&g)).patch(&from, |p| p.when(field().ge(&3)).add(field(), -3)).patch(&to, |p| p.add(field(), 3));
        async move { batch.commit().await }
    };
    let done = futures::future::join_all((0..16).map(transfer)).await;
    let mut moved = 0;
    for (i, r) in done.iter().enumerate() {
        match r {
            Ok(_) => moved += if i % 4 == 0 { 3 } else { -3 },
            Err(e) if e.kind() == ErrorKind::PreconditionFailed => {}
            Err(e) => return Err(format!("a transfer failed: {e}")),
        }
    }
    let count = |d: Option<rondine::entity::Doc<Item>>| d.map_or(-1, |d| d.count);
    let (a, b) = (count(t.get(&a.key()).await.map_err(e2s)?), count(t.get(&b.key()).await.map_err(e2s)?));
    ensure!(a >= 0 && b >= 0 && a + b == 20 && a == 10 + moved, "after the transfers: {a} and {b}, {moved} moved");
    Ok(Outcome::Passed)
}

/// Accounts, transfers and a counter share a table: one batch changes them together.
async fn docs_kinds(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Bank>();
    let bank = "b1".to_owned();
    let account = |id: u32, balance| Bank::Account { bank: "b1".into(), id, owner: "ada".into(), balance };
    let start = t.batch(Bank::partition(&bank)).insert(&Bank::Info { bank: bank.clone(), transfers: 0 }).insert(&account(1, 100)).insert(&account(2, 0));
    start.commit().await.map_err(e2s)?;
    let transfer = |id: u32, amount: i64| {
        t.batch(Bank::partition(&bank))
            .patch(&Bank::account_key(&bank, &1), |p| p.when(rondine::field!(Bank::Account.balance).ge(&amount)).add(rondine::field!(Bank::Account.balance), -amount))
            .patch(&Bank::account_key(&bank, &2), |p| p.add(rondine::field!(Bank::Account.balance), amount))
            .patch(&Bank::info_key(&bank), |p| p.add(rondine::field!(Bank::Info.transfers), 1))
            .insert(&Bank::BankTransfer { bank: bank.clone(), id, from: 1, to: 2, amount })
            .commit()
    };
    transfer(1, 70).await.map_err(e2s)?;
    kind(transfer(2, 70).await, ErrorKind::PreconditionFailed)?;
    // the same number in two kinds, and every kind comes back as what it is
    let all = t.query(Bank::partition(&bank)).await.map_err(e2s)?;
    let all: Vec<Bank> = all.items.into_iter().map(|d| d.into_inner()).collect();
    let made = Bank::BankTransfer { bank: bank.clone(), id: 1, from: 1, to: 2, amount: 70 };
    ensure!(all == [account(1, 30), account(2, 70), made.clone(), Bank::Info { bank: bank.clone(), transfers: 1 }], "the partition: {all:?}");
    let only = t.query(Bank::partition(&bank)).sort_key(Bank::bank_transfer_keys()).await.map_err(e2s)?;
    ensure!(only.items.len() == 1 && *only.items[0] == made, "only transfers: {:?}", only.items);
    let owned = t.query(Bank::by_owner(&"ada".to_owned())).await.map_err(e2s)?;
    ensure!(owned.items.len() == 2, "the index has only accounts: {:?}", owned.items);
    kind(t.patch(&Bank::info_key(&bank)).add(rondine::field!(Bank::Account.balance), 1).await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}

/// The app reads what it wrote, the table never has it in plain text, and change handlers get the values too.
async fn docs_encrypted(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let (t, raw) = (ctx.table::<Login>(), ctx.table::<StoredLogin>());
    let login = |site: &str, password: &str| Login { customer: "ada".into(), site: site.into(), password: password.into(), recovery: Some(vec!["blue-fish".to_owned()].into()) };
    let (a, b) = (login("a", "hunter2"), login("b", "hunter2"));
    t.insert(&a).await.map_err(e2s)?;
    t.batch(Login::partition(&a.customer)).insert(&b).insert(&Login { recovery: None, ..login("c", "third") }).commit().await.map_err(e2s)?;

    let read = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(*read == a, "read back something else");
    let all = t.query(Login::partition(&a.customer)).await.map_err(e2s)?;
    ensure!(all.items.len() == 3 && *all.items[1] == b && all.items[2].recovery.is_none(), "the query returned something else");
    let many = t.get_many(&[b.key(), a.key()]).await.map_err(e2s)?;
    ensure!(many.iter().flatten().map(|d| d.site.as_str()).eq(["b", "a"]) && many.iter().flatten().all(|d| d.password.expose() == "hunter2"), "get_many");

    let stored = async |l: &Login| raw.get(&StoredLogin::key(&l.customer, &l.site)).await.map_err(e2s)?.ok_or("missing".to_owned());
    let (sa, sb) = (stored(&a).await?, stored(&b).await?);
    let text = serde_json::to_string(&*sa).unwrap_or_default();
    ensure!(!text.contains("hunter2") && !text.contains("blue-fish"), "stored in plain text: {text}");
    ensure!(sa.password != sb.password, "the same value has to look different each time");

    // patches, alone and in a batch, with a new document too
    let field = || rondine::field!(Login::password);
    let patched = t.patch(&a.key()).when(field().exists()).set(field(), &"second".into()).await.map_err(e2s)?;
    ensure!(patched.password.expose() == "second" && patched.recovery == a.recovery, "after a patch");
    let d = login("d", "first");
    t.batch(Login::partition(&a.customer)).patch(&d.key(), |p| p.or_insert(&d).set(field(), &"fourth".into())).commit().await.map_err(e2s)?;
    let read = t.get(&d.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(read.password.expose() == "fourth" && read.recovery == d.recovery, "after a patch in a batch");
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "login", "a-second").await.map_err(e2s)?.is_some(), "a change handler has to get the value");

    // what was stored before the field was encrypted stays readable, and is encrypted when it is written again
    raw.put(&StoredLogin { password: "old".into(), recovery: serde_json::Value::Null, ..(*sb).clone() }).await.map_err(e2s)?;
    let old = t.get(&b.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(old.password.expose() == "old", "a value from before");
    t.replace(&old).await.map_err(e2s)?;
    ensure!(stored(&b).await?.password.is_object(), "not encrypted after a new write");
    Ok(Outcome::Passed)
}

async fn docs_ttl(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let mut expired = Item::new("g", "expired", "red", 1);
    expired.expires_at = Some(ctx.now() - 1.seconds());
    t.put(&expired).await.map_err(e2s)?;
    ensure!(t.get(&expired.key()).await.map_err(e2s)?.is_none(), "an expired item is visible");
    let n = t.query(Item::partition(&"g".to_owned())).await.map_err(e2s)?.items.len();
    ensure!(n == 0, "a query returned {n} expired item(s)");

    let mut later = Item::new("g", "later", "red", 1);
    later.expires_at = Some(ctx.now() + 60.seconds());
    t.put(&later).await.map_err(e2s)?;
    ensure!(t.get(&later.key()).await.map_err(e2s)?.is_some(), "an item that expires later is not visible");
    if !h.advance(61.seconds()) {
        return Ok(Outcome::Skipped("adapter cannot move time"));
    }
    ensure!(t.get(&later.key()).await.map_err(e2s)?.is_none(), "item still visible after its TTL");
    Ok(Outcome::Passed)
}

async fn docs_limits(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let mut big = Item::new("g", "big", "red", 1);
    big.note = "x".repeat(rondine::limits::MAX_DOC_BYTES);
    kind(t.put(&big).await, ErrorKind::LimitExceeded)?;
    kind(t.put(&Item::new("g", "bad\u{1}key", "red", 1)).await, ErrorKind::Invalid)?;
    kind(t.put(&Item::new("", "a", "red", 1)).await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}

async fn blobs_basic(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let files = ctx.bucket::<Files>();
    let r = files.put("dir/a.txt", "hello").content_type("text/plain").await.map_err(e2s)?;
    ensure!(r.bucket == "rn-files" && r.key == "dir/a.txt", "unexpected ref {r:?}");
    files.put("dir/b.txt", "world").await.map_err(e2s)?;
    files.put("other/c.txt", "!").await.map_err(e2s)?;
    let blob = files.get(&r).await.map_err(e2s)?;
    ensure!(&blob.bytes[..] == b"hello", "read back {:?}", blob.bytes);
    ensure!(blob.content_type.as_deref() == Some("text/plain"), "content type was {:?}", blob.content_type);
    let listed: Vec<String> = files.list("dir/", None).await.map_err(e2s)?.items.into_iter().map(|i| i.key).collect();
    ensure!(listed == ["dir/a.txt", "dir/b.txt"], "list(dir/) gave {listed:?}");
    let url = files.presign_get(&r, 5.minutes()).await.map_err(e2s)?;
    ensure!(url.starts_with("http"), "presigned URL was {url:?}");
    let upload = files.presign_put("dir/upload.bin", 5.minutes()).await.map_err(e2s)?;
    ensure!(upload.method == "PUT" && upload.url.starts_with("http"), "presigned upload was {upload:?}");
    ensure!(upload.expires_at > ctx.now(), "presigned upload already expired: {upload:?}");
    files.delete(&r).await.map_err(e2s)?;
    kind(files.get(&r).await, ErrorKind::NotFound)?;
    kind(files.put("/abs", "x").await, ErrorKind::Invalid)?;
    kind(files.put("a/../b", "x").await, ErrorKind::Invalid)?;
    let foreign = ctx.bucket::<OtherFiles>().put("x.txt", "x").await.map_err(e2s)?;
    kind(files.get(&foreign).await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}

fn ping_msg(id: &str, fail_times: u32) -> Ping {
    Ping { id: id.into(), fail_times, padding: String::new() }
}

async fn queue_delivery(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    ctx.send(ping_msg("p1", 0)).await.map_err(e2s)?;
    ctx.send(ping_msg("p2", 0)).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "message", "p1").await.map_err(e2s)?.is_some(), "message p1 was not delivered");
    ensure!(seen(&ctx, "message", "p2").await.map_err(e2s)?.is_some(), "message p2 was not delivered");
    Ok(Outcome::Passed)
}

async fn queue_retry(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    ctx.send(ping_msg("flaky", 1)).await.map_err(e2s)?;
    ctx.send(ping_msg("broken", 99)).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    for _ in 0..6 {
        if !h.advance(61.seconds()) {
            return Ok(Outcome::Skipped("adapter cannot move time"));
        }
        h.drain().await.map_err(e2s)?;
    }
    ensure!(seen(&ctx, "message", "flaky").await.map_err(e2s)?.is_some(), "a message that failed once was not retried");
    let attempts = seen(&ctx, "attempt", "broken").await.map_err(e2s)?.unwrap_or(0);
    ensure!(attempts == 3, "a failing message was attempted {attempts} times, max_attempts is 3");
    Ok(Outcome::Passed)
}

async fn queue_limits(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let mut big = ping_msg("big", 0);
    big.padding = "x".repeat(rondine::limits::MAX_MESSAGE_BYTES);
    kind(ctx.send(big).await, ErrorKind::LimitExceeded)?;
    kind(ctx.send_delayed(ping_msg("late", 0), 16.minutes()).await, ErrorKind::LimitExceeded)?;
    Ok(Outcome::Passed)
}

async fn change_feed(h: Arc<dyn Harness>) -> R {
    // contract: the latest version of every changed document arrives (deletes included);
    // intermediate versions may be skipped
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let mut a = Item::new("g", "a", "red", 1);
    a.note = "v1".into();
    t.insert(&a).await.map_err(e2s)?;
    a.note = "v2".into();
    t.put(&a).await.map_err(e2s)?;
    let mut b = Item::new("g", "b", "red", 1);
    b.note = "only".into();
    t.insert(&b).await.map_err(e2s)?;
    let c = Item::new("g", "c", "red", 1);
    t.insert(&c).await.map_err(e2s)?;
    t.delete(&c.key()).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    for id in ["upsert/g/a/v2", "upsert/g/b/only", "delete/g/c"] {
        ensure!(seen(&ctx, "change", id).await.map_err(e2s)?.is_some(), "change `{id}` was not delivered");
    }
    // a change made in a later batch is delivered too
    a.note = "v3".into();
    t.put(&a).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "change", "upsert/g/a/v3").await.map_err(e2s)?.is_some(), "a later change was not delivered");
    Ok(Outcome::Passed)
}

async fn change_trace(h: Arc<dyn Harness>) -> R {
    // a change handler continues the trace of the write, however the write was made
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let (put, patched, deleted) = (Item::new("g", "put", "red", 1), Item::new("g", "patched", "red", 1), Item::new("g", "deleted", "red", 1));
    t.batch(Item::partition(&"g".to_owned())).insert(&put).insert(&patched).insert(&deleted).commit().await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    let trace = ctx.trace().id();
    let count = |id: &'static str| {
        let (ctx, trace) = (ctx.clone(), trace.clone());
        async move { seen(&ctx, "change-trace", &format!("g/{id}/{trace}")).await.map(|n| n.unwrap_or(0)).map_err(e2s) }
    };
    for id in ["put", "patched", "deleted"] {
        ensure!(count(id).await? > 0, "the change of `{id}` in a batch lost its trace");
    }
    let before = (count("put").await?, count("patched").await?, count("deleted").await?);
    t.put(&put).await.map_err(e2s)?;
    t.patch(&patched.key()).set(field!(Item::note), &"new".to_owned()).await.map_err(e2s)?;
    t.delete(&deleted.key()).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    ensure!(count("put").await? > before.0, "a put lost its trace");
    ensure!(count("patched").await? > before.1, "a patch lost its trace");
    ensure!(count("deleted").await? > before.2, "a delete lost its trace");
    Ok(Outcome::Passed)
}

async fn schedule_tick(h: Arc<dyn Harness>) -> R {
    h.tick("yearly").await.map_err(e2s)?;
    ensure!(seen(&h.ctx(), "tick", "yearly").await.map_err(e2s)?.is_some(), "schedule did not run");
    ensure!(seen(&h.ctx(), "tick", "deadline-ok").await.map_err(e2s)?.is_some(), "the tick's deadline is not 14 minutes after it started");
    kind(h.tick("missing").await, ErrorKind::NotFound)?;
    Ok(Outcome::Passed)
}

async fn replication_apply(h: Arc<dyn Harness>) -> R {
    use rondine::entity::{Hlc, IndexKey};
    use rondine::store::ReplicatedWrite;
    let ctx = h.ctx();
    let docs = ctx.platform().docs();
    let t = ctx.table::<Item>();
    let item = Item::new("g", "r1", "green", 4);
    let remote_ms = ctx.now().as_millis() + 60_000;
    let write = |note: &str, millis: i64, deleted: bool| {
        let mut v = item.clone();
        v.note = note.into();
        ReplicatedWrite {
            table: "rn-items".into(),
            pk: "g".into(),
            sk: "r1".into(),
            body: if deleted { None } else { Some(serde_json::to_value(&v).expect("serializes")) },
            meta: Meta {
                etag: format!("remote-{millis}"),
                version: Hlc { millis, counter: 0 },
                origin: "elsewhere".into(),
                updated_at: Timestamp::from_millis(millis),
                deleted,
                trace: None,
            },
            indexes: vec![IndexKey { index: "by_color".into(), pk: "green".into(), sk: 4i64.key_part() }],
            expires_at: None,
        }
    };

    ensure!(docs.apply_replicated(write("remote", remote_ms, false)).await.map_err(e2s)?, "a new replicated write was not applied");
    let got = t.get(&item.key()).await.map_err(e2s)?.ok_or("replicated item not found")?;
    ensure!(got.note == "remote" && got.meta().origin == "elsewhere", "replicated item is {:?} from {}", got.note, got.meta().origin);
    let by_color = t.query(Item::by_color(&"green".to_owned())).await.map_err(e2s)?;
    ensure!(by_color.items.len() == 1, "replicated index entry missing");

    ensure!(!docs.apply_replicated(write("older", remote_ms - 1, false)).await.map_err(e2s)?, "an older replicated write was applied");
    ensure!(t.get(&item.key()).await.map_err(e2s)?.map(|d| d.note.clone()) == Some("remote".into()), "an older write replaced a newer one");

    // writes from other regions do not reach handlers registered for local writes only
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "change", "upsert/g/r1/remote").await.map_err(e2s)?.is_none(), "a local-only handler saw a remote write");

    // the local clock moved past the remote version, so a local write now wins
    let mut local = item.clone();
    local.note = "local".into();
    let meta = t.put(&local).await.map_err(e2s)?;
    ensure!(meta.version > Hlc { millis: remote_ms, counter: 0 }, "local write {:?} is older than the remote version it followed", meta.version);

    ensure!(docs.apply_replicated(write("", remote_ms + 120_000, true)).await.map_err(e2s)?, "a newer replicated delete was not applied");
    ensure!(t.get(&item.key()).await.map_err(e2s)?.is_none(), "item visible after a replicated delete");
    Ok(Outcome::Passed)
}

async fn config_and_secrets(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let greeting = ctx.var("RN_GREETING");
    ensure!(greeting.as_deref() == Some("hello"), "variable default not applied: {greeting:?}");
    let token = ctx.secret(SECRET_NAME).await.map_err(e2s)?;
    ensure!(token == SECRET_VALUE, "secret has the wrong value");
    // a missing secret is a misconfiguration: an internal error (a 500 for clients), not a 404
    kind(ctx.secret("RN_NOT_DECLARED").await, ErrorKind::Internal)?;
    Ok(Outcome::Passed)
}

/// SSE events reach the client as they are written, `Last-Event-ID` resumes the stream, and a
/// buffered response still works on the same path.
async fn http_streaming(h: Arc<dyn Harness>) -> R {
    if h.http(RawRequest::get("/rn/hello")).await.is_none() {
        return Ok(Outcome::Skipped("the harness has no HTTP client"));
    }
    let send = |req| {
        let h = h.clone();
        async move { h.http(req).await.unwrap_or_else(|| Err(Error::internal("no HTTP client"))) }
    };
    check_http(send).await?;
    Ok(Outcome::Passed)
}

/// The HTTP checks, for harnesses that reach the app only from outside (such as a test that
/// drives a local Workers runtime over HTTP): `send` makes one request and records it.
pub async fn check_http<F, Fut>(send: F) -> std::result::Result<(), String>
where
    F: Fn(RawRequest) -> Fut,
    Fut: Future<Output = Result<HttpTrace>>,
{
    let t = send(RawRequest::get("/rn/events")).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::OK, "stream answered {}", t.status);
    let ct = t.headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or_default();
    ensure!(ct.starts_with("text/event-stream"), "stream content-type is `{ct}`");
    let events = sse_data(&t.body());
    ensure!(events == ["event 1", "event 2", "event 3"], "stream carried {events:?}");
    let first = t.arrival_of("event 1").ok_or("event 1 missing")?;
    let last = t.arrival_of("event 3").ok_or("event 3 missing")?;
    // two gaps of 500 ms: a buffered response would deliver everything at once
    ensure!(
        last.saturating_sub(first) >= STREAM_GAP + STREAM_GAP / 5,
        "the events arrived together ({first:?} and {last:?}): the response was buffered, not streamed"
    );

    let resumed = send(RawRequest::get("/rn/events").header("last-event-id", "2")).await.map_err(e2s)?;
    let events = sse_data(&resumed.body());
    ensure!(events == ["event 3"], "after Last-Event-ID 2 the stream carried {events:?}");

    let hello = send(RawRequest::get("/rn/hello")).await.map_err(e2s)?;
    ensure!(hello.status == StatusCode::OK, "buffered endpoint answered {}", hello.status);
    let body: serde_json::Value = serde_json::from_slice(&hello.body()).map_err(|e| format!("buffered body: {e}"))?;
    ensure!(body["greeting"] == "hello", "buffered endpoint answered {body}");
    check_cors(&send).await
}

/// The allowed website may call the API from a browser: preflights are answered, and responses
/// (errors and streams too) carry the CORS headers. Other websites get none.
async fn check_cors<F, Fut>(send: &F) -> std::result::Result<(), String>
where
    F: Fn(RawRequest) -> Fut,
    Fut: Future<Output = Result<HttpTrace>>,
{
    let value = |t: &HttpTrace, name: &str| {
        let all: Vec<String> = t.headers.get_all(name).iter().map(|v| v.to_str().unwrap_or_default().to_owned()).collect();
        all.join(", ")
    };
    let preflight = |origin: &str| {
        RawRequest::new(Method::OPTIONS, "/rn/hello")
            .header("origin", origin)
            .header("access-control-request-method", "GET")
            .header("access-control-request-headers", "authorization,x-custom")
    };
    let t = send(preflight(ALLOWED_ORIGIN)).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::NO_CONTENT, "the preflight answered {}", t.status);
    ensure!(value(&t, "access-control-allow-origin") == ALLOWED_ORIGIN, "the preflight allowed `{}`", value(&t, "access-control-allow-origin"));
    ensure!(value(&t, "access-control-allow-methods") == "GET", "the preflight allowed methods `{}`", value(&t, "access-control-allow-methods"));
    let headers = value(&t, "access-control-allow-headers");
    ensure!(headers.contains("authorization") && headers.contains("x-custom"), "the preflight allowed headers `{headers}`");

    for path in ["/rn/hello", "/rn/events", "/rn/missing"] {
        let t = send(RawRequest::get(path).header("origin", ALLOWED_ORIGIN)).await.map_err(e2s)?;
        // exactly once: browsers refuse a repeated header
        ensure!(value(&t, "access-control-allow-origin") == ALLOWED_ORIGIN, "{path} allowed `{}`", value(&t, "access-control-allow-origin"));
        ensure!(value(&t, "vary").to_lowercase().contains("origin"), "{path} has no `Vary: Origin`");
    }

    let other = "https://other.example.com";
    for req in [preflight(other), RawRequest::get("/rn/hello").header("origin", other)] {
        let t = send(req).await.map_err(e2s)?;
        ensure!(!t.headers.contains_key("access-control-allow-origin"), "a website that isn't allowed got CORS headers");
    }
    Ok(())
}

/// The `data:` payloads of an SSE body, in order.
fn sse_data(body: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(body)
        .split("\n\n")
        .filter_map(|event| {
            let data: Vec<&str> = event.lines().filter_map(|l| l.strip_prefix("data: ")).collect();
            (!data.is_empty()).then(|| data.join("\n"))
        })
        .collect()
}

/// Server-side updates: conditions, set, add, or_insert, and the change feed.
async fn docs_patch(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let a = Item::new("g", "p1", "red", 1);
    kind(t.patch(&a.key()).add(rondine::field!(Item::count), 1).await, ErrorKind::NotFound)?;
    t.insert(&a).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    let before = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;

    let patched = t
        .patch(&a.key())
        .when(rondine::field!(Item::color).eq(&"red".to_owned()))
        .when(rondine::field!(Item::count).eq(&0))
        .set(rondine::field!(Item::note), &"patched".to_owned())
        .add(rondine::field!(Item::count), 5)
        .await
        .map_err(e2s)?;
    ensure!(patched.note == "patched" && patched.count == 5, "patch returned {:?}", *patched);
    ensure!(patched.meta().etag != before.meta().etag, "a patch must produce a new etag");
    ensure!(patched.meta().version > before.meta().version, "a patch must produce a newer version");
    let read = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing after patch")?;
    ensure!(read.note == "patched" && read.count == 5 && read.color == "red", "read back {:?}", *read);

    // a failed condition changes nothing
    let failed = t.patch(&a.key()).when(rondine::field!(Item::count).gt(&100)).add(rondine::field!(Item::count), 1).await;
    kind(failed, ErrorKind::PreconditionFailed)?;
    kind(t.patch(&a.key()).when(rondine::field!(Item::note).missing()).add(rondine::field!(Item::count), 1).await, ErrorKind::PreconditionFailed)?;
    let read = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(read.count == 5, "a failed patch changed the document: {:?}", *read);

    // negative adds, and the index entry still points at the document
    t.patch(&a.key()).add(rondine::field!(Item::count), -7).await.map_err(e2s)?;
    let page = t.query(Item::by_color(&"red".to_owned())).await.map_err(e2s)?;
    ensure!(page.items.iter().any(|d| d.id == "p1" && d.count == -2), "index query after patches: {:?}", page.items);

    // or_insert creates the document first
    let b = Item::new("g", "p2", "blue", 2);
    let created = t.patch(&b.key()).or_insert(&b).add(rondine::field!(Item::count), 3).await.map_err(e2s)?;
    ensure!(created.count == 3 && created.color == "blue", "or_insert gave {:?}", *created);

    // patches reach the change feed like any write
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "change", "upsert/g/p1/patched").await.map_err(e2s)?.is_some(), "a patch did not reach the change feed");

    // limits
    let mut too_many = t.patch(&a.key());
    for _ in 0..=rondine::limits::MAX_PATCH_OPS {
        too_many = too_many.add(rondine::field!(Item::count), 1);
    }
    kind(too_many.await, ErrorKind::LimitExceeded)?;
    Ok(Outcome::Passed)
}

/// Concurrent adds to one counter never lose an update.
async fn docs_patch_concurrent(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let a = Item::new("g", "counter", "red", 1);
    t.insert(&a).await.map_err(e2s)?;
    let adds = (0..50).map(|_| {
        let t = t.clone();
        let key = a.key();
        async move { t.patch(&key).add(rondine::field!(Item::count), 1).await }
    });
    let results = futures::future::join_all(adds).await;
    let failed: Vec<String> = results.into_iter().filter_map(|r| r.err().map(|e| e.to_string())).collect();
    ensure!(failed.is_empty(), "{} of 50 concurrent adds failed, first: {}", failed.len(), failed[0]);
    let read = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(read.count == 50, "50 concurrent adds gave {}", read.count);
    Ok(Outcome::Passed)
}

/// Several documents by key, in order, without tombstones.
async fn docs_get_many(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let (a, b, c) = (Item::new("g", "m1", "red", 1), Item::new("h", "m2", "red", 2), Item::new("g", "m3", "red", 3));
    for i in [&a, &b, &c] {
        t.insert(i).await.map_err(e2s)?;
    }
    t.delete(&c.key()).await.map_err(e2s)?;
    let keys = [b.key(), Item::key(&"g".to_owned(), &"nope".to_owned()), a.key(), c.key()];
    let got = t.get_many(&keys).await.map_err(e2s)?;
    let ids: Vec<Option<String>> = got.iter().map(|d| d.as_ref().map(|d| d.id.clone())).collect();
    ensure!(ids == [Some("m2".to_owned()), None, Some("m1".to_owned()), None], "get_many returned {ids:?}");
    ensure!(t.get_many(&[]).await.map_err(e2s)?.is_empty(), "get_many of nothing");
    let too_many: Vec<_> = (0..=rondine::limits::MAX_GET_MANY).map(|i| Item::key(&"g".to_owned(), &i.to_string())).collect();
    kind(t.get_many(&too_many).await, ErrorKind::LimitExceeded)?;
    Ok(Outcome::Passed)
}

/// `head`, byte ranges and suffix ranges.
async fn blobs_range(h: Arc<dyn Harness>) -> R {
    let b = h.ctx().bucket::<Files>();
    let data: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
    b.put("range/data.bin", data.clone()).content_type("application/octet-stream").await.map_err(e2s)?;

    let info = b.head("range/data.bin").await.map_err(e2s)?.ok_or("head found nothing")?;
    ensure!(info.size == 1000, "head size {}", info.size);
    ensure!(info.content_type.as_deref() == Some("application/octet-stream"), "head content type {:?}", info.content_type);
    ensure!(b.head("range/missing.bin").await.map_err(e2s)?.is_none(), "head of a missing blob");

    let check = |r: rondine::BlobRange, start: usize, end: usize| -> std::result::Result<(), String> {
        ensure!(r.start == start as u64 && r.total_size == 1000, "range at {} of {}, want {start} of 1000", r.start, r.total_size);
        ensure!(r.bytes[..] == data[start..end], "range {start}..{end} has the wrong bytes ({} bytes)", r.bytes.len());
        Ok(())
    };
    check(b.get_range("range/data.bin", 0..10).await.map_err(e2s)?, 0, 10)?;
    check(b.get_range("range/data.bin", 500..600).await.map_err(e2s)?, 500, 600)?;
    check(b.get_range("range/data.bin", 990..2000).await.map_err(e2s)?, 990, 1000)?;
    check(b.get_range("range/data.bin", 900..).await.map_err(e2s)?, 900, 1000)?;
    check(b.get_last("range/data.bin", 10).await.map_err(e2s)?, 990, 1000)?;
    check(b.get_last("range/data.bin", 5000).await.map_err(e2s)?, 0, 1000)?;
    kind(b.get_range("range/data.bin", 1000..).await, ErrorKind::Invalid)?;
    kind(b.get_range("range/missing.bin", 0..10).await, ErrorKind::NotFound)?;
    Ok(Outcome::Passed)
}

/// Outbound HTTP through the platform.
async fn fetch_outbound(h: Arc<dyn Harness>) -> R {
    let Some(url) = h.fetch_url() else {
        return Ok(Outcome::Skipped("the harness has no URL to fetch"));
    };
    let ctx = h.ctx();
    let res = ctx.fetch(Method::GET, &url).header("accept", "application/json").await.map_err(e2s)?;
    ensure!(res.status == StatusCode::OK, "fetch answered {}", res.status);
    let body: serde_json::Value = res.json().map_err(e2s)?;
    ensure!(body["greeting"] == "hello", "fetch got {body}");
    let res = ctx.fetch(Method::GET, &url).stream().await.map_err(e2s)?;
    ensure!(res.status == StatusCode::OK, "streamed fetch answered {}", res.status);
    let streamed: serde_json::Value = res.collect().await.map_err(e2s)?.json().map_err(e2s)?;
    ensure!(streamed["greeting"] == "hello", "streamed fetch got {streamed}");
    // an app may stop reading at any time
    drop(ctx.fetch(Method::GET, &url).stream().await.map_err(e2s)?);
    kind(ctx.fetch(Method::GET, "ftp://example.com").await, ErrorKind::Invalid)?;
    kind(ctx.fetch(Method::GET, &url).timeout(rondine::limits::MAX_FETCH_TIMEOUT + Duration::from_secs(1)).await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}

/// Versions never go backwards: after concurrent writes the stored version is the newest one
/// handed out (and its body is that write's), and a local write after a replicated version from
/// a region whose clock is ahead still gets a newer version. Otherwise last-writer-wins
/// replication would settle differently in different regions.
async fn docs_versions_monotonic(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let base = Item::new("g", "v1", "red", 1);
    let writes = (0..20).map(|i| {
        let (t, mut item) = (t.clone(), base.clone());
        item.note = format!("w{i}");
        async move { t.put(&item).await.map(|m| (m, item.note)) }
    });
    let results = futures::future::join_all(writes).await;
    let mut done = Vec::new();
    for r in results {
        done.push(r.map_err(e2s)?);
    }
    let (newest, note) = done.iter().max_by_key(|(m, _)| (m.version, m.origin.clone())).cloned().ok_or("no writes")?;
    let stored = t.get(&base.key()).await.map_err(e2s)?.ok_or("missing after concurrent puts")?;
    ensure!(
        stored.meta().version == newest.version,
        "stored version {:?} is not the newest written {:?}: a write went backwards",
        stored.meta().version,
        newest.version
    );
    ensure!(stored.note == note, "stored body is `{}`, the newest write was `{note}`", stored.note);

    // a replicated version from a region whose clock is ten minutes ahead
    use rondine::entity::Hlc;
    use rondine::store::ReplicatedWrite;
    let mut remote = Item::new("g", "v2", "red", 2);
    remote.note = "remote".into();
    let mut meta = stored.meta().clone();
    meta.version = Hlc { millis: ctx.now().as_millis() + 600_000, counter: 0 };
    meta.origin = "zz-remote".into();
    meta.etag = "remote-etag".into();
    let w = ReplicatedWrite {
        table: Item::TABLE.into(),
        pk: remote.group.clone(),
        sk: remote.id.clone(),
        body: Some(serde_json::to_value(&remote).map_err(|e| e.to_string())?),
        meta: meta.clone(),
        indexes: rondine::entity::Entity::index_keys(&remote),
        expires_at: None,
    };
    ensure!(ctx.platform().docs().apply_replicated(w).await.map_err(e2s)?, "replicated write not applied");
    remote.note = "local".into();
    let local = t.put(&remote).await.map_err(e2s)?;
    ensure!(local.version > meta.version, "a local write after a newer replicated version got {:?} <= {:?}", local.version, meta.version);
    let read = t.get(&remote.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(read.note == "local" && read.meta().version == local.version, "the local write did not win: {:?}", *read);
    Ok(Outcome::Passed)
}

/// Durable workflows use only the portable API, so they are the largest user of all of it together.
async fn workflows(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let flows = ctx.workflow(rn_flow);
    flows.start("w1", &1).await.map_err(e2s)?;
    kind(flows.start("w1", &1).await, ErrorKind::Conflict)?;
    flows.send("w1", "add", &1000).await.map_err(e2s)?;
    flows.send("w1", "add", &2000).await.map_err(e2s)?;
    flows.start("w2", &1).await.map_err(e2s)?;
    let i = ended(&h, "w1").await?;
    // 1, then twice 0+1+2+3, 10 and 200, and both events
    ensure!(i.state == State::Completed && i.output == Some(3433), "the run ended as {i:?}");
    for round in 0..2 {
        let n = seen(&ctx, "step", &format!("rn-flow/w1/{round}/flaky")).await.map_err(e2s)?;
        ensure!(n == Some(2), "the step of round {round} ran {n:?} times instead of 2");
    }
    flows.cancel("w2", "no longer needed").await.map_err(e2s)?;
    ended(&h, "w2").await?;
    h.tick(rondine_workflows::SCHEDULE).await.map_err(e2s)?;
    let ids = |l: Vec<rondine_workflows::Info<i64>>| l.into_iter().map(|i| i.id).collect::<Vec<_>>();
    let done = ids(flows.list(State::Completed, 10).await.map_err(e2s)?);
    let cancelled = ids(flows.list(State::Cancelled, 10).await.map_err(e2s)?);
    ensure!(done == ["w1"] && cancelled == ["w2"], "completed {done:?}, cancelled {cancelled:?}");
    flows.remove("w1").await.map_err(e2s)?;
    ensure!(flows.get("w1").await.map_err(e2s)?.is_none(), "a removed run is still there");
    Ok(Outcome::Passed)
}

/// Waits until a run has ended. `drain` alone may not see messages that handlers sent.
async fn ended(h: &Arc<dyn Harness>, id: &str) -> std::result::Result<rondine_workflows::Info<i64>, String> {
    let ctx = h.ctx();
    let mut last = None;
    for _ in 0..40 {
        h.drain().await.map_err(e2s)?;
        last = ctx.workflow(rn_flow).get(id).await.map_err(e2s)?;
        if last.as_ref().is_some_and(|i| i.state != State::Running) {
            break;
        }
        if !h.advance(Duration::from_secs(2)) {
            ctx.sleep(Duration::from_millis(500)).await;
        }
    }
    last.ok_or_else(|| "the run is missing".into())
}
