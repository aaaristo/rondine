//! Breaks every table, queue, bucket and container operation of the app in turn: it fails or the process dies,
//! before it had an effect or after. The result must always be the same.

use async_trait::async_trait;
use futures::FutureExt;
use rondine::app::UploadHandlerDef;
use rondine::blob::{BlobInfo, BlobList, BlobStore, ByteRange, PresignMethod};
use rondine::entity::Meta;
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::Bytes;
use rondine::jobs::{ContainerState, JobDef, JobHost, JobRunner, JobStart};
use rondine::queue::{QueueStore, RawMessage};
use rondine::store::{DocStore, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, StoredDoc, WriteOp};
use rondine::upload::{UploadAt, UploadPart};
use rondine::{BoxFuture, ErrorKind, Platform};
use rondine_jobs::prelude::*;
use rondine_jobs::{Files, State, SCHEDULE};
use rondine_local::LocalRuntime;
use rondine_workflows::prelude::*;
use std::collections::BTreeMap;
use std::future::{Future, IntoFuture};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    FailsBefore,
    AnswerIsLost,
    DiesBefore,
    DiesAfter,
    /// Somebody else completes every upload a moment earlier.
    IsLate,
    /// Somebody else sends every message between the two reads of the first one.
    AsksTwice,
    /// The first start seems to fail, and its container reports when its files have just been deleted.
    ReportsLate,
}
const FAULTS: [Fault; 4] = [Fault::FailsBefore, Fault::AnswerIsLost, Fault::DiesBefore, Fault::DiesAfter];
const START: i64 = 1_800_000_000_000;

struct Queued {
    due: i64,
    attempt: u32,
    queue: String,
    body: Bytes,
}

struct World {
    inner: LocalRuntime,
    now: AtomicI64,
    queue: Arc<Mutex<Vec<Queued>>>,
    /// Counts down to the operation that breaks.
    left: AtomicI64,
    fault: Fault,
    broke: Mutex<String>,
    containers: AtomicU32,
    /// Whether a report comes after the next deletion of one.
    late: AtomicBool,
    failed: AtomicBool,
}

#[derive(Clone)]
struct Sim(Arc<World>);

impl Sim {
    async fn op<T>(&self, what: &str, f: impl Future<Output = Result<T>>) -> Result<T> {
        let hit = self.0.left.fetch_sub(1, SeqCst) == 1;
        if hit {
            *self.0.broke.lock().unwrap() = what.to_owned();
        }
        match self.0.fault {
            Fault::FailsBefore if hit => return Err(Error::unavailable("planned")),
            Fault::DiesBefore if hit => panic!("planned"),
            _ => {}
        }
        let done = f.await;
        match self.0.fault {
            Fault::AnswerIsLost if hit => Err(Error::unavailable("planned")),
            Fault::DiesAfter if hit => panic!("planned"),
            _ => done,
        }
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.0.inner.ctx().platform().blobs()
    }
    fn docs(&self) -> Arc<dyn DocStore> {
        self.0.inner.ctx().platform().docs()
    }
    fn runner(&self) -> Arc<dyn JobRunner> {
        self.0.inner.ctx().platform().jobs().unwrap()
    }
}

#[async_trait]
impl DocStore for Sim {
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        if self.0.fault == Fault::AsksTwice {
            if sk == "run" {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let doc = self.docs().get(table, pk, sk).await?;
            if let (None, Some(key), Some(id)) = (&doc, sk.strip_prefix("message-"), pk.strip_prefix("talk/")) {
                let other = self.0.inner.ctx().job(talk).ask(id, key, &Say(key.into())).wait(Duration::ZERO).await;
                assert_eq!(other.unwrap_err().kind(), ErrorKind::Unavailable);
            }
            // the run is read after that
            return Ok(doc);
        }
        self.op("get", self.docs().get(table, pk, sk)).await
    }
    async fn write(&self, op: WriteOp) -> Result<Meta> {
        self.op("write", self.docs().write(op)).await
    }
    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        self.op("patch", self.docs().patch(op)).await
    }
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        self.op("get_many", self.docs().get_many(table, keys)).await
    }
    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        self.op("batch", self.docs().batch(ops)).await
    }
    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        self.op("query", self.docs().query(q)).await
    }
    async fn apply_replicated(&self, w: ReplicatedWrite) -> Result<bool> {
        self.docs().apply_replicated(w).await
    }
}

#[async_trait]
impl QueueStore for Sim {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()> {
        self.op("send", async {
            let due = self.0.now.load(SeqCst) + delay.as_millis() as i64;
            self.0.queue.lock().unwrap().push(Queued { due, attempt: 1, queue: queue.into(), body });
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl BlobStore for Sim {
    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, ct: Option<String>) -> Result<BlobInfo> {
        self.op("put", self.blobs().put(bucket, key, bytes, ct)).await
    }
    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>> {
        self.op("get blob", self.blobs().get(bucket, key)).await
    }
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        self.op("head", self.blobs().head(bucket, key)).await
    }
    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>> {
        self.op("get_range", self.blobs().get_range(bucket, key, range)).await
    }
    async fn delete(&self, bucket: &str, key: &str) -> Result<()> {
        self.op("delete", self.blobs().delete(bucket, key)).await?;
        if self.0.fault == Fault::ReportsLate && key.starts_with("report/") && self.0.late.swap(false, SeqCst) {
            self.blobs().put(bucket, key, "{}".into(), None).await?;
        }
        Ok(())
    }
    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        self.op("list", self.blobs().list(bucket, prefix, cursor, limit)).await
    }
    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest> {
        self.op("presign", self.blobs().presign(bucket, key, method, expires_in)).await
    }
    async fn create_upload(&self, bucket: &str, key: &str, ct: Option<String>) -> Result<String> {
        self.op("create_upload", self.blobs().create_upload(bucket, key, ct)).await
    }
    async fn put_part(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()> {
        self.blobs().put_part(at, number, bytes).await
    }
    /// Too many of the same to break each.
    async fn presign_part(&self, at: UploadAt<'_>, number: u32, expires_in: Duration) -> Result<PresignedRequest> {
        let blobs = self.blobs();
        let link = blobs.presign_part(at, number, expires_in);
        if number == 1 { self.op("presign_part", link).await } else { link.await }
    }
    async fn parts(&self, at: UploadAt<'_>) -> Result<Vec<UploadPart>> {
        self.op("parts", self.blobs().parts(at)).await
    }
    async fn complete_upload(&self, at: UploadAt<'_>, parts: &[UploadPart]) -> Result<()> {
        if self.0.fault == Fault::IsLate {
            self.blobs().complete_upload(at, parts).await?;
        }
        self.op("complete_upload", self.blobs().complete_upload(at, parts)).await
    }
    async fn abort_upload(&self, at: UploadAt<'_>) -> Result<()> {
        self.op("abort_upload", self.blobs().abort_upload(at)).await
    }
}

#[async_trait]
impl JobRunner for Sim {
    async fn start(&self, start: JobStart) -> Result<String> {
        if self.0.fault == Fault::ReportsLate && !self.0.failed.swap(true, SeqCst) {
            self.0.late.store(true, SeqCst);
            return Err(Error::unavailable("planned"));
        }
        self.op("start", async {
            self.0.containers.fetch_add(1, SeqCst);
            self.runner().start(start).await
        })
        .await
    }
    async fn state(&self, handle: &str) -> Result<ContainerState> {
        self.op("state", self.runner().state(handle)).await
    }
    async fn stop(&self, handle: &str) -> Result<()> {
        self.op("stop", self.runner().stop(handle)).await
    }
}

impl Platform for Sim {
    fn docs(&self) -> Arc<dyn DocStore> {
        Arc::new(self.clone())
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        Arc::new(self.clone())
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        Arc::new(self.clone())
    }
    fn jobs(&self) -> Option<Arc<dyn JobRunner>> {
        Some(Arc::new(self.clone()))
    }
    fn fetch(&self, _: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        Box::pin(async { Err(Error::internal("not used")) })
    }
    fn region(&self) -> &str {
        "local"
    }
    fn target(&self) -> &str {
        "sim"
    }
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(self.0.now.load(SeqCst))
    }
    fn random_u128(&self) -> u128 {
        self.0.inner.ctx().platform().random_u128()
    }
    fn sleep(&self, _: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::task::yield_now())
    }
    fn log(&self, _: &rondine::log::Line) {}
    fn var(&self, _: &str) -> Option<String> {
        None
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move { self.op("secret", self.0.inner.ctx().secret(name)).await })
    }
}

/// In the container, time passes a thousand times faster.
struct Fast(Arc<dyn JobHost>);
impl JobHost for Fast {
    fn random(&self) -> [u8; 32] {
        self.0.random()
    }
    fn env(&self, name: &str) -> Option<String> {
        self.0.env(name)
    }
    fn send(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        self.0.send(req)
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        self.0.sleep(d / 1000)
    }
    fn now(&self) -> Timestamp {
        self.0.now()
    }
    fn stopping(&self) -> BoxFuture<'static, ()> {
        self.0.stopping()
    }
    fn log(&self, _: &rondine::log::Line) {}
}

static ENDS: Mutex<BTreeMap<String, Vec<State>>> = Mutex::new(BTreeMap::new());

/// The first attempt hangs after its checkpoint if it is asked to.
#[job(secrets)]
async fn work(job: Job, hang: bool) -> Result<String> {
    // every attempt needs them
    if (job.secret("pin").await?, job.secret("APP").await?) != ("1234".into(), "of the app".into()) {
        return Err(Error::invalid("wrong secrets"));
    }
    let mut done: String = job.checkpoint()?.unwrap_or_default();
    if done.is_empty() {
        let mut f = job.create("first").await?;
        f.write("one ").await?;
        f.finish().await?;
        done = "one ".into();
        job.save_checkpoint(&done).await?;
        if hang && job.attempt() == 1 {
            job.stopping().await;
            return Ok("stopped".into());
        }
    }
    let first = job.open("first").await?.read_all().await?;
    let mut f = job.create("second").await?;
    f.write(&first).await?;
    f.write("two").await?;
    f.finish().await?;
    Ok(done + "two")
}
async fn worked(_: Ctx, run: Info<String>) -> Result<()> {
    ENDS.lock().unwrap().entry(run.id).or_default().push(run.state);
    Ok(())
}

fn plan(hang: bool) -> rondine_jobs::Plan<work> {
    work.input(&hang).app_secret("APP").secret_from("pin", |_| async { Ok("1234".into()) })
}

#[workflow]
async fn flow(wf: Wf, hang: bool) -> Result<String> {
    let done = wf.job("work", plan(hang).attempts(3)).await?;
    let id = done.id.clone();
    wf.step("clean up", move |s| { let id = id.clone(); async move { s.job(work).clean_up(&id).await } }).await?;
    done.output.ok_or_else(|| Error::internal("no result"))
}

/// The messages that every run of `talk` got.
static HEARD: Mutex<BTreeMap<String, Vec<String>>> = Mutex::new(BTreeMap::new());

#[derive(serde::Serialize, serde::Deserialize)]
struct Say(String);
impl JobMessage for Say {
    type Reply = String;
}

#[job]
async fn talk(job: Job, _: ()) -> Result<u32> {
    let mut count = 0;
    while let Some(m) = job.next_message::<Say>(3.hours()).await? {
        let text = m.message().0.clone();
        HEARD.lock().unwrap().entry(job.id().into()).or_default().push(text.clone());
        count += 1;
        m.reply(Ok(format!("{text} {count}"))).await?;
        if text == "end" {
            break;
        }
    }
    Ok(count)
}

fn world(fault: Fault, break_at: i64) -> (Sim, App, Ctx) {
    let app = App::new("jobs").jobs(jobs![work.on_end(worked), talk]).workflows(workflows![flow]);
    let queue: Arc<Mutex<Vec<Queued>>> = Default::default();
    // the local runtime only has the containers; their reports go to the queue of this world
    let reports = queue.clone();
    let mut inner = App::new("inner").bucket::<Files>().on_upload(UploadHandlerDef::new::<Files, _>("reports", "report/", move |_, file| {
        let body = rondine::arrivals::message(&[file]);
        reports.lock().unwrap().push(Queued { due: 0, attempt: 1, queue: rondine::arrivals::QUEUE.into(), body });
        Box::pin(async { Ok(()) })
    }));
    for d in app.job_defs() {
        let run = d.run.clone();
        inner = inner.job(JobDef { info: d.info.clone(), run: Arc::new(move |host| run(Arc::new(Fast(host)))) });
    }
    let inner = LocalRuntime::builder(inner).in_memory().secret("APP", "of the app").on_log(|_| ()).build().unwrap();
    let sim = Sim(Arc::new(World { inner, now: AtomicI64::new(START), queue, left: AtomicI64::new(break_at), fault, broke: Mutex::default(), containers: AtomicU32::new(0), late: AtomicBool::new(false), failed: AtomicBool::new(false) }));
    let ctx = Ctx::new(Arc::new(sim.clone()));
    (sim, app, ctx)
}

impl Sim {
    /// Delivers what is due, or lets time pass.
    async fn next(&self, app: &App, ctx: &Ctx, next_tick: &mut i64) {
        // containers get a moment to go on before the clock moves
        for _ in 0..4 {
            self.0.inner.drain().await.unwrap();
            let now = self.0.now.load(SeqCst);
            if self.0.queue.lock().unwrap().iter().any(|m| m.due <= now) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let next = {
            let mut q = self.0.queue.lock().unwrap();
            let first = q.iter().enumerate().min_by_key(|(_, m)| m.due).map(|(i, m)| (i, m.due));
            first.filter(|(_, due)| *due < *next_tick).map(|(i, _)| q.remove(i))
        };
        match next {
            Some(m) => {
                self.0.now.fetch_max(m.due, SeqCst);
                let raw = RawMessage { queue: m.queue.clone(), id: "m".into(), body: m.body.clone(), attempt: m.attempt };
                let done = AssertUnwindSafe(app.handle_message(ctx, raw)).catch_unwind().await;
                if !matches!(done, Ok(Ok(()))) && m.attempt < 5 {
                    let due = self.0.now.load(SeqCst) + 1000;
                    self.0.queue.lock().unwrap().push(Queued { due, attempt: m.attempt + 1, ..m });
                }
            }
            None => {
                self.0.now.fetch_max(*next_tick, SeqCst);
                *next_tick += 600_000;
                for name in [SCHEDULE, rondine_workflows::SCHEDULE] {
                    let _ = AssertUnwindSafe(app.handle_tick(ctx, Tick::new(name.to_owned(), ctx.now()))).catch_unwind().await;
                }
            }
        }
    }
}

/// One run with one broken operation. Returns how many operations there were.
async fn one(plan: &'static str, fault: Fault, break_at: i64) -> i64 {
    let id = format!("{plan}-{fault:?}-{break_at}");
    let (sim, app, ctx) = world(fault, break_at);
    // checks don't count and don't break
    let calm = sim.0.inner.ctx().job(work);
    let client = ctx.job(work);
    let mut next_tick = START + 600_000;
    let broken = || format!("{id}, broken: {}", sim.0.broke.lock().unwrap());
    macro_rules! insist {
        ($f:expr) => {
            loop {
                match AssertUnwindSafe($f).catch_unwind().await {
                    Ok(Ok(())) => break,
                    // it was done before the answer got lost
                    Ok(Err(e)) if e.kind() == ErrorKind::Conflict => break,
                    Ok(Err(e)) => assert_eq!(e.kind(), ErrorKind::Unavailable, "{}: {e}", broken()),
                    Err(_) => {}
                }
                sim.next(&app, &ctx, &mut next_tick).await;
            }
        };
    }
    insist!(client.start_plan(&id, self::plan(plan != "plain")));

    let want = match plan {
        "cancel" => State::Cancelled,
        _ => State::Completed,
    };
    let mut asked = false;
    let mut info = None;
    for _ in 0..3000 {
        sim.next(&app, &ctx, &mut next_tick).await;
        let i = calm.get(&id).await.unwrap().unwrap();
        if i.state.is_ended() && i.state != want {
            assert_eq!((i.state, plan), (State::Interrupted, "killed"), "{}: {:?}", broken(), i.error);
            insist!(client.again_with(&id, self::plan(true)));
            continue;
        }
        // the first attempt has got as far as it goes
        if !asked && plan != "plain" && i.files.len() == 1 && i.state == State::Running {
            tokio::time::sleep(Duration::from_millis(3)).await;
            sim.0.inner.drain().await.unwrap();
            asked = true;
            if plan == "killed" { sim.0.inner.kill_jobs(); } else { insist!(client.cancel(&id, "enough")) }
        }
        // `on_end` was called for this end
        if i.state == want && ENDS.lock().unwrap().get(&id).is_some_and(|e| e.last() == Some(&want)) {
            info = Some(i);
            break;
        }
    }
    let i = info.unwrap_or_else(|| panic!("{} does not end", broken()));
    let operations = break_at - sim.0.left.load(SeqCst);

    let files = sim.0.inner.ctx().bucket::<Files>();
    if want == State::Completed {
        assert_eq!((i.output.as_deref(), &i.error), (Some("one two"), &None), "{}", broken());
        let second = files.get(i.file("second").unwrap()).await.unwrap();
        assert_eq!(&second.bytes[..], b"one two", "{}", broken());
    } else {
        assert_eq!(i.output, None);
    }
    // whatever else was started ends by itself, and only the results stay
    let mut left = Vec::new();
    for _ in 0..300 {
        for _ in 0..3 {
            sim.next(&app, &ctx, &mut next_tick).await;
        }
        left = files.list("", None).await.unwrap().items.into_iter().map(|f| f.key).filter(|k| !k.starts_with("files/")).collect();
        if left.is_empty() && sim.0.inner.running_jobs() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(left.is_empty(), "{}: {left:?}", broken());
    assert_eq!(sim.0.inner.running_jobs(), 0, "{}", broken());
    let most = if plan == "killed" { 3 } else { 2 };
    assert!(sim.0.containers.load(SeqCst) <= most, "{}", broken());
    operations
}

/// A workflow whose job is interrupted once.
async fn in_workflow(fault: Fault, break_at: i64) -> i64 {
    let id = format!("flow-{fault:?}-{break_at}");
    let (sim, app, ctx) = world(fault, break_at);
    let files = sim.0.inner.ctx().bucket::<Files>();
    let (calm, runs) = (sim.0.inner.ctx().workflow(flow), ctx.workflow(flow));
    let mut next_tick = START + 600_000;
    let broken = || format!("{id}, broken: {}", sim.0.broke.lock().unwrap());
    while !matches!(AssertUnwindSafe(runs.start_once(&id, &true)).catch_unwind().await, Ok(Ok(_))) {
        sim.next(&app, &ctx, &mut next_tick).await;
    }
    let (mut killed, mut end) = (false, None);
    for _ in 0..3000 {
        sim.next(&app, &ctx, &mut next_tick).await;
        if !killed && sim.0.inner.running_jobs() > 0 && !files.list("files/", None).await.unwrap().items.is_empty() {
            tokio::time::sleep(Duration::from_millis(3)).await;
            sim.0.inner.drain().await.unwrap();
            killed = true;
            sim.0.inner.kill_jobs();
        }
        end = calm.get(&id).await.unwrap().filter(|i| i.state.is_finished());
        if end.is_some() {
            break;
        }
    }
    let i = end.unwrap_or_else(|| panic!("{} does not end", broken()));
    let operations = break_at - sim.0.left.load(SeqCst);
    assert_eq!((i.output.as_deref(), i.error), (Some("one two"), None), "{}", broken());
    let mut left = Vec::new();
    for _ in 0..300 {
        for _ in 0..3 {
            sim.next(&app, &ctx, &mut next_tick).await;
        }
        left = files.list("", None).await.unwrap().items;
        if left.is_empty() && sim.0.inner.running_jobs() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(left.is_empty(), "{}: {left:?}", broken());
    assert!(sim.0.containers.load(SeqCst) <= 3, "{}", broken());
    operations
}

/// Three messages, the last of which ends the job.
async fn talking(fault: Fault, break_at: i64) -> i64 {
    let id = format!("talk-{fault:?}-{break_at}");
    let (sim, app, ctx) = world(fault, break_at);
    let (client, calm) = (ctx.job(talk), sim.0.inner.ctx().job(talk));
    let mut next_tick = START + 600_000;
    let broken = || format!("{id}, broken: {}", sim.0.broke.lock().unwrap());
    while !matches!(AssertUnwindSafe(client.start_once(&id, talk.input(&()))).catch_unwind().await, Ok(Ok(_))) {
        sim.next(&app, &ctx, &mut next_tick).await;
    }
    const WANT: [(&str, &str); 3] = [("one", "one 1"), ("two", "two 2"), ("end", "end 3")];
    for (text, want) in WANT {
        let mut tries = 0..3000;
        let answer = loop {
            assert!(tries.next().is_some(), "{} gets no answer", broken());
            // a function that asks can break like all others, and is started again
            match AssertUnwindSafe(client.ask(&id, text, &Say(text.into())).wait(Duration::ZERO).into_future()).catch_unwind().await {
                Ok(Ok(a)) => break a,
                Ok(Err(e)) => assert_eq!(e.kind(), ErrorKind::Unavailable, "{}: {e}", broken()),
                Err(_) => {}
            }
            sim.next(&app, &ctx, &mut next_tick).await;
        };
        assert_eq!(answer, want, "{}", broken());
    }
    let files = sim.0.inner.ctx().bucket::<Files>();
    let mut left = Vec::new();
    let mut state = State::Running;
    for _ in 0..1000 {
        sim.next(&app, &ctx, &mut next_tick).await;
        left = files.list("", None).await.unwrap().items;
        state = calm.get(&id).await.unwrap().unwrap().state;
        if left.is_empty() && sim.0.inner.running_jobs() == 0 && state.is_ended() {
            break;
        }
    }
    let operations = break_at - sim.0.left.load(SeqCst);
    assert!(left.is_empty(), "{}: {left:?}", broken());
    assert_eq!(state, State::Completed, "{}", broken());
    // later too, and nothing was delivered twice
    for (text, want) in WANT {
        assert_eq!(calm.ask(&id, text, &Say(text.into())).await.unwrap(), want, "{}", broken());
    }
    assert_eq!(HEARD.lock().unwrap()[&id], ["one", "two", "end"], "{}", broken());
    operations
}

async fn case(plan: &'static str, fault: Fault, break_at: i64) -> i64 {
    match plan {
        "flow" => in_workflow(fault, break_at).await,
        "talk" => talking(fault, break_at).await,
        _ => one(plan, fault, break_at).await,
    }
}

/// The more a computer has to do, the more often a run is polled. So operations are counted while no case is running.
static QUIET: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

async fn all(plan: &'static str) {
    // a panic is planned here
    std::panic::set_hook(Box::new(|p| {
        let text = p.payload().downcast_ref::<&str>().copied().unwrap_or_default();
        if text != "planned" {
            eprintln!("{p}");
        }
    }));
    let quiet = QUIET.write().await;
    let count = case(plan, Fault::FailsBefore, i64::MAX / 2).await;
    drop(quiet);
    assert!((30..400).contains(&count), "{count}");
    // a broken one leads to more operations
    let cases = (1..=count).flat_map(|n| FAULTS.map(|f| (f, n)));
    futures::StreamExt::for_each_concurrent(futures::stream::iter(cases), 24, |(f, n)| async move {
        let _busy = QUIET.read().await;
        tokio::spawn(case(plan, f, n)).await.unwrap();
    })
    .await;
    eprintln!("{plan}: {count} operations, each broken in {} ways", FAULTS.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plain() {
    all("plain").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed() {
    all("killed").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel() {
    all("cancel").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow() {
    all("flow").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages() {
    all("talk").await;
}

#[tokio::test]
async fn a_container_that_seemed_not_to_start_reports() {
    one("plain", Fault::ReportsLate, 0).await;
}

#[tokio::test]
async fn two_send_the_same_message() {
    talking(Fault::AsksTwice, 0).await;
}

#[tokio::test]
async fn two_take_over_the_same_report() {
    for plan in ["plain", "killed"] {
        one(plan, Fault::IsLate, 0).await;
    }
}
