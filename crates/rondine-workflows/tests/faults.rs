//! Breaks every table and queue operation of a workflow in turn: it fails or the process dies, before it had
//! an effect or after. The result must always be the same.

use async_trait::async_trait;
use futures::FutureExt;
use rondine::blob::BlobStore;
use rondine::entity::Meta;
use rondine::queue::QueueStore;
use rondine::schedule::Tick;
use rondine::store::{DocStore, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, StoredDoc, WriteOp};
use rondine::queue::RawMessage;
use rondine::{BoxFuture, Platform};
use rondine_local::LocalRuntime;
use rondine_workflows::prelude::*;
use rondine_workflows::{State, SCHEDULE};
use std::collections::BTreeMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicI64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    FailsBefore,
    AnswerIsLost,
    DiesBefore,
    DiesAfter,
    /// Not once: reading lists fails for a while, as with new permissions on Google Cloud.
    ListsFail,
}

struct Queued {
    due: i64,
    attempt: u32,
    body: rondine::http::Bytes,
}

/// Local tables with a clock, a queue and faults of its own.
struct World {
    inner: Arc<dyn Platform>,
    docs: Arc<dyn DocStore>,
    now: AtomicI64,
    queue: Mutex<Vec<Queued>>,
    /// Counts down to the operation that breaks.
    left: AtomicI64,
    fault: Fault,
    steps: Mutex<BTreeMap<String, u32>>,
    /// The step of the child fails this many times for good.
    fails: AtomicI64,
}

#[derive(Clone)]
struct Sim(Arc<World>);

impl Sim {
    async fn op<T>(&self, f: impl Future<Output = Result<T>>) -> Result<T> {
        if self.0.fault == Fault::ListsFail {
            return f.await;
        }
        let hit = self.0.left.fetch_sub(1, SeqCst) == 1;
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
}

#[async_trait]
impl DocStore for Sim {
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        self.op(self.0.docs.get(table, pk, sk)).await
    }
    async fn write(&self, op: WriteOp) -> Result<Meta> {
        self.op(self.0.docs.write(op)).await
    }
    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        self.op(self.0.docs.patch(op)).await
    }
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        self.op(self.0.docs.get_many(table, keys)).await
    }
    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        self.op(self.0.docs.batch(ops)).await
    }
    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        if self.0.fault == Fault::ListsFail && self.0.left.fetch_sub(1, SeqCst) > 0 {
            return Err(Error::internal("planned"));
        }
        self.op(self.0.docs.query(q)).await
    }
    async fn apply_replicated(&self, w: ReplicatedWrite) -> Result<bool> {
        self.0.docs.apply_replicated(w).await
    }
}

#[async_trait]
impl QueueStore for Sim {
    async fn send(&self, _: &str, body: rondine::http::Bytes, delay: Duration) -> Result<()> {
        self.op(async {
            let due = self.0.now.load(SeqCst) + delay.as_millis() as i64;
            self.0.queue.lock().unwrap().push(Queued { due, attempt: 1, body });
            Ok(())
        })
        .await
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
        self.0.inner.blobs()
    }
    fn fetch(&self, req: rondine::fetch::FetchRequest) -> BoxFuture<'static, Result<rondine::fetch::FetchResponse>> {
        self.0.inner.fetch(req)
    }
    fn region(&self) -> &str {
        self.0.inner.region()
    }
    fn target(&self) -> &str {
        self.0.inner.target()
    }
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(self.0.now.load(SeqCst))
    }
    fn random_u128(&self) -> u128 {
        self.0.inner.random_u128()
    }
    /// Time only passes when nothing else can go on.
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        let world = self.0.clone();
        Box::pin(async move {
            tokio::task::yield_now().await;
            world.now.fetch_add(d.as_millis() as i64, SeqCst);
        })
    }
    fn var(&self, name: &str) -> Option<String> {
        self.0.inner.var(name)
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        self.0.inner.secret(name)
    }
}

/// Steps report to the world they run in.
static WORLDS: Mutex<BTreeMap<String, Arc<World>>> = Mutex::new(BTreeMap::new());
fn world_of(s: &StepCtx) -> Arc<World> {
    let run = s.key().split('/').nth(1).unwrap().trim_end_matches("-child").to_owned();
    WORLDS.lock().unwrap()[&run].clone()
}
fn did(s: &StepCtx) {
    let world = world_of(s);
    *world.steps.lock().unwrap().entry(s.key().to_owned()).or_default() += 1;
}

#[workflow]
async fn main_flow(wf: Wf, n: i64) -> Result<i64> {
    let two = (0..2).map(|i| wf.step("both", move |s| async move { did(&s); Ok((i, "x".repeat(20_000))) }));
    let mut sum = n + wf.all(two).await?.iter().map(|(i, _)| i).sum::<i64>();
    if wf.round() == 0 {
        sum += wf.child(sub_flow, &format!("{}-child", wf.id()), &20).await?;
        wf.sleep("long", 2.hours()).await;
    }
    sum += wf.event::<i64>("add").timeout(1.hours()).await?.unwrap_or(1_000_000);
    if wf.round() == 0 { wf.restart(&sum) } else { Ok(sum) }
}

#[workflow]
async fn sub_flow(wf: Wf, n: i64) -> Result<i64> {
    wf.sleep("short", 5.minutes()).await;
    wf.step("sub", move |s| async move {
        if world_of(&s).fails.fetch_sub(1, SeqCst) > 0 {
            return Err(Error::invalid("fails once"));
        }
        did(&s);
        Ok(n * 2)
    })
    .await
}

/// Runs everything with operation `at` broken. `false` if there were fewer operations. With `control` the
/// run is also paused, resumed, and retried after its child has failed.
async fn scenario(fault: Fault, at: i64, control: bool) -> bool {
    let id = format!("{fault:?}-{at}-{control}");
    let app = || App::new("flows").workflows(workflows![main_flow, sub_flow]);
    let local = LocalRuntime::builder(app()).in_memory().manual_clock(Timestamp::from_millis(1_800_000_000_000)).build().unwrap();
    let inner = local.ctx().platform().clone();
    let world = Arc::new(World {
        docs: inner.docs(),
        inner,
        now: AtomicI64::new(1_800_000_000_000),
        queue: Mutex::default(),
        left: AtomicI64::new(i64::MAX),
        fault,
        steps: Mutex::default(),
        fails: AtomicI64::new(i64::from(control)),
    });
    WORLDS.lock().unwrap().insert(id.clone(), world.clone());
    let (app, ctx) = (app(), Ctx::new(Arc::new(Sim(world.clone()))));
    let flow = ctx.workflow(main_flow);
    flow.start(&id, &1).await.unwrap();
    flow.send(&id, "add", &100).await.unwrap();
    flow.send(&id, "add", &200).await.unwrap();

    world.left.store(at, SeqCst);
    let mut next_tick = world.now.load(SeqCst) + 600_000;
    let mut info = None;
    let mut paused = !control;
    for _ in 0..600 {
        // the next message or scheduled run, whichever is first
        let next = {
            let mut q = world.queue.lock().unwrap();
            let first = q.iter().enumerate().min_by_key(|(_, m)| m.due).map(|(i, m)| (i, m.due));
            first.filter(|(_, due)| *due < next_tick).map(|(i, _)| q.remove(i))
        };
        match next {
            Some(m) => {
                world.now.fetch_max(m.due, SeqCst);
                let raw = RawMessage { queue: "workflow-wake".into(), id: "m".into(), body: m.body.clone(), attempt: m.attempt };
                let done = AssertUnwindSafe(app.handle_message(&ctx, raw)).catch_unwind().await;
                if !matches!(done, Ok(Ok(()))) && m.attempt < 10 {
                    let due = world.now.load(SeqCst) + 1000;
                    world.queue.lock().unwrap().push(Queued { due, attempt: m.attempt + 1, body: m.body });
                }
            }
            None => {
                world.now.fetch_max(next_tick, SeqCst);
                next_tick += 600_000;
                let _ = AssertUnwindSafe(app.handle_tick(&ctx, Tick::new(SCHEDULE.to_owned(), ctx.now()))).catch_unwind().await;
            }
        }
        let armed = world.left.swap(i64::MAX, SeqCst);
        info = flow.get(&id).await.unwrap();
        world.left.store(armed, SeqCst);
        let state = info.as_ref().map(|i| i.state);
        if control {
            // like a person, who tries again when it didn't work
            let asked = match state {
                Some(State::Running) if !paused => {
                    paused = true;
                    AssertUnwindSafe(flow.pause(&id, "by hand")).catch_unwind().await
                }
                Some(State::Paused) => AssertUnwindSafe(flow.resume(&id)).catch_unwind().await,
                Some(State::Failed) => AssertUnwindSafe(flow.retry(&id)).catch_unwind().await,
                _ => Ok(Ok(())),
            };
            let _ = asked;
            if matches!(state, Some(State::Paused | State::Failed)) {
                continue;
            }
        }
        if info.as_ref().is_some_and(|i| i.state != State::Running) {
            break;
        }
    }
    let broke = world.left.swap(i64::MAX, SeqCst) <= 0;
    let info = info.unwrap();
    // 1, twice 0 + 1, the child's 40 and both events
    assert_eq!((info.state, info.output), (State::Completed, Some(343)), "{id}: {:?} open {:?}", info.error, info.open);
    let hours = info.finished.unwrap().millis_since(info.started) as f64 / 3_600_000.0;
    assert!((2.0..2.6).contains(&hours), "{id}: took {hours} h, one fault must not delay it for long");
    let steps = world.steps.lock().unwrap();
    assert_eq!(steps.len(), 5, "{id}: {steps:?}");
    let again: u32 = steps.values().map(|n| n - 1).sum();
    // both parallel steps may have been done, but not saved
    assert!(again <= 2, "{id}: {steps:?}");
    broke
}

async fn every_operation(fault: Fault) {
    for control in [false, true] {
        let mut at = 0;
        while scenario(fault, at + 1, control).await {
            at += 1;
        }
        assert!(at > 40, "only {at} operations");
        eprintln!("{fault:?}: {at} operations, control {control}");
    }
}

fn quiet() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let before = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |p| if !p.to_string().ends_with("planned") { before(p) }));
    });
}

#[tokio::test]
async fn an_operation_fails() {
    every_operation(Fault::FailsBefore).await;
}
#[tokio::test]
async fn lists_fail_for_a_while() {
    // more often than the crashes that pause a run
    for control in [false, true] {
        assert!(scenario(Fault::ListsFail, 12, control).await);
    }
}
#[tokio::test]
async fn an_answer_is_lost() {
    every_operation(Fault::AnswerIsLost).await;
}
#[tokio::test]
async fn the_process_dies_before_an_operation() {
    quiet();
    every_operation(Fault::DiesBefore).await;
}
#[tokio::test]
async fn the_process_dies_after_an_operation() {
    quiet();
    every_operation(Fault::DiesAfter).await;
}
