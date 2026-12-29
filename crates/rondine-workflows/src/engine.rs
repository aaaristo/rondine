//! Runs a workflow for a while: replays what is saved, does what is next, and saves when to go on.

use crate::model::*;
use crate::wf::Wf;
use crate::{Def, Wake, HEARTBEAT, INLINE_WAIT, LEASE, MAX_CRASHES, SLICE};
use futures::future::{select, Either};
use rondine::key::SortKey;
use rondine::limits::MAX_MESSAGE_DELAY;
use rondine::{BoxFuture, Ctx, Doc, Error, ErrorKind, Key, Result, Timestamp};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

/// Records are moved out of the state into a page above this size.
pub(crate) const MAX_TAIL: usize = 32 * 1024;

/// Why a worker stops although the workflow isn't finished.
#[derive(Debug, Clone)]
pub(crate) enum Fatal {
    /// Another worker has the run.
    Lost,
    Cancelled,
    /// Someone asked to pause the run.
    Held,
    Pause(String),
    /// The store or the queue failed; the message is delivered again.
    Engine(Error),
}

/// What a worker knows about its run.
pub(crate) struct Core {
    /// The state as it was last saved, and its version.
    pub run: Run,
    pub etag: String,
    pub history: Vec<Record>,
    /// How many of them the code has seen.
    pub cursor: usize,
    /// Everything saved has been seen; new things may start.
    pub live: bool,
    pub requested: HashSet<String>,
    pub names: HashMap<String, u32>,
    pub ids: u64,
    /// What the code waits for or works on, also if it isn't polling it at the moment.
    pub open: BTreeMap<String, Open>,
    pub marks: BTreeMap<String, bool>,
    pub status: Option<Value>,
    /// Events that wait, with their rows.
    pub events: Vec<(String, Event)>,
    /// Results the code offers to save, with the event they came from.
    pub saves: VecDeque<(Record, Option<String>)>,
    /// What is open changed and must be saved.
    pub dirty: bool,
    /// A finished run is saved even if it is cancelled at the same moment.
    pub ending: bool,
    pub running: HashSet<String>,
    pub progress: bool,
    pub yielding: bool,
    /// Steps that run at most once and are about to: saved as begun, or being saved, but not started.
    pub starting: HashSet<String>,
    /// The function is about to be dropped; what is open stays open.
    pub frozen: bool,
    /// The operations that were polled since everything was last woken up. A future that the code keeps
    /// without polling it, such as the loser of a `select`, is not here and must not hold up the run.
    pub wakers: HashMap<String, Waker>,
    pub restart: Option<Value>,
    pub fatal: Option<Fatal>,
}

impl Core {
    pub fn new(run: Run, etag: String, history: Vec<Record>, events: Vec<(String, Event)>) -> Self {
        Core {
            marks: run.marks.clone(),
            open: run.open.clone(),
            status: run.status.clone(),
            run,
            etag,
            history,
            cursor: 0,
            live: false,
            requested: HashSet::new(),
            names: HashMap::new(),
            ids: 0,
            events,
            saves: VecDeque::new(),
            dirty: false,
            ending: false,
            running: HashSet::new(),
            progress: false,
            yielding: false,
            starting: HashSet::new(),
            frozen: false,
            wakers: HashMap::new(),
            restart: None,
            fatal: None,
        }
    }
    pub fn wake_all(&mut self) {
        self.wakers.drain().for_each(|(_, w)| w.wake());
    }
    /// The code has dropped this operation. A step that runs at most once and has started must not start again
    /// when the run is retried.
    pub fn forget(&mut self, key: &str) {
        let starting = self.starting.remove(key);
        if self.open.remove(key).is_some_and(|o| o.begun && !starting) {
            let e = SavedError::interrupted(key, "was given up while it ran");
            self.run.kept.insert(key.to_owned(), Outcome::Err(e));
        }
    }
    /// This worker stops in good order, so it can say which steps certainly didn't start.
    fn take_back_starts(&mut self) {
        // a result that couldn't be saved: the step did start
        for (key, o) in self.run.open.iter().filter(|(_, o)| o.begun) {
            self.open.entry(key.clone()).or_insert_with(|| o.clone());
        }
        for key in self.starting.drain() {
            if let Some(o) = self.open.get_mut(&key) {
                o.begun = false;
            }
        }
    }
    pub fn wait(&mut self, key: &str, cx: &Context<'_>) {
        self.wakers.insert(key.to_owned(), cx.waker().clone());
    }
    fn busy(&self) -> bool {
        self.running.iter().any(|k| self.wakers.contains_key(k))
    }
    /// The next time something happens that the code is waiting for.
    fn due(&self) -> Option<Timestamp> {
        self.open.iter().filter(|(k, _)| self.wakers.contains_key(*k)).filter_map(|(_, o)| o.due).min()
    }
}

pub(crate) struct Shared {
    pub ctx: Ctx,
    /// When this invocation began.
    pub started: Timestamp,
    core: Mutex<Core>,
}

/// How far the function got.
pub(crate) enum Turn {
    Done(Result<Value>),
    /// There is something to save.
    Save,
    /// Everything waits for a time or an event.
    Idle,
    Stopped(Fatal),
    /// Only for tests of saved histories: the code agrees with all of it.
    Replayed,
}

impl Shared {
    pub fn new(ctx: Ctx, started: Timestamp, core: Core) -> Arc<Self> {
        Arc::new(Shared { ctx, started, core: Mutex::new(core) })
    }

    pub fn core(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn stop(&self, fatal: Fatal) {
        self.core().fatal.get_or_insert(fatal);
    }

    /// Unique per run, round and step.
    pub fn step_key(&self, key: &str) -> String {
        let c = self.core();
        format!("{}/{}/{}/{key}", c.run.workflow, c.run.id, c.run.round)
    }

    pub fn log_step(&self, key: &str, attempt: u32, started: Timestamp, error: Option<&Error>, again: bool) {
        let (workflow, run) = {
            let c = self.core();
            (c.run.workflow.clone(), c.run.id.clone())
        };
        let ms = self.ctx.now().millis_since(started);
        match error {
            None => rondine::info!(self.ctx, format!("step {key}"), workflow = workflow, run = run, attempt = attempt, ms = ms),
            Some(e) if again => rondine::warn!(self.ctx, format!("step {key} failed and is tried again"), workflow = workflow, run = run, attempt = attempt, ms = ms, error = e.message()),
            Some(e) => rondine::warn!(self.ctx, format!("step {key} failed"), workflow = workflow, run = run, attempt = attempt, ms = ms, error = e.message()),
        }
    }

    pub async fn start_child(&self, workflow: &str, id: &str, input: Value, key: &str) -> Result<()> {
        let parent = {
            let c = self.core();
            Parent { workflow: c.run.workflow.clone(), id: c.run.id.clone(), round: c.run.round, key: key.to_owned() }
        };
        crate::client::start(&self.ctx, workflow, id, input, Some(parent)).await
    }

    /// Saves the first waiting result, or just what is open. One at a time: the code may drop the others
    /// once it has seen this one.
    async fn save_next(&self) -> std::result::Result<(), Fatal> {
        let next = {
            let mut c = self.core();
            c.dirty = false;
            let next = c.saves.pop_front();
            if let Some((r, _)) = &next {
                c.open.remove(&r.key);
            }
            next
        };
        let (record, event) = next.map_or((None, None), |(r, e)| (Some(r), e));
        self.write(event.as_deref(), true, |run| {
            if let Some(r) = &record {
                run.tail.push(r.clone());
                run.crashes = 0;
            }
        })
        .await?;
        let saved = record.is_some();
        let mut c = self.core();
        c.history.extend(record);
        let long = saved && c.history.len().is_multiple_of(crate::LONG_HISTORY);
        if long {
            let (workflow, run, done) = (c.run.workflow.clone(), c.run.id.clone(), c.history.len());
            let text = format!("workflow {workflow} has a long history, which makes it slow; start a new one with `wf.restart(..)`, or move parts to children");
            rondine::warn!(self.ctx, text, workflow = workflow, run = run, done = done);
        }
        c.events.retain(|(part, _)| event.as_ref() != Some(part));
        c.wake_all();
        Ok(())
    }

    /// The only way a worker writes. `change` gets the state with everything that is open; it may run more
    /// than once. Without `insist` the answer is `Lost` with a fresh state if someone else wrote meanwhile.
    async fn write(&self, event: Option<&str>, insist: bool, change: impl Fn(&mut Run)) -> std::result::Result<(), Fatal> {
        let table = self.ctx.table::<Row>();
        let mut failures = 0;
        loop {
            let (mut run, etag) = {
                let c = self.core();
                let mut run = c.run.clone();
                run.open = c.open.clone();
                run.marks = c.marks.clone();
                run.status = c.status.clone();
                (run, c.etag.clone())
            };
            let token = run.lease.as_ref().map(|l| l.token.clone()).unwrap_or_default();
            run.lease = Some(Lease { token: token.clone(), until: self.ctx.now() + LEASE });
            run.commits += 1;
            run.inbox -= u32::from(event.is_some() && run.inbox > 0);
            change(&mut run);
            let page = split_tail(&mut run);
            let row = Doc::new(run.row(), known(etag, self.ctx.now()));
            let key = row.run.clone();
            let done = if page.is_none() && event.is_none() {
                table.replace(&row).await
            } else {
                let mut batch = table.batch(rondine::Partition::from_key(key.clone())).replace(&row);
                if let Some(p) = &page {
                    batch = batch.put(p);
                }
                if let Some(part) = event {
                    batch = batch.delete(&Key::from_parts(key.clone(), part.to_owned()));
                }
                batch.commit().await.and_then(|m| m.into_iter().next().ok_or_else(|| Error::internal("an empty answer to a batch")))
            };
            let error = match done {
                Ok(meta) => {
                    let mut c = self.core();
                    (c.run, c.etag) = (run, meta.etag);
                    return Ok(());
                }
                Err(e) => e,
            };
            match error.kind() {
                ErrorKind::PreconditionFailed | ErrorKind::Conflict | ErrorKind::NotFound => {}
                ErrorKind::Unavailable | ErrorKind::Internal if failures < 4 => {
                    failures += 1;
                    self.ctx.sleep(Duration::from_millis(100 << failures)).await;
                }
                // trying again can't help
                ErrorKind::LimitExceeded => return Err(Fatal::Pause(format!("the progress can't be saved: {}", error.message()))),
                _ => return Err(Fatal::Engine(error)),
            }
            let fresh = match table.get(&header(&run.workflow, &run.id)).await {
                Ok(Some(d)) => d,
                Ok(None) => return Err(Fatal::Lost),
                Err(e) => return Err(Fatal::Engine(e)),
            };
            let (Some(theirs), etag) = (fresh.run().cloned(), fresh.meta().etag.clone()) else { return Err(Fatal::Lost) };
            let ours = run.commits == theirs.commits && run.lease == theirs.lease && run.tail.len() == theirs.tail.len();
            if ours {
                // it was written, only the answer got lost
                run.merge(&theirs);
                let mut c = self.core();
                (c.run, c.etag) = (run, etag);
                return Ok(());
            }
            if theirs.lease.as_ref().map(|l| &l.token) != Some(&token) {
                return Err(Fatal::Lost);
            }
            {
                let mut c = self.core();
                c.run.merge(&theirs);
                c.etag = etag;
                if c.run.cancel.is_some() && insist && !c.ending {
                    return Err(Fatal::Cancelled);
                }
            }
            if !insist {
                return Err(Fatal::Lost);
            }
        }
    }

    /// Reads the events that aren't known yet.
    async fn load_events(&self) -> Result<()> {
        let key = {
            let c = self.core();
            if c.run.inbox == 0 {
                return Ok(());
            }
            run_key(&c.run.workflow, &c.run.id)
        };
        let events = events(&self.ctx, &key).await?;
        let mut c = self.core();
        c.events = events;
        c.wake_all();
        Ok(())
    }

    /// Lets the function go on until it is done or everything waits.
    pub fn turn<'a>(&'a self, f: &'a mut BoxFuture<'static, Result<Value>>, only_replay: bool) -> impl std::future::Future<Output = Turn> + 'a {
        poll_fn(move |cx| loop {
            {
                let mut c = self.core();
                c.progress = false;
                if !c.saves.is_empty() {
                    c.saves.clear();
                    c.wake_all();
                }
            }
            let polled = f.as_mut().poll(cx);
            let mut c = self.core();
            if let Some(f) = c.fatal.clone() {
                return Poll::Ready(Turn::Stopped(f));
            }
            let next = c.history.get(c.cursor).map(|r| r.key.clone());
            match (polled, next) {
                (Poll::Ready(_), Some(next)) => {
                    return Poll::Ready(Turn::Stopped(Fatal::Pause(format!("the code ended, but the history goes on with `{next}`"))));
                }
                (Poll::Ready(done), None) => return Poll::Ready(Turn::Done(done)),
                (Poll::Pending, _) if c.progress => {}
                (Poll::Pending, Some(next)) if !c.live => {
                    let asked: Vec<&String> = c.requested.iter().filter(|k| !c.history[..c.cursor].iter().any(|r| r.key == **k)).collect();
                    let why = format!("the history goes on with `{next}`, but the code asks for {asked:?}");
                    return Poll::Ready(Turn::Stopped(Fatal::Pause(why)));
                }
                (Poll::Pending, None) if !c.live => {
                    // what the code has dropped is not in `c.open` any more
                    if let Some(k) = c.open.keys().find(|k| !c.requested.contains(*k)) {
                        let why = format!("the run was waiting for `{k}`, which the code doesn't ask for any more");
                        return Poll::Ready(Turn::Stopped(Fatal::Pause(why)));
                    }
                    if only_replay {
                        return Poll::Ready(Turn::Replayed);
                    }
                    c.live = true;
                    c.wake_all();
                }
                (Poll::Pending, _) if c.dirty || !c.saves.is_empty() || c.status != c.run.status => return Poll::Ready(Turn::Save),
                (Poll::Pending, _) if c.busy() => return Poll::Pending,
                (Poll::Pending, Some(next)) => {
                    return Poll::Ready(Turn::Stopped(Fatal::Pause(format!("`{next}` is finished, but the code doesn't wait for it any more"))));
                }
                (Poll::Pending, None) => return Poll::Ready(Turn::Idle),
            }
        })
    }
}

/// Moves the recent history out of the state if it has become too long. The page must be saved with it.
pub(crate) fn split_tail(run: &mut Run) -> Option<Row> {
    if serde_json::to_vec(&run.tail).map_or(0, |v| v.len()) <= MAX_TAIL {
        return None;
    }
    let part = page_part(run.round, run.pages);
    run.pages += 1;
    Some(Row { run: run_key(&run.workflow, &run.id), part, body: Body::Page(std::mem::take(&mut run.tail)), expires: None })
}

/// For a conditional write only the etag matters.
fn known(etag: String, now: Timestamp) -> rondine::Meta {
    rondine::Meta { etag, version: rondine::entity::Hlc { millis: 0, counter: 0 }, origin: String::new(), updated_at: now, deleted: false, trace: None }
}

/// The waiting events of a run, in order.
pub(crate) async fn events(ctx: &Ctx, key: &str) -> Result<Vec<(String, Event)>> {
    Ok(rows(ctx, key, "event/").await?.into_iter().filter_map(|r| if let Body::Event(e) = r.body { Some((r.part, e)) } else { None }).collect())
}

async fn rows(ctx: &Ctx, key: &str, prefix: &str) -> Result<Vec<Row>> {
    use futures::TryStreamExt;
    let all = ctx.table::<Row>().query(rondine::Partition::from_key(key.to_owned())).sort_key(SortKey::begins_with(prefix)).limit(100).stream();
    all.map_ok(Doc::into_inner).try_collect().await
}

/// The rows with the older history of this round, in order. A retried run may have left more than it has
/// now; they are overwritten when it gets there.
pub(crate) async fn pages(ctx: &Ctx, run: &Run) -> Result<Vec<Row>> {
    rows(ctx, &run_key(&run.workflow, &run.id), &format!("page/{:012}/", run.round)).await
}

pub(crate) async fn history(ctx: &Ctx, run: &Run) -> Result<Vec<Record>> {
    let mut out = Vec::new();
    if run.pages > 0 {
        let mut rows = pages(ctx, run).await?.into_iter();
        for n in 0..run.pages {
            let part = page_part(run.round, n);
            match rows.next().map(|r| (r.part == part, r.body)) {
                Some((true, Body::Page(p))) => out.extend(p),
                _ => return Err(Error::internal(format!("history page {part} is missing"))),
            }
        }
    }
    out.extend(run.tail.iter().cloned());
    Ok(out)
}

/// Puts the run back into the queue at `due`, if that is soon; otherwise the schedule does it.
pub(crate) async fn wake_at(ctx: &Ctx, run: &Run, due: Timestamp) -> Result<()> {
    let ms = due.millis_since(ctx.now()).max(0) as u64;
    // whole seconds, as queues count
    let delay = Duration::from_secs(ms.div_ceil(1000));
    if delay > MAX_MESSAGE_DELAY {
        return Ok(());
    }
    ctx.send_delayed(Wake { workflow: run.workflow.clone(), id: run.id.clone() }, delay).await
}

/// When the schedule should look: before the time if no message was sent for it, else after it.
fn check_at(now: Timestamp, due: Option<Timestamp>) -> Timestamp {
    match due {
        None => NEVER,
        // early enough to send a message that arrives in time
        Some(d) if d.millis_since(now) > MAX_MESSAGE_DELAY.as_millis() as i64 => d - crate::SWEEP,
        Some(d) => d.max(now) + crate::GRACE,
    }
}

/// Handles one message: works on the run if there is something to do and nobody else does.
pub(crate) async fn wake(defs: &[Def], ctx: &Ctx, workflow: &str, id: &str) -> Result<()> {
    let table = ctx.table::<Row>();
    let started = ctx.now();
    for _ in 0..rondine::limits::UPDATE_RETRIES {
        let Some(doc) = table.get(&header(workflow, id)).await? else { return Ok(()) };
        let Some(mut run) = doc.run().cloned() else { return Ok(()) };
        let Some(def) = defs.iter().find(|d| d.name == workflow) else {
            return Err(Error::internal(format!("there is no workflow `{workflow}` in this app")));
        };
        let now = ctx.now();
        if run.closing {
            return close(ctx, doc.meta().etag.clone(), run).await;
        }
        let cancelled = run.cancel.is_some();
        if run.state.is_finished() || (run.state == State::Paused && !cancelled) {
            return Ok(());
        }
        if let Some(l) = run.lease.as_ref().filter(|l| l.until > now) {
            // most likely it is being worked on; if that worker is gone, this message comes back
            return wake_at(ctx, &run, l.until + Duration::from_secs(1)).await;
        }
        if !(cancelled || run.pause.is_some() || run.ready || run.inbox > 0 || run.lease.is_some() || run.due().is_some_and(|d| d <= now)) {
            // too early, or a repeated message
            return match run.due() {
                Some(d) => wake_at(ctx, &run, d).await,
                None => Ok(()),
            };
        }
        run.crashes += u32::from(run.lease.is_some());
        run.lease = Some(Lease { token: format!("{:032x}", ctx.platform().random_u128()), until: now + LEASE });
        run.check_at = now + crate::GRACE;
        run.commits += 1;
        let meta = match table.replace(&Doc::new(run.row(), doc.meta().clone())).await {
            Ok(m) => m,
            Err(e) if matches!(e.kind(), ErrorKind::PreconditionFailed | ErrorKind::Conflict | ErrorKind::NotFound) => continue,
            Err(e) => return Err(e),
        };
        return work(def, ctx, started, run, meta.etag).await;
    }
    Err(Error::unavailable(format!("{workflow}/{id} changes too often to start working on it")))
}

/// Works on a run until it waits or ends. The lease is ours.
async fn work(def: &Def, ctx: &Ctx, started: Timestamp, mut run: Run, mut etag: String) -> Result<()> {
    loop {
        let read = futures::try_join!(history(ctx, &run), async {
            if run.inbox > 0 { events(ctx, &run_key(&run.workflow, &run.id)).await } else { Ok(Vec::new()) }
        });
        let (history, events) = match read {
            Ok(r) => r,
            Err(e) => {
                // let the next delivery start at once; a lease that is left behind would count as a crash
                let s = Shared::new(ctx.clone(), started, Core::new(run.clone(), etag, Vec::new(), Vec::new()));
                {
                    let mut c = s.core();
                    (c.open, c.marks, c.status) = (run.open.clone(), run.marks.clone(), run.status.clone());
                }
                let _ = s.write(None, false, |r| (r.lease, r.ready) = (None, true)).await;
                return Err(e);
            }
        };
        let s = Shared::new(ctx.clone(), started, Core::new(run.clone(), etag.clone(), history, events));
        let end = if run.cancel.is_some() {
            End::Stopped(Fatal::Cancelled)
        } else if run.pause.is_some() {
            End::Stopped(Fatal::Held)
        } else if run.crashes >= MAX_CRASHES {
            End::Stopped(Fatal::Pause(format!("the function stopped {MAX_CRASHES} times without any progress, while working on {:?}", run.open.keys().collect::<Vec<_>>())))
        } else {
            drive(def, &s).await
        };
        let about = |text: &str| format!("workflow {} {text}", def.name);
        let fatal = match end {
            End::Suspended => return Ok(()),
            End::Restart(input) => {
                let old = s.core().run.pages;
                let written = s
                    .write(None, true, |r| {
                        r.round += 1;
                        r.round_started = ctx.now();
                        r.input = input.clone();
                        (r.pages, r.crashes, r.ready) = (0, 0, true);
                        r.tail.clear();
                        r.open.clear();
                        r.marks.clear();
                        r.kept.clear();
                    })
                    .await;
                match written {
                    Ok(()) => {
                        let round = run.round;
                        (run, etag) = {
                            let mut c = s.core();
                            c.open.clear();
                            c.marks.clear();
                            (c.run.clone(), c.etag.clone())
                        };
                        let table = ctx.table::<Row>();
                        for page in 0..old {
                            table.delete(&Key::from_parts(run_key(&run.workflow, &run.id), page_part(round, page))).await?;
                        }
                        rondine::info!(ctx, about("restarts"), run = run.id, round = run.round);
                        if ctx.now().millis_since(started) > SLICE.as_millis() as i64 {
                            let _ = s.write(None, true, |r| r.lease = None).await;
                            return wake_at(ctx, &run, ctx.now()).await;
                        }
                        continue;
                    }
                    Err(f) => f,
                }
            }
            End::Done(done) => {
                let (state, output, error) = match done {
                    Ok(v) => (State::Completed, Some(v), None),
                    Err(e) => (State::Failed, None, Some(SavedError::from(&e))),
                };
                match finish(&s, state, output, error.clone()).await {
                    Ok(()) => {
                        match &error {
                            None => rondine::info!(ctx, about("completed"), run = run.id),
                            Some(e) => rondine::error!(ctx, about("failed"), run = run.id, error = e.message),
                        }
                        return closed(ctx, &s).await;
                    }
                    Err(f) => f,
                }
            }
            End::Stopped(f) => f,
        };
        return match fatal {
            Fatal::Lost => Ok(()),
            Fatal::Engine(e) => {
                s.core().take_back_starts();
                // let the next delivery start at once
                let _ = s.write(None, false, |r| (r.lease, r.ready) = (None, true)).await;
                Err(e)
            }
            Fatal::Cancelled => {
                let why = s.core().run.cancel.clone().unwrap_or_default();
                {
                    // children are cancelled with it, so they must be known
                    let mut c = s.core();
                    c.open = c.run.open.clone();
                }
                match finish(&s, State::Cancelled, None, Some(SavedError { kind: "Cancelled".into(), message: why.clone() })).await {
                    Ok(()) => {
                        rondine::warn!(ctx, about("was cancelled"), run = run.id, reason = why);
                        closed(ctx, &s).await
                    }
                    Err(Fatal::Engine(e)) => Err(e),
                    Err(_) => Ok(()),
                }
            }
            Fatal::Held => {
                // what was running is saved, so what is open is as the code left it
                let written = s
                    .write(None, true, |r| {
                        r.lease = None;
                        match r.pause.take() {
                            Some(why) => (r.state, r.error, r.check_at) = (State::Paused, Some(paused(&why)), ctx.now()),
                            // resumed before it was paused
                            None => (r.ready, r.check_at) = (true, ctx.now() + crate::GRACE),
                        }
                    })
                    .await;
                let run = s.core().run.clone();
                match written {
                    Err(Fatal::Engine(e)) => Err(e),
                    // a cancellation came in between; it left a message
                    Err(_) => Ok(()),
                    Ok(()) if run.state == State::Paused => {
                        rondine::warn!(ctx, about("is paused"), run = run.id, reason = run.error.map(|e| e.message).unwrap_or_default());
                        Ok(())
                    }
                    Ok(()) => wake_at(ctx, &run, ctx.now()).await,
                }
            }
            Fatal::Pause(why) => {
                rondine::error!(ctx, about("is paused"), run = run.id, reason = why);
                {
                    let mut c = s.core();
                    c.open = c.run.open.clone();
                    c.take_back_starts();
                    c.marks = c.run.marks.clone();
                    c.status = c.run.status.clone();
                }
                let error = paused(&why);
                let pause = |r: &mut Run| (r.state, r.error, r.lease, r.check_at, r.pause) = (State::Paused, Some(error.clone()), None, ctx.now(), None);
                match s.write(None, true, pause).await {
                    Err(Fatal::Engine(e)) => Err(e),
                    // a cancellation came in between; it left a message
                    _ => Ok(()),
                }
            }
        };
    }
}

pub(crate) fn paused(why: &str) -> SavedError {
    SavedError { kind: "Paused".into(), message: why.chars().take(1000).collect() }
}

enum End {
    Suspended,
    Done(Result<Value>),
    Restart(Value),
    Stopped(Fatal),
}

async fn drive(def: &Def, s: &Arc<Shared>) -> End {
    let ctx = &s.ctx;
    let input = s.core().run.input.clone();
    let mut f = (def.run)(Wf { shared: s.clone() }, input);
    let mut beat = ctx.now() + HEARTBEAT;
    let end = loop {
        let now = ctx.now();
        let next = s.core().open.values().filter_map(|o| o.due).filter(|d| *d > now).min().map_or(beat, |d| d.min(beat));
        let tick = Duration::from_millis(next.millis_since(now).clamp(10, HEARTBEAT.as_millis() as i64) as u64);
        let turned = match select(Box::pin(s.turn(&mut f, false)), ctx.platform().sleep(tick)).await {
            Either::Left((t, _)) => Some(t),
            Either::Right(_) => None,
        };
        match turned {
            None => {
                s.core().wake_all();
                if ctx.now() >= beat {
                    if let Err(f) = s.write(None, true, |_| {}).await {
                        break End::Stopped(f);
                    }
                    beat = ctx.now() + HEARTBEAT;
                }
            }
            Some(Turn::Save) => {
                // renews the lease too
                if let Err(f) = s.save_next().await {
                    break End::Stopped(f);
                }
                beat = ctx.now() + HEARTBEAT;
            }
            Some(Turn::Done(done)) => {
                let restart = s.core().restart.take();
                break match restart {
                    Some(input) if input.to_string().len() > crate::MAX_INPUT => {
                        End::Done(Err(Error::limit_exceeded("the workflow restarted with an input larger than 128 KB; store it in a bucket")))
                    }
                    Some(input) => match (def.check)(&input) {
                        Ok(()) => End::Restart(input),
                        Err(e) => End::Done(Err(Error::invalid(format!("the workflow restarted with an input that doesn't fit its type: {}", e.message())))),
                    },
                    None => End::Done(done),
                };
            }
            Some(Turn::Stopped(f)) => break End::Stopped(f),
            Some(Turn::Replayed) => {}
            Some(Turn::Idle) => {
                let (due, yielding, held) = {
                    let c = s.core();
                    (c.due(), c.yielding, c.run.pause.is_some())
                };
                if held {
                    break End::Stopped(Fatal::Held);
                }
                let now = ctx.now();
                if let Some(d) = due.filter(|_| !yielding) {
                    if d <= now {
                        s.core().wake_all();
                        continue;
                    }
                    if d.millis_since(now) <= INLINE_WAIT.as_millis() as i64 && now.millis_since(s.started) < SLICE.as_millis() as i64 {
                        ctx.sleep(Duration::from_millis(d.millis_since(now) as u64)).await;
                        if ctx.now() >= d {
                            s.core().wake_all();
                            continue;
                        }
                    }
                }
                let now = ctx.now();
                let due = if yielding { Some(now) } else { due };
                let saved = s
                    .write(None, yielding, |r| {
                        r.lease = None;
                        r.ready = yielding;
                        r.crashes = 0;
                        r.check_at = check_at(now, due);
                    })
                    .await;
                match saved {
                    Ok(()) => {
                        let run = s.core().run.clone();
                        if let Some(Err(e)) = match due {
                            Some(d) => Some(wake_at(ctx, &run, d).await),
                            None => None,
                        } {
                            break End::Stopped(Fatal::Engine(e));
                        }
                        break End::Suspended;
                    }
                    Err(Fatal::Lost) => {
                        // an event or a cancellation came in, or the run is lost; the next write tells
                        if s.core().run.cancel.is_some() {
                            break End::Stopped(Fatal::Cancelled);
                        }
                        if let Err(e) = s.load_events().await {
                            break End::Stopped(Fatal::Engine(e));
                        }
                        if let Err(f) = s.write(None, true, |_| {}).await {
                            break End::Stopped(f);
                        }
                    }
                    Err(f) => break End::Stopped(f),
                }
            }
        }
    };
    s.core().frozen = true;
    end
}

/// Saves the end of a run.
async fn finish(s: &Shared, state: State, output: Option<Value>, error: Option<SavedError>) -> std::result::Result<(), Fatal> {
    let (output, error, state) = match &output {
        Some(v) if v.to_string().len() > crate::MAX_INPUT => {
            let e = Error::limit_exceeded("the result of the workflow is larger than 128 KB; store it in a bucket");
            (None, Some(SavedError::from(&e)), State::Failed)
        }
        _ => (output, error, state),
    };
    s.core().ending = true;
    s.write(None, true, |r| {
        (r.state, r.output, r.error) = (state, output.clone(), error.clone());
        r.finished = Some(s.ctx.now());
        r.lease = None;
        r.ready = false;
        r.check_at = s.ctx.now() + crate::GRACE;
        if state != State::Cancelled {
            r.open.clear();
        }
        r.closing = r.parent.is_some() || r.pages > 0 || r.inbox > 0 || r.open.values().any(|o| o.child.is_some());
    })
    .await
}

async fn closed(ctx: &Ctx, s: &Shared) -> Result<()> {
    let (run, etag) = {
        let c = s.core();
        (c.run.clone(), c.etag.clone())
    };
    if run.closing { close(ctx, etag, run).await } else { Ok(()) }
}

/// After the end: tells the parent, cancels children, and lets the rows of the run expire. Can be repeated.
async fn close(ctx: &Ctx, etag: String, mut run: Run) -> Result<()> {
    let key = run_key(&run.workflow, &run.id);
    let table = ctx.table::<Row>();
    for (workflow, id) in run.open.values().filter_map(|o| o.child.clone()) {
        match crate::client::cancel(ctx, &workflow, &id, "the workflow that started it was cancelled").await {
            Err(e) if !matches!(e.kind(), ErrorKind::NotFound | ErrorKind::Conflict) => return Err(e),
            _ => {}
        }
    }
    crate::client::tell_parent(ctx, &run).await?;
    let expires = run.finished.unwrap_or(ctx.now()) + crate::KEEP_FINISHED;
    for mut page in rows(ctx, &key, "page/").await? {
        page.expires = Some(expires);
        table.put(&page).await?;
    }
    let mut kept = 0;
    for mut row in rows(ctx, &key, "event/").await? {
        // a failed run may be retried, and then waits for them again
        if run.state == State::Failed && matches!(&row.body, Body::Event(e) if e.round.is_none()) {
            kept += 1;
            row.expires = Some(expires);
            table.put(&row).await?;
        } else {
            table.delete(&Key::from_parts(row.run, row.part)).await?;
        }
    }
    (run.closing, run.inbox) = (false, kept);
    run.open.clear();
    let row = Doc::new(run.row(), known(etag, ctx.now()));
    match table.replace(&row).await {
        // somebody else did the same
        Err(e) if !matches!(e.kind(), ErrorKind::PreconditionFailed | ErrorKind::Conflict | ErrorKind::NotFound) => Err(e),
        _ => Ok(()),
    }
}

/// The schedule: finds runs whose time comes before its next run, and runs that got stuck.
pub(crate) async fn sweep(defs: &[Def], ctx: &Ctx, deadline: Timestamp) -> Result<()> {
    use futures::TryStreamExt;
    let until = ctx.now();
    for def in defs {
        for shard in 0..SHARDS {
            let due = ctx.table::<Row>().query(index_partition(def.name, "open", shard)).sort_key(SortKey::le(&until)).limit(100).stream();
            due.try_for_each_concurrent(16, |doc| async move {
                let Some(mut run) = doc.run().cloned() else { return Ok(()) };
                if ctx.now() > deadline {
                    return Ok(());
                }
                let due = if run.ready || run.closing || run.inbox > 0 || run.pause.is_some() { ctx.now() } else { run.due().unwrap_or(ctx.now()) };
                wake_at(ctx, &run, due).await?;
                run.check_at = due.max(ctx.now()) + crate::GRACE;
                match ctx.table::<Row>().replace(&Doc::new(run.row(), doc.meta().clone())).await {
                    Err(e) if !matches!(e.kind(), ErrorKind::PreconditionFailed | ErrorKind::Conflict | ErrorKind::NotFound) => Err(e),
                    // it has moved on, so it isn't stuck
                    _ => Ok(()),
                }
            })
            .await?;
        }
    }
    Ok(())
}
