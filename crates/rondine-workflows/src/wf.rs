//! What a workflow function can do.

use crate::engine::{Core, Fatal, Shared};
use crate::model::{Event, Kind, Open, Outcome, Record, SavedError};
use crate::{Caller, Workflow, MAX_STEP, SLICE};
use futures::future::{select, Either};
use rondine::{BoxFuture, Ctx, Error, Result, Timestamp, Ulid};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use std::collections::HashSet;
use std::future::{poll_fn, Future, IntoFuture};
use std::marker::PhantomData;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

/// The handle a workflow function gets.
///
/// The function runs again from the start whenever the workflow goes on, and everything that is already
/// done returns its saved result at once. So outside of steps it must always decide the same: take the
/// time, IDs and random values from here, and do everything with an effect, or whose answer may change, in
/// a [`Wf::step`].
#[derive(Clone)]
pub struct Wf {
    pub(crate) shared: Arc<Shared>,
}

/// Exists as long as the code keeps an operation, also before it is awaited: after a crash the loser of a
/// `select` may be dropped without ever being polled. What it was waiting for is forgotten when it is done, or
/// when the code drops it, such as the loser of a `select`.
struct Kept(Arc<Shared>, String);
impl Drop for Kept {
    fn drop(&mut self) {
        let mut c = self.0.core();
        if !c.frozen {
            c.forget(&self.1);
            c.running.remove(&self.1);
            c.saves.retain(|(r, _)| r.key != self.1);
        }
    }
}

async fn forever<T>() -> T {
    std::future::pending().await
}

impl Wf {
    /// The ID the run was started with.
    pub fn id(&self) -> String {
        self.shared.core().run.id.clone()
    }

    /// How often the workflow has restarted itself with [`Wf::restart`]; 0 the first time.
    pub fn round(&self) -> u64 {
        self.shared.core().run.round
    }

    /// The time, always the same for the same place in the code: when the last finished operation ended.
    pub fn now(&self) -> Timestamp {
        let c = self.shared.core();
        c.cursor.checked_sub(1).map_or(c.run.round_started, |i| c.history[i].at)
    }

    /// A new ID, always the same for the same place in the code. It can be guessed; create anything
    /// that must be secret in a step.
    pub fn ulid(&self) -> Ulid {
        let now = self.now();
        let mut c = self.shared.core();
        c.ids += 1;
        let seed = format!("{}/{}/{}/{}", c.run.workflow, c.run.id, c.run.round, c.ids);
        // two differently started FNV-1a hashes with a final mix
        let half = |start: u64| {
            let mut h = seed.bytes().fold(start, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3));
            h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            h ^ (h >> 31)
        };
        let random = u128::from(half(0xcbf2_9ce4_8422_2325)) << 64 | u128::from(half(0x9e37_79b9_7f4a_7c15));
        Ulid::from_parts(now.as_millis().max(0) as u64, random)
    }

    /// Does something once and saves its result: `wf.step("charge", move |s| charge(s, order.clone())).await?`.
    ///
    /// If the process stops in the middle, the step runs again, so a step may run more than once. Give
    /// [`StepCtx::key`] to services that recognise repeats, or use [`Step::at_most_once`]. A step may take up to 9 minutes, and its
    /// result, or error, up to 350 KB. The name must stay the same as long as runs are under way.
    pub fn step<T, F, Fut>(&self, name: &str, f: F) -> Step<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: Fn(StepCtx) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let key = self.shared.core().key(name);
        Step {
            wf: self.clone(),
            _kept: self.keep(&key),
            key,
            run: Box::new(move |s| Box::pin(f(s))),
            attempts: 8,
            first: Duration::from_secs(1),
            longest: Duration::from_secs(300),
            timeout: MAX_STEP,
            once: false,
            limit: None,
            _t: PhantomData,
        }
    }

    /// Waits, for seconds or months, without running: `wf.sleep("reminder", 30.days()).await`.
    pub fn sleep(&self, name: &str, d: Duration) -> BoxFuture<'static, ()> {
        let until = self.shared.ctx.now() + d;
        self.wait(name, until)
    }

    /// Waits until a time that the code always calculates the same, for example from [`Wf::now`].
    pub fn sleep_until(&self, name: &str, until: Timestamp) -> BoxFuture<'static, ()> {
        self.wait(name, until)
    }

    fn wait(&self, name: &str, until: Timestamp) -> BoxFuture<'static, ()> {
        let (wf, key) = (self.clone(), self.shared.core().key(name));
        let kept = self.keep(&key);
        Box::pin(async move {
            let _kept = kept;
            if wf.recorded(&key, Kind::Sleep).await.is_some() {
                return;
            }
            wf.open(&key, Open::new(Kind::Sleep, Some(until)));
            wf.until_due(&key).await;
            wf.save(&key, Kind::Sleep, Outcome::Ok(Value::Null)).await;
        })
    }

    /// Waits for something sent with [`Run::send`](crate::Client::send):
    /// `wf.event::<Approval>("approved").await?`. Events that arrive earlier wait, in order.
    pub fn event<T: DeserializeOwned + Send + 'static>(&self, name: &str) -> EventWait<T> {
        let key = self.shared.core().key(name);
        EventWait { wf: self.clone(), kept: self.keep(&key), key, name: name.to_owned(), _t: PhantomData }
    }

    /// Starts another workflow and waits for its result. `id` is that run's ID; if it already exists and
    /// this call didn't start it, that is a `Conflict`.
    pub fn child<W: Workflow>(&self, _: W, id: &str, input: &W::Input) -> Child<W::Output> {
        let (id, input) = (id.to_owned(), serde_json::to_value(input));
        let name = format!("{}/{id}", W::NAME);
        let child = Some((W::NAME.to_owned(), id.clone()));
        self.call(&name, child, move |ctx, caller| Box::pin(async move { crate::client::start(&ctx, W::NAME, &id, input?, Some(caller.0)).await }))
    }

    /// Starts something outside and waits until it answers the [`Caller`]. `start` runs again after a crash.
    #[doc(hidden)]
    pub fn outside<T, F>(&self, name: &str, start: F) -> Child<T>
    where
        T: DeserializeOwned + Send + 'static,
        F: FnOnce(Ctx, Caller) -> BoxFuture<'static, Result<()>> + Send + 'static,
    {
        self.call(name, None, start)
    }

    fn call<T, F>(&self, name: &str, child: Option<(String, String)>, start: F) -> Child<T>
    where
        T: DeserializeOwned + Send + 'static,
        F: FnOnce(Ctx, Caller) -> BoxFuture<'static, Result<()>> + Send + 'static,
    {
        let wf = self.clone();
        let key = self.shared.core().key(name);
        let kept = self.keep(&key);
        let limit = Arc::new(OnceLock::<Arc<Limit>>::new());
        let (key_, limit_) = (key.clone(), limit.clone());
        let run = Box::pin(async move {
            let _kept = kept;
            if let Some(r) = wf.recorded(&key, Kind::Child).await {
                return wf.decode(&key, r.out).await;
            }
            wf.turn_comes(&key, limit_.get()).await;
            let mut open = Open::new(Kind::Child, None);
            open.child = child;
            wf.open(&key, open);
            let caller = Caller(wf.shared.parent(&key));
            let started = wf.running(&key, start(wf.shared.ctx.clone(), caller)).await;
            let out = match started {
                Err(e) if e.kind().is_temporary() => {
                    wf.shared.stop(Fatal::Engine(e));
                    return forever().await;
                }
                Err(e) => wf.save(&key, Kind::Child, Outcome::Err((&e).into())).await,
                Ok(()) => {
                    let result = |e: &Event| serde_json::from_value(e.value.clone()).unwrap_or_else(|e| Outcome::Err((&Error::internal(e.to_string())).into()));
                    wf.arrive(&key, Kind::Child, |e, round| e.round == Some(round) && e.name == key, result).await
                }
            };
            wf.decode(&key, out).await
        });
        Child { key: key_, limit, run }
    }

    /// Runs steps, or children, at the same time and returns all results, or the first error:
    /// `wf.all(ids.iter().map(|id| wf.step(..))).await?`. For different types use `futures::try_join!`.
    ///
    /// All of them start at once; with many, set a limit with [`All::at_once`]. Steps share the memory of one
    /// instance. For work that needs an instance of its own use a child. The first error ends the waiting; with
    /// [`All::each`] every operation finishes and has a result of its own.
    pub fn all<S: Parallel>(&self, steps: impl IntoIterator<Item = S>) -> All<S> {
        All { steps: steps.into_iter().collect(), limit: None }
    }

    /// Ends this round and starts the workflow from the beginning with a new input, an empty history and
    /// the latest code: `return wf.restart(&state)`. This is how a workflow can run for years. Events that
    /// haven't been handled are kept.
    pub fn restart<T, I: Serialize>(&self, input: &I) -> Result<T> {
        let input = serde_json::to_value(input)?;
        self.shared.core().restart = Some(input);
        Err(Error::internal("the workflow restarts; return this from the workflow function"))
    }

    /// For changing a workflow while runs are under way: `true` for runs that get to this place for the
    /// first time with the new code, `false` for those that were already past it. Keep the old way in the
    /// `else` until they are finished.
    pub fn since(&self, change: &str) -> bool {
        let mut c = self.shared.core();
        if let Some(known) = c.marks.get(change) {
            return *known;
        }
        // otherwise something after this place was done, or is waiting
        let new = c.live || c.cursor == c.history.len() && c.run.open.is_empty();
        c.marks.insert(change.to_owned(), new);
        new
    }

    /// Says how far the workflow is, for [`Client::get`](crate::Client::get) and `rondine workflows`:
    /// `wf.status(&format!("{done} of {all} shipped"))?`. Replaces what it said before, and stays when the
    /// workflow has ended. Anything that is JSON, up to 16 KB.
    pub fn status<T: Serialize + ?Sized>(&self, status: &T) -> Result<()> {
        let value = serde_json::to_value(status)?;
        if value.to_string().len() > crate::MAX_STATUS {
            return Err(Error::limit_exceeded("the status of a workflow is larger than 16 KB"));
        }
        self.shared.core().status = Some(value);
        Ok(())
    }

    // ------------------------------------------------------------------ inside

    /// The saved result, in its turn: results return in the order in which they were saved, so code that
    /// depends on what finished first decides the same. `None` once everything saved has returned.
    async fn recorded(&self, key: &str, kind: Kind) -> Option<Record> {
        poll_fn(|cx| {
            let mut c = self.shared.core();
            c.requested.insert(key.to_owned());
            match c.history.get(c.cursor) {
                Some(r) if r.key == key && r.kind == kind => {
                    let r = r.clone();
                    c.cursor += 1;
                    c.wake_all();
                    c.progress = true;
                    Poll::Ready(Some(r))
                }
                None if c.live => Poll::Ready(None),
                _ => {
                    c.wait(key, cx);
                    Poll::Pending
                }
            }
        })
        .await
    }

    fn keep(&self, key: &str) -> Kept {
        Kept(self.shared.clone(), key.to_owned())
    }

    /// Registers what is not done yet, or continues it with the times it already had.
    fn open(&self, key: &str, new: Open) {
        self.shared.core().open.entry(key.to_owned()).or_insert(new);
    }

    /// For a step that runs at most once: its result if it must not start, because it did before.
    fn once(&self, key: &str) -> Option<Outcome> {
        let mut c = self.shared.core();
        let begun = c.open.get_mut(key).is_some_and(|o| {
            o.once = true;
            o.begun
        });
        let before = c.run.kept.get(key).cloned();
        drop(c);
        before.or_else(|| {
            begun.then(|| {
                let e = SavedError::interrupted(key, "was interrupted");
                self.shared.log_step(key, 1, self.shared.ctx.now(), Some(&(&e).into()), false);
                Outcome::Err(e)
            })
        })
    }

    /// Returns when it is saved that the step starts, so that no other worker will start it.
    async fn begin(&self, key: &str) {
        {
            let mut c = self.shared.core();
            if let Some(o) = c.open.get_mut(key) {
                o.begun = true;
            }
            c.starting.insert(key.to_owned());
            c.dirty = true;
        }
        poll_fn(|cx| {
            let mut c = self.shared.core();
            // `run` is what was last saved
            if c.run.open.get(key).is_some_and(|o| o.begun) {
                return Poll::Ready(());
            }
            c.wait(key, cx);
            Poll::Pending
        })
        .await;
        let now = self.shared.ctx.now();
        if self.shared.core().run.lease.as_ref().is_none_or(|l| l.until <= now) {
            // this worker stood still for so long that another one may have taken over
            self.shared.stop(Fatal::Lost);
            return forever().await;
        }
        self.shared.core().starting.remove(key);
    }

    /// Returns when fewer than the allowed number are open. Those that were open before a crash go first, so
    /// what is saved doesn't depend on the limit, and it can be changed while runs are under way.
    async fn turn_comes(&self, key: &str, limit: Option<&Arc<Limit>>) {
        let Some(limit) = limit else { return };
        poll_fn(|cx| {
            let mut c = self.shared.core();
            if c.open.contains_key(key) || c.open.keys().filter(|k| limit.keys.contains(*k)).count() < limit.at_once {
                return Poll::Ready(());
            }
            c.wait(key, cx);
            Poll::Pending
        })
        .await
    }

    /// The run isn't suspended while this is under way, unless the code has stopped polling it.
    async fn running<T>(&self, key: &str, f: impl Future<Output = T>) -> T {
        self.shared.core().running.insert(key.to_owned());
        let mut f = std::pin::pin!(f);
        poll_fn(|cx| {
            self.shared.core().wait(key, cx);
            let polled = f.as_mut().poll(cx);
            if polled.is_ready() {
                self.shared.core().running.remove(key);
            }
            polled
        })
        .await
    }

    async fn until_due(&self, key: &str) {
        poll_fn(|cx| {
            let now = self.shared.ctx.now();
            let mut c = self.shared.core();
            match c.open.get(key).and_then(|o| o.due) {
                Some(due) if due > now => {
                    c.wait(key, cx);
                    Poll::Pending
                }
                _ => Poll::Ready(()),
            }
        })
        .await
    }

    /// Waits for the first event that fits, or the time limit if there is one, and saves it.
    async fn arrive(&self, key: &str, kind: Kind, fits: impl Fn(&Event, u64) -> bool, out: impl Fn(&Event) -> Outcome) -> Outcome {
        self.saved(key, kind, |c, now| {
            let claimed = |part: &String| c.saves.iter().any(|(_, p)| p.as_ref() == Some(part));
            if let Some((part, e)) = c.events.iter().find(|(part, e)| fits(e, c.run.round) && !claimed(part)) {
                return Some((out(e), Some(part.clone())));
            }
            c.open.get(key).and_then(|o| o.due).filter(|d| *d <= now).map(|_| (Outcome::TimedOut, None))
        })
        .await
    }

    async fn save(&self, key: &str, kind: Kind, out: Outcome) -> Outcome {
        self.saved(key, kind, |_, _| Some((out.clone(), None))).await
    }

    /// Offers a result to the driver, which saves one at a time, and returns it in its turn like any saved
    /// one. The offer is made again after every save, so that nothing is saved for code that doesn't look at
    /// it any more. Only the driver writes: a write must not stop halfway because this future was dropped.
    async fn saved(&self, key: &str, kind: Kind, offer: impl Fn(&Core, Timestamp) -> Option<(Outcome, Option<String>)>) -> Outcome {
        poll_fn(|cx| {
            let now = self.shared.ctx.now();
            let mut c = self.shared.core();
            if let Some(r) = c.history.get(c.cursor).filter(|r| r.key == key) {
                let out = r.out.clone();
                c.cursor += 1;
                c.wake_all();
                c.progress = true;
                return Poll::Ready(out);
            }
            c.saves.retain(|(r, _)| r.key != key);
            if let Some((out, event)) = offer(&c, now) {
                let row = event.clone().filter(|_| kind == Kind::Event);
                let once = c.open.get(key).is_some_and(|o| o.once);
                c.saves.push_back((Record { key: key.to_owned(), kind, at: now, out, event: row, once }, event));
            }
            c.wait(key, cx);
            Poll::Pending
        })
        .await
    }

    async fn decode<T: DeserializeOwned>(&self, key: &str, out: Outcome) -> Result<T> {
        match out {
            Outcome::Err(e) => Err((&e).into()),
            Outcome::TimedOut => Err(Error::internal("this operation has no time limit")),
            Outcome::Ok(v) => match serde_json::from_value(v) {
                Ok(v) => Ok(v),
                Err(e) => {
                    self.shared.stop(Fatal::Pause(format!("the saved result of `{key}` does not fit its type any more: {e}")));
                    forever().await
                }
            },
        }
    }
}

/// What a step gets: everything a [`Ctx`] can do, and what identifies the step.
#[derive(Clone)]
pub struct StepCtx {
    ctx: Ctx,
    key: String,
    attempt: u32,
}

impl StepCtx {
    /// The same for every attempt of this step, and different for every other step of every run. Use it as
    /// idempotency key.
    pub fn key(&self) -> &str {
        &self.key
    }
    /// 1 the first time.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }
}
impl Deref for StepCtx {
    type Target = Ctx;
    fn deref(&self) -> &Ctx {
        &self.ctx
    }
}

/// A step that is about to run; `.await` it. By default errors that may go away (`Unavailable` and
/// `Internal`) are tried 8 times, after 1, 2, 4… seconds. Other errors are the result at once.
#[must_use = "a step only runs when it is awaited"]
pub struct Step<T> {
    wf: Wf,
    _kept: Kept,
    key: String,
    run: Box<dyn Fn(StepCtx) -> BoxFuture<'static, Result<T>> + Send>,
    attempts: u32,
    first: Duration,
    longest: Duration,
    timeout: Duration,
    once: bool,
    limit: Option<Arc<Limit>>,
    _t: PhantomData<fn() -> T>,
}

impl<T> Step<T> {
    /// How often to try, 1 for only once.
    pub fn attempts(mut self, n: u32) -> Self {
        self.attempts = n.max(1);
        self
    }
    /// How long to wait after the first failure, doubling up to `longest`.
    pub fn backoff(mut self, first: Duration, longest: Duration) -> Self {
        (self.first, self.longest) = (first, longest.max(first));
        self
    }
    /// How long one attempt may take, at most 9 minutes.
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = d.min(MAX_STEP);
        self
    }
    /// For what must never be repeated silently, such as sending an email or a payment without an
    /// idempotency key: see [`OnceStep`].
    pub fn at_most_once(self) -> OnceStep<T> {
        OnceStep(Step { once: true, ..self })
    }
}

/// A step that never starts a second time by itself; `.await` it. Before it starts, the run saves that it is
/// about to.
///
/// - If the process stops in the middle, or the step takes too long, nobody knows whether it was done. It ends
///   with an error that says so. With `?` the run fails and a person can look. To decide in the code, use
///   [`OnceStep::if_known`].
/// - An error that the step itself returns is its result; it isn't tried again. An answer that got lost is an
///   error too, so also then the step may have been done.
/// - [`Client::retry`](crate::Client::retry) doesn't repeat it either, also if something before it is tried
///   again. Only naming it does: `retry_from(id, "email")`.
///
/// In rare cases the step hasn't started although the error says that this isn't known.
#[must_use = "a step only runs when it is awaited"]
pub struct OnceStep<T>(Step<T>);

impl<T: Serialize + DeserializeOwned + Send + 'static> OnceStep<T> {
    /// How long it may take, at most 9 minutes.
    pub fn timeout(self, d: Duration) -> Self {
        OnceStep(self.0.timeout(d))
    }
    /// `None` if it isn't known whether the step was done, for example to ask the service about it:
    /// `if wf.step("email", ..).at_most_once().if_known().await?.is_none() { .. }`.
    pub fn if_known(self) -> BoxFuture<'static, Result<Option<T>>> {
        Box::pin(async move {
            let (wf, key) = (self.0.wf.clone(), self.0.key.clone());
            match self.0.go().await {
                Outcome::Err(e) if e.is_interrupted() => Ok(None),
                out => wf.decode(&key, out).await.map(Some),
            }
        })
    }
}

impl<T: Serialize + DeserializeOwned + Send + 'static> IntoFuture for OnceStep<T> {
    type Output = Result<T>;
    type IntoFuture = BoxFuture<'static, Result<T>>;
    fn into_future(self) -> Self::IntoFuture {
        self.0.into_future()
    }
}

impl<T: Serialize + DeserializeOwned + Send + 'static> IntoFuture for Step<T> {
    type Output = Result<T>;
    type IntoFuture = BoxFuture<'static, Result<T>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let (wf, key) = (self.wf.clone(), self.key.clone());
            let out = self.go().await;
            wf.decode(&key, out).await
        })
    }
}

impl<T: Serialize + DeserializeOwned + Send + 'static> Step<T> {
    async fn go(self) -> Outcome {
        let (wf, key) = (self.wf.clone(), self.key.clone());
        if let Some(r) = wf.recorded(&key, Kind::Step).await {
            return r.out;
        }
        let s = &wf.shared;
        wf.turn_comes(&key, self.limit.as_ref()).await;
        wf.open(&key, Open::new(Kind::Step, None));
        if let Some(out) = self.once.then(|| wf.once(&key)).flatten() {
            return wf.save(&key, Kind::Step, out).await;
        }
        loop {
            wf.until_due(&key).await;
            if s.core().run.pause.is_some() {
                // the run is paused once everything else is done
                return forever().await;
            }
            if s.ctx.now().millis_since(s.started) > SLICE.as_millis() as i64 {
                // the rest in a new invocation, so every step has the same time
                s.core().yielding = true;
                return forever().await;
            }
            if self.once {
                wf.begin(&key).await;
            }
            let failed = s.core().open.get(&key).map_or(0, |o| o.failed);
            let ctx = StepCtx { ctx: s.ctx.clone(), key: s.step_key(&key), attempt: failed + 1 };
            let started = s.ctx.now();
            let done = match wf.running(&key, select((self.run)(ctx), s.ctx.platform().sleep(self.timeout))).await {
                Either::Left((done, _)) => done,
                Either::Right(_) if self.once => {
                    let e = SavedError::interrupted(&key, &format!("took longer than {} s", self.timeout.as_secs()));
                    s.log_step(&key, 1, started, Some(&(&e).into()), false);
                    return wf.save(&key, Kind::Step, Outcome::Err(e)).await;
                }
                Either::Right(_) => Err(Error::unavailable(format!("the step took longer than {} s", self.timeout.as_secs()))),
            };
            let done = done.and_then(|v| {
                let value = serde_json::to_value(&v)?;
                let size = value.to_string().len();
                if size > crate::MAX_RESULT {
                    return Err(Error::limit_exceeded(format!("the result of step `{key}` is {size} bytes, more than 350 KB; store it in a bucket")));
                }
                Ok(value)
            });
            let again = match &done {
                Err(e) => e.kind().is_temporary() && failed + 1 < self.attempts && !self.once,
                Ok(_) => false,
            };
            s.log_step(&key, failed + 1, started, done.as_ref().err(), again);
            let out = match done {
                Ok(v) => Outcome::Ok(v),
                Err(e) if again => {
                    let wait = self.first.saturating_mul(1 << failed.min(20)).min(self.longest);
                    let due = s.ctx.now() + wait;
                    let mut c = s.core();
                    if let Some(o) = c.open.get_mut(&key) {
                        (o.failed, o.due, o.error) = (failed + 1, Some(due), Some((&e).into()));
                    }
                    c.dirty = true;
                    continue;
                }
                Err(e) => Outcome::Err((&e).into()),
            };
            return wf.save(&key, Kind::Step, out).await;
        }
    }
}

/// How many operations of one [`All`] may be open at the same time.
#[doc(hidden)]
#[derive(Debug)]
pub struct Limit {
    keys: HashSet<String>,
    at_once: usize,
}

/// What [`Wf::all`] takes: steps, also those that run at most once, and children.
pub trait Parallel: IntoFuture<Output = Result<Self::Value>, IntoFuture: Send + 'static> {
    type Value: Send + 'static;
    #[doc(hidden)]
    fn key(&self) -> &str;
    #[doc(hidden)]
    fn limit(&mut self, limit: Arc<Limit>);
}

impl<T: Serialize + DeserializeOwned + Send + 'static> Parallel for Step<T> {
    type Value = T;
    fn key(&self) -> &str {
        &self.key
    }
    fn limit(&mut self, limit: Arc<Limit>) {
        self.limit = Some(limit);
    }
}

impl<T: Serialize + DeserializeOwned + Send + 'static> Parallel for OnceStep<T> {
    type Value = T;
    fn key(&self) -> &str {
        &self.0.key
    }
    fn limit(&mut self, limit: Arc<Limit>) {
        self.0.limit(limit);
    }
}

impl<T: Send + 'static> Parallel for Child<T> {
    type Value = T;
    fn key(&self) -> &str {
        &self.key
    }
    fn limit(&mut self, limit: Arc<Limit>) {
        let _ = self.limit.set(limit);
    }
}

/// Another workflow this one waits for; see [`Wf::child`].
#[must_use = "a child only starts when it is awaited"]
pub struct Child<T> {
    key: String,
    limit: Arc<OnceLock<Arc<Limit>>>,
    run: BoxFuture<'static, Result<T>>,
}

impl<T> Future for Child<T> {
    type Output = Result<T>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.run.as_mut().poll(cx)
    }
}

/// Several operations at the same time; `.await` them, or set a limit first. See [`Wf::all`].
#[must_use = "nothing runs until this is awaited"]
pub struct All<S> {
    steps: Vec<S>,
    limit: Option<usize>,
}

impl<S: Parallel> All<S> {
    /// How many may be under way at the same time; the next one starts when one has finished. One that
    /// waits to be tried again counts too. The number can be changed while runs are under way.
    pub fn at_once(mut self, n: usize) -> Self {
        self.limit = Some(n.max(1));
        self
    }

    /// Waits for all of them, also if some fail, and returns a result for each, in their order:
    /// `for r in wf.all(steps).each().await { .. }`.
    pub fn each(self) -> Each<S> {
        Each(self)
    }

    fn start(mut self) -> Vec<S::IntoFuture> {
        if let Some(at_once) = self.limit {
            let limit = Arc::new(Limit { keys: self.steps.iter().map(|s| s.key().to_owned()).collect(), at_once });
            self.steps.iter_mut().for_each(|s| s.limit(limit.clone()));
        }
        self.steps.into_iter().map(IntoFuture::into_future).collect()
    }
}

impl<S: Parallel> IntoFuture for All<S> {
    type Output = Result<Vec<S::Value>>;
    type IntoFuture = BoxFuture<'static, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(futures::future::try_join_all(self.start()))
    }
}

/// Like [`All`], with a result for each operation; see [`All::each`].
#[must_use = "nothing runs until this is awaited"]
pub struct Each<S>(All<S>);

impl<S: Parallel> Each<S> {
    /// See [`All::at_once`].
    pub fn at_once(self, n: usize) -> Self {
        Each(self.0.at_once(n))
    }
}

impl<S: Parallel> IntoFuture for Each<S> {
    type Output = Vec<Result<S::Value>>;
    type IntoFuture = BoxFuture<'static, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(futures::future::join_all(self.0.start()))
    }
}

/// Waiting for an event; `.await` it, or set a time limit first.
#[must_use = "awaiting it waits for the event"]
pub struct EventWait<T> {
    wf: Wf,
    kept: Kept,
    key: String,
    name: String,
    _t: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned + Send + 'static> EventWait<T> {
    /// `None` if nothing arrived in this time.
    pub fn timeout(self, d: Duration) -> BoxFuture<'static, Result<Option<T>>> {
        let due = self.wf.shared.ctx.now() + d;
        Box::pin(self.go(Some(due)))
    }

    async fn go(self, due: Option<Timestamp>) -> Result<Option<T>> {
        let (wf, _kept, key, name) = (self.wf, self.kept, self.key, self.name);
        let out = match wf.recorded(&key, Kind::Event).await {
            Some(r) => r.out,
            None => {
                wf.open(&key, Open::new(Kind::Event, due));
                wf.arrive(&key, Kind::Event, |e, _| e.round.is_none() && e.name == name, |e| Outcome::Ok(e.value.clone())).await
            }
        };
        match out {
            Outcome::TimedOut => Ok(None),
            Outcome::Err(e) => Err((&e).into()),
            // it came from outside, so the workflow decides what to do with it
            Outcome::Ok(v) => serde_json::from_value(v).map(Some).map_err(|e| Error::invalid(format!("event `{name}` does not fit its type: {e}"))),
        }
    }
}

impl<T: DeserializeOwned + Send + 'static> IntoFuture for EventWait<T> {
    type Output = Result<T>;
    type IntoFuture = BoxFuture<'static, Result<T>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.go(None).await?.ok_or_else(|| Error::internal("the event has no time limit")) })
    }
}

impl Core {
    /// Names may repeat, for example in a loop: `ship`, `ship#2`, …
    fn key(&mut self, name: &str) -> String {
        let n = self.names.entry(name.to_owned()).or_default();
        *n += 1;
        if *n == 1 { name.to_owned() } else { format!("{name}#{n}") }
    }
}
