//! Starting runs and asking about them, from anywhere with a [`Ctx`].

use crate::follow::{change, missing, poll, read};
use crate::inside::data;
use crate::messages::{JobMessage, Question};
use crate::model::*;
use crate::{JobFn, Wake};
use rondine::blob::BlobRef;
use rondine::{BoxFuture, Ctx, Encrypted, Error, ErrorKind, Result, Timestamp};
use rondine_workflows::{Caller, Child, Wf};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

/// `ctx.job(clean)` in endpoints and all other handlers.
pub trait JobCtx {
    fn job<J: JobFn>(&self, job: J) -> Client<J>;
}
impl JobCtx for Ctx {
    fn job<J: JobFn>(&self, _: J) -> Client<J> {
        Client { ctx: self.clone(), _j: PhantomData }
    }
}

type Read = Arc<dyn Fn(Ctx) -> BoxFuture<'static, Result<String>> + Send + Sync>;

/// Where a secret comes from.
#[derive(Clone)]
enum Source {
    Value(Encrypted<String>),
    Read(Read),
    App,
}
impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("..")
    }
}

/// All secrets of a run together.
const MAX_SECRETS: usize = 64 * 1024;

/// Which secrets there are, and the row with those that have to be stored.
async fn secrets_for<J: JobFn>(ctx: &Ctx, id: &str, sources: &BTreeMap<String, Source>) -> Result<(Secrets, Option<Row>)> {
    let (mut values, mut app) = (BTreeMap::new(), Vec::new());
    for (name, source) in sources {
        check_name("name of a secret", name, 100)?;
        let value = match source {
            Source::App if name.starts_with("RONDINE_") => return Err(Error::invalid(format!("`{name}` is not for jobs"))),
            Source::App => {
                // says at once that it is missing; the value is read again when the container is there
                ctx.secret(name).await?;
                app.push(name.clone());
                continue;
            }
            Source::Value(v) => v.expose().clone(),
            Source::Read(f) => f(ctx.clone()).await?,
        };
        values.insert(name.clone(), value);
    }
    if values.is_empty() {
        return Ok((Secrets { app, ..Default::default() }, None));
    }
    if !J::SECRETS {
        return Err(Error::invalid(format!("the job `{}` gets secrets, so it has to be marked with `#[job(secrets)]`", J::NAME)));
    }
    if values.values().map(String::len).sum::<usize>() > MAX_SECRETS {
        return Err(Error::limit_exceeded(format!("the secrets of a run have more than {MAX_SECRETS} bytes")));
    }
    let part = format!("secrets-{:032x}", ctx.platform().random_u128());
    let secrets = Secrets { given: values.keys().cloned().collect(), part: Some(part.clone()), app };
    Ok((secrets, Some(Row::secrets(J::NAME, id, &part, values))))
}

/// What a run works on: made by [`JobFn::input`].
#[derive(Debug, Clone)]
pub struct Plan<J> {
    input: Result<serde_json::Value>,
    inputs: BTreeMap<String, BlobRef>,
    outputs: BTreeMap<String, BlobRef>,
    secrets: BTreeMap<String, Source>,
    timeout: Option<Duration>,
    attempts: u32,
    _j: PhantomData<fn() -> J>,
}

impl<J: JobFn> Plan<J> {
    pub(crate) fn new(input: &J::Input) -> Self {
        Plan { input: data("input", input), inputs: BTreeMap::new(), outputs: BTreeMap::new(), secrets: BTreeMap::new(), timeout: None, attempts: 1, _j: PhantomData }
    }
    /// A file of the app that the job opens as `name`.
    pub fn file_in(mut self, name: &str, file: &BlobRef) -> Self {
        self.inputs.insert(name.to_owned(), file.clone());
        self
    }
    /// Where the output `name` belongs. Without this it stays in the bucket `jobs` until
    /// [`Client::clean_up`]. It appears as soon as the job has finished that file, even if the job fails later.
    pub fn file_out(mut self, name: &str, file: &BlobRef) -> Self {
        self.outputs.insert(name.to_owned(), file.clone());
        self
    }
    /// A value that only the job can read, with [`Job::secret`](crate::Job::secret), such as a customer's password. It is
    /// stored encrypted until the run is over. The job has to be marked with `#[job(secrets)]`.
    pub fn secret(mut self, name: &str, value: impl Into<String>) -> Self {
        self.secrets.insert(name.to_owned(), Source::Value(Encrypted::new(value.into())));
        self
    }
    /// Like [`Plan::secret`], with a value that is read when the job starts. In a workflow this is the only right way,
    /// because it saves the results of steps as they are.
    pub fn secret_from<F, Fut>(mut self, name: &str, read: F) -> Self
    where
        F: Fn(Ctx) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String>> + Send + 'static,
    {
        self.secrets.insert(name.to_owned(), Source::Read(Arc::new(move |ctx| Box::pin(read(ctx)))));
        self
    }
    /// A secret of the app, declared with `App::secret`, that the job may read under the same name.
    pub fn app_secret(mut self, name: &str) -> Self {
        self.secrets.insert(name.to_owned(), Source::App);
        self
    }
    /// Stops every attempt after this time. Without it there is no limit but the cloud's own.
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
        self
    }
    /// Starts again by itself, up to this many attempts in all, when the container was interrupted or the job
    /// failed with a temporary error (`Unavailable`, `Internal` or a panic). The next attempt gets the last
    /// checkpoint and the finished files. The default is 1. `on_end` runs after the last attempt.
    pub fn attempts(mut self, n: u32) -> Self {
        self.attempts = n.clamp(1, 1000);
        self
    }
}

/// The runs of one job. See [`JobCtx::job`].
#[derive(Clone)]
pub struct Client<J> {
    ctx: Ctx,
    _j: PhantomData<fn() -> J>,
}

/// What is known about a run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Info<T> {
    pub id: String,
    pub state: State,
    pub attempt: u32,
    /// What the job returned, once it is completed.
    pub output: Option<T>,
    /// Why it did not complete.
    pub error: Option<SavedError>,
    /// The files it has finished, also in earlier attempts.
    pub files: BTreeMap<String, BlobRef>,
    pub started: Timestamp,
    pub finished: Option<Timestamp>,
}

impl<T> Info<T> {
    /// A file the job has finished. `NotFound` if there is none.
    pub fn file(&self, name: &str) -> Result<&BlobRef> {
        self.files.get(name).ok_or_else(|| Error::not_found(format!("the run {} has no file `{name}`", self.id)))
    }
}

pub(crate) async fn info<T: DeserializeOwned>(ctx: &Ctx, mut run: Run) -> Result<Info<T>> {
    if run.goes_on() {
        (run.state, run.finished) = (State::Starting, None);
    }
    let output = match run.state {
        State::Completed => ctx.table::<Row>().get(&key(&run.job, &run.id, "result")).await?.and_then(|d| d.into_inner().into_data()).map(serde_json::from_value).transpose()?,
        _ => None,
    };
    Ok(Info {
        id: run.id,
        state: run.state,
        attempt: run.attempt,
        output,
        // before the end it is only why the last start didn't work
        error: run.error.filter(|_| run.state.is_ended()),
        files: run.done.into_iter().map(|(n, d)| (n, d.file)).collect(),
        started: run.started,
        finished: run.finished,
    })
}

async fn start<J: JobFn>(ctx: &Ctx, id: &str, plan: Plan<J>, caller: Option<Caller>) -> Result<()> {
    check_name("run ID", id, 200)?;
    for name in plan.inputs.keys().chain(plan.outputs.keys()) {
        check_name("file name", name, 100)?;
    }
    if plan.timeout.is_some_and(|t| t < Duration::from_secs(1)) {
        return Err(Error::invalid("the timeout of a job is at least 1 second"));
    }
    if ctx.platform().jobs().is_none() {
        return Err(Error::invalid(format!("the target `{}` can't run jobs", ctx.platform().target())));
    }
    let (secrets, stored) = secrets_for::<J>(ctx, id, &plan.secrets).await?;
    let now = ctx.now();
    let run = Run {
        job: J::NAME.into(),
        id: id.into(),
        state: State::Starting,
        attempt: 1,
        token: String::new(),
        starting: None,
        handle: None,
        size: J::SIZE,
        timeout_secs: plan.timeout.map(|t| t.as_secs()),
        inputs: plan.inputs,
        outputs: plan.outputs,
        done: BTreeMap::new(),
        open: BTreeMap::new(),
        broken: BTreeMap::new(),
        secrets,
        key: None,
        answered: 0,
        messages: 0,
        waiting: BTreeMap::new(),
        checkpoint: 0,
        attempts: plan.attempts,
        first: 1,
        caller,
        started: now,
        attempt_asked: now,
        attempt_started: None,
        finished: None,
        cancel: None,
        stopping: None,
        error: None,
        closing: false,
        close_tries: 0,
        poll_at: now,
        sheet_at: now,
    };
    let input = Row::data(&run, "input", plan.input?);
    let mut batch = ctx.table::<Row>().batch(partition(J::NAME, id)).insert(&run.row()).put(&input);
    if let Some(s) = &stored {
        batch = batch.put(s);
    }
    match batch.commit().await {
        Ok(_) => {}
        Err(e) if matches!(e.kind(), ErrorKind::Conflict | ErrorKind::PreconditionFailed) => {
            return Err(Error::conflict(format!("a run {}/{id} already exists", J::NAME)));
        }
        Err(e) => return Err(e),
    }
    poll(ctx, &run, now).await
}

/// `secrets`: from [`secrets_for`]; those of the run were deleted when it ended.
pub(crate) async fn again(ctx: &Ctx, job: &str, id: &str, size: rondine::jobs::Size, secrets: Option<(Secrets, Option<Row>)>) -> Result<()> {
    let now = ctx.now();
    let extra: Vec<Row> = secrets.iter().filter_map(|(_, row)| row.clone()).collect();
    let run = change(ctx, job, id, &extra, |r| {
        if !r.is_over() || r.state == State::Completed {
            return Err(Error::conflict(format!("{} is {}", r.name(), if r.state == State::Completed { "completed" } else { "running" })));
        }
        if r.closing {
            return Err(Error::unavailable(format!("{} is still ending; try again in a moment", r.name())));
        }
        let have = secrets.as_ref().map(|(s, _)| s.given.as_slice()).unwrap_or_default();
        if let Some(name) = r.secrets.given.iter().find(|n| !have.contains(n)) {
            return Err(Error::invalid(format!("{} needs the secret `{name}` again, which was deleted at its end; the app can start it with `again_with`", r.name())));
        }
        if let Some((s, _)) = &secrets {
            r.secrets = s.clone();
        }
        r.next_attempt(now);
        (r.first, r.size) = (r.attempt, size);
        Ok(())
    })
    .await?;
    let table = ctx.table::<Row>();
    for part in ["input", "checkpoint"] {
        if let Some(d) = table.get(&key(job, id, part)).await? {
            table.put(&Row { expires: None, ..d.into_inner() }).await?;
        }
    }
    poll(ctx, &run, now).await
}

pub(crate) async fn cancel(ctx: &Ctx, job: &str, id: &str, reason: &str) -> Result<()> {
    change(ctx, job, id, &[], |r| {
        if r.is_over() {
            return Err(Error::conflict(format!("{} has already ended", r.name())));
        }
        r.cancel.get_or_insert_with(|| reason.chars().take(1000).collect());
        Ok(())
    })
    .await?;
    ctx.send(Wake { job: job.into(), id: id.into(), poll: None }).await
}

pub(crate) async fn clean_up(ctx: &Ctx, job: &str, id: &str) -> Result<()> {
    check_name("run ID", id, 200)?;
    match change(ctx, job, id, &[], |r| {
        if !r.is_over() {
            return Err(Error::conflict(format!("{} is running", r.name())));
        }
        r.done.retain(|n, _| r.outputs.contains_key(n));
        Ok(())
    })
    .await
    {
        // the run may have expired before its files
        Err(e) if e.kind() == missing("", "").kind() => {}
        done => drop(done?),
    }
    let files = ctx.bucket::<Files>();
    // messages are only there if somebody wrote them at the very end
    for prefix in [files_prefix(job, id), format!("inbox/{job}/{id}/"), format!("outbox/{job}/{id}/")] {
        loop {
            let list = files.list(&prefix, None).await?;
            for f in &list.items {
                files.delete(&f.key).await?;
            }
            if list.cursor.is_none() {
                break;
            }
        }
    }
    Ok(())
}

/// `wf.job(..)` in workflows.
pub trait JobWf {
    /// Runs a job and waits for it, for as long as it takes; the workflow doesn't run meanwhile:
    /// `let done = wf.job("clean", clean.input(&options).file_in("in.csv", &file).attempts(3)).await?;`.
    ///
    /// Returns what is known about the completed run: its `output`, and its files with `done.file("rows.jsonl")?`.
    /// A run that did not complete is an error. After [`retry`](rondine_workflows::Client::retry) of the
    /// workflow the job goes on from its last checkpoint. A workflow that ends or restarts cancels its jobs.
    ///
    /// The files stay until a step deletes them: `s.job(clean).clean_up(&done.id)`. The name must stay the same
    /// as long as runs are under way.
    fn job<J: JobFn>(&self, name: &str, plan: Plan<J>) -> Child<Info<J::Output>>;
}
impl JobWf for Wf {
    fn job<J: JobFn>(&self, name: &str, plan: Plan<J>) -> Child<Info<J::Output>> {
        self.outside(name, move |ctx, caller| Box::pin(async move { start_for(&ctx, plan, caller).await }))
    }
}

/// An ID that shows where the run belongs, and that no other place in a workflow has.
fn id_for(c: &Caller) -> String {
    let hash = c.unique().bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3));
    let run: String = c.run().chars().take(80).map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '_' }).collect();
    format!("{}-{run}-{hash:016x}", c.workflow())
}

/// May happen again after a crash, or because the workflow is retried.
async fn start_for<J: JobFn>(ctx: &Ctx, plan: Plan<J>, caller: Caller) -> Result<()> {
    let (id, secrets) = (id_for(&caller), plan.secrets.clone());
    let conflict = match start(ctx, &id, plan, Some(caller.clone())).await {
        Err(e) if e.kind() == ErrorKind::Conflict => e,
        done => return done,
    };
    let Some((run, _)) = read(ctx, J::NAME, &id).await? else { return Err(Error::unavailable(conflict.message().to_owned())) };
    if run.caller.as_ref() != Some(&caller) {
        return Err(conflict);
    }
    if !run.is_over() || caller.answered(ctx).await? {
        return Ok(());
    }
    if run.closing {
        return Err(Error::unavailable(format!("{} is still ending", run.name())));
    }
    if run.state == State::Completed {
        return caller.answer(ctx, Ok(serde_json::to_value(info::<serde_json::Value>(ctx, run).await?)?)).await;
    }
    // the workflow has had the answer and was retried
    let secrets = secrets_for::<J>(ctx, &id, &secrets).await?;
    again(ctx, J::NAME, &id, J::SIZE, Some(secrets)).await
}

impl<J: JobFn> Client<J> {
    /// Starts a run. The ID is yours, for example the import's: 1 to 200 characters of `a-z A-Z 0-9 - . _`. It
    /// is a `Conflict` if a run with it exists, also an ended one, which is kept for 30 days.
    pub async fn start(&self, id: &str, input: &J::Input) -> Result<()> {
        self.start_plan(id, Plan::new(input)).await
    }

    /// Starts a run with files, a time limit or several attempts: `ctx.job(clean).start_plan(id, clean.input(&o).file_in(..))`.
    pub async fn start_plan(&self, id: &str, plan: Plan<J>) -> Result<()> {
        start(&self.ctx, id, plan, None).await
    }

    /// Like [`Client::start_plan`] for handlers and workflow steps that may run twice: `false` if the run already exists,
    /// also if it has ended.
    pub async fn start_once(&self, id: &str, plan: Plan<J>) -> Result<bool> {
        match self.start_plan(id, plan).await {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::Conflict => {
                // whoever saved it may have died before the message was sent. A second one does no harm
                if let Some((run, _)) = read(&self.ctx, J::NAME, id).await?.filter(|(r, _)| r.token.is_empty() && r.attempt == 1 && !r.state.is_ended()) {
                    poll(&self.ctx, &run, run.poll_at).await?;
                }
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// Sends a message to a running job and waits for its answer: `ctx.job(browse).ask(id, "step-3", &Command::Look).await?`.
    /// The job gets it with [`Job::next_message`](crate::Job::next_message), one after the other. This takes 0.3 to 1.5 seconds,
    /// because the job has to look for new messages.
    ///
    /// The key names this one message of the run, with up to 100 characters of `a-z A-Z 0-9 - . _`. The same key is never
    /// delivered twice and always gets the same answer, so a workflow step or a handler can safely repeat it. An error that
    /// the job answers comes back as it is. Besides that:
    ///
    /// - `Unavailable`: no answer within 20 seconds, or the time given with [`Question::wait`]. Ask again with the same key. A
    ///   container needs up to minutes to start.
    /// - `Conflict`: the run has ended or is asked to stop, or another message had this key. If the container
    ///   disappeared in the middle, nobody knows whether the message had an effect, so it is not sent again.
    ///
    /// A message and its answer are JSON of up to 350 KB each and are stored for 30 days: no secrets.
    pub fn ask<M: JobMessage>(&self, id: &str, key: &str, message: &M) -> Question<M> {
        Question::new(&self.ctx, J::NAME, id, key, message)
    }

    /// `None` if there is no such run.
    pub async fn get(&self, id: &str) -> Result<Option<Info<J::Output>>> {
        match read(&self.ctx, J::NAME, id).await? {
            Some((run, _)) => info(&self.ctx, run).await.map(Some),
            None => Ok(None),
        }
    }

    /// Asks a run to stop. It ends as `Cancelled` once its container is gone, also if it returns a result
    /// until then. `Conflict` if it has ended.
    pub async fn cancel(&self, id: &str, reason: &str) -> Result<()> {
        cancel(&self.ctx, J::NAME, id, reason).await
    }

    /// Starts the next attempt of a run that ended without completing. The job gets the same input, its last
    /// checkpoint and the files it has finished. `Conflict` if it is running or completed.
    pub async fn again(&self, id: &str) -> Result<()> {
        again(&self.ctx, J::NAME, id, J::SIZE, None).await
    }

    /// Like [`Client::again`], for a run with secrets: they are deleted when a run ends. Only the secrets of `plan` are
    /// used; the input and the files stay as they were.
    pub async fn again_with(&self, id: &str, plan: Plan<J>) -> Result<()> {
        let secrets = secrets_for::<J>(&self.ctx, id, &plan.secrets).await?;
        again(&self.ctx, J::NAME, id, J::SIZE, Some(secrets)).await
    }

    /// Deletes the files that a run has left in the bucket `jobs`, of all attempts. Files with a place of their
    /// own stay. Nothing happens if there are none; `Conflict` while it runs.
    pub async fn clean_up(&self, id: &str) -> Result<()> {
        clean_up(&self.ctx, J::NAME, id).await
    }
}
