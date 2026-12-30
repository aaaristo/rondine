//! Starting runs and asking about them, from anywhere with a [`Ctx`].

use crate::follow::{change, missing, poll, read};
use crate::inside::data;
use crate::model::*;
use crate::{JobFn, Wake};
use rondine::blob::BlobRef;
use rondine::{Ctx, Error, ErrorKind, Result, Timestamp};
use serde::{de::DeserializeOwned, Serialize};
use std::collections::BTreeMap;
use std::marker::PhantomData;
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

/// What a run works on: made by [`JobFn::input`].
#[derive(Debug, Clone)]
pub struct Plan<J> {
    input: Result<serde_json::Value>,
    inputs: BTreeMap<String, BlobRef>,
    outputs: BTreeMap<String, BlobRef>,
    timeout: Option<Duration>,
    _j: PhantomData<fn() -> J>,
}

impl<J: JobFn> Plan<J> {
    pub(crate) fn new(input: &J::Input) -> Self {
        Plan { input: data("input", input), inputs: BTreeMap::new(), outputs: BTreeMap::new(), timeout: None, _j: PhantomData }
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
    /// Stops every attempt after this time. Without it there is no limit but the cloud's own.
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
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
#[derive(Debug, Clone, Serialize)]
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

pub(crate) async fn info<T: DeserializeOwned>(ctx: &Ctx, run: Run) -> Result<Info<T>> {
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

impl<J: JobFn> Client<J> {
    /// Starts a run. The ID is yours, for example the import's: 1 to 200 characters of `a-z A-Z 0-9 - . _`. It
    /// is a `Conflict` if a run with it exists, also an ended one, which is kept for 30 days.
    pub async fn start(&self, id: &str, input: &J::Input) -> Result<()> {
        self.start_plan(id, Plan::new(input)).await
    }

    /// Starts a run with files or a time limit: `ctx.job(clean).start_plan(id, clean.input(&o).file_in(..))`.
    pub async fn start_plan(&self, id: &str, plan: Plan<J>) -> Result<()> {
        check_name("run ID", id, 200)?;
        for name in plan.inputs.keys().chain(plan.outputs.keys()) {
            check_name("file name", name, 100)?;
        }
        if plan.timeout.is_some_and(|t| t < Duration::from_secs(1)) {
            return Err(Error::invalid("the timeout of a job is at least 1 second"));
        }
        if self.ctx.platform().jobs().is_none() {
            return Err(Error::invalid(format!("the target `{}` can't run jobs", self.ctx.platform().target())));
        }
        let now = self.ctx.now();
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
            answered: 0,
            checkpoint: 0,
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
        match self.ctx.table::<Row>().batch(partition(J::NAME, id)).insert(&run.row()).put(&input).commit().await {
            Ok(_) => {}
            Err(e) if matches!(e.kind(), ErrorKind::Conflict | ErrorKind::PreconditionFailed) => {
                return Err(Error::conflict(format!("a run {}/{id} already exists", J::NAME)));
            }
            Err(e) => return Err(e),
        }
        poll(&self.ctx, &run, now).await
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
        change(&self.ctx, J::NAME, id, &[], |r| {
            if r.state.is_ended() {
                return Err(Error::conflict(format!("{} has already ended", r.name())));
            }
            r.cancel.get_or_insert_with(|| reason.chars().take(1000).collect());
            Ok(())
        })
        .await?;
        self.ctx.send(Wake { job: J::NAME.into(), id: id.into(), poll: None }).await
    }

    /// Starts the next attempt of a run that ended without completing. The job gets the same input, its last
    /// checkpoint and the files it has finished. `Conflict` if it is running or completed.
    pub async fn again(&self, id: &str) -> Result<()> {
        let now = self.ctx.now();
        let run = change(&self.ctx, J::NAME, id, &[], |r| {
            if !r.state.is_ended() || r.state == State::Completed {
                return Err(Error::conflict(format!("{} is {}", r.name(), if r.state.is_ended() { "completed" } else { "running" })));
            }
            if r.closing {
                return Err(Error::unavailable(format!("{} is still ending; try again in a moment", r.name())));
            }
            r.attempt += 1;
            (r.state, r.error, r.finished, r.cancel) = (State::Starting, None, None, None);
            (r.handle, r.starting, r.stopping, r.attempt_started) = (None, None, None, None);
            (r.token, r.close_tries, r.attempt_asked, r.poll_at) = (String::new(), 0, now, now);
            r.size = J::SIZE;
            Ok(())
        })
        .await?;
        let table = self.ctx.table::<Row>();
        for part in ["input", "checkpoint"] {
            if let Some(d) = table.get(&key(J::NAME, id, part)).await? {
                table.put(&Row { expires: None, ..d.into_inner() }).await?;
            }
        }
        poll(&self.ctx, &run, now).await
    }

    /// Deletes the files that a run has left in the bucket `jobs`, of all attempts. Files with a place of their
    /// own stay. Nothing happens if there are none; `Conflict` while it runs.
    pub async fn clean_up(&self, id: &str) -> Result<()> {
        check_name("run ID", id, 200)?;
        match change(&self.ctx, J::NAME, id, &[], |r| {
            if !r.state.is_ended() {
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
        let (files, prefix) = (self.ctx.bucket::<Files>(), files_prefix(J::NAME, id));
        loop {
            let list = files.list(&prefix, None).await?;
            for f in &list.items {
                files.delete(&f.key).await?;
            }
            if list.cursor.is_none() {
                return Ok(());
            }
        }
    }
}
