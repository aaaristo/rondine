//! Starting runs and talking to them, from anywhere with a [`Ctx`].

use crate::engine::{events, history, wake_at};
use crate::model::*;
use crate::{Workflow, MAX_INPUT};
use futures::TryStreamExt;
use rondine::key::SortKey;
use rondine::limits::{MAX_MESSAGE_BYTES, UPDATE_RETRIES};
use rondine::{Ctx, Doc, Error, ErrorKind, Result, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::marker::PhantomData;

/// `ctx.workflow(checkout)` in endpoints and all other handlers.
pub trait WorkflowCtx {
    fn workflow<W: Workflow>(&self, workflow: W) -> Client<W>;
}
impl WorkflowCtx for Ctx {
    fn workflow<W: Workflow>(&self, _: W) -> Client<W> {
        Client { ctx: self.clone(), _w: PhantomData }
    }
}

/// The runs of one workflow. See [`WorkflowCtx::workflow`].
#[derive(Clone)]
pub struct Client<W> {
    ctx: Ctx,
    _w: PhantomData<fn() -> W>,
}

/// What is known about a run.
#[derive(Debug, Clone, Serialize)]
pub struct Info<T> {
    pub id: String,
    pub state: State,
    /// What the workflow returned, once it is completed.
    pub output: Option<T>,
    /// Why it failed, was cancelled or is paused.
    pub error: Option<SavedError>,
    pub started: Timestamp,
    pub finished: Option<Timestamp>,
    /// How often it restarted itself.
    pub round: u64,
    /// The names of the steps, sleeps, events and children it is busy with or waits for.
    pub open: Vec<String>,
}

/// Everything saved about a run, to test new code against (see [`crate::testing::replay`]). It has the
/// input and all results, so treat it like the data of the app.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct History {
    pub(crate) run: Run,
    pub(crate) records: Vec<Record>,
}

impl<W: Workflow> Client<W> {
    /// Starts a run. The ID is yours, for example the order's; it is a `Conflict` if a run with it exists,
    /// also a finished one, which is kept for 30 days.
    pub async fn start(&self, id: &str, input: &W::Input) -> Result<()> {
        start(&self.ctx, W::NAME, id, serde_json::to_value(input)?, None).await
    }

    /// Like [`Client::start`] for handlers that may run twice: `false` if the run already exists.
    pub async fn start_once(&self, id: &str, input: &W::Input) -> Result<bool> {
        match self.start(id, input).await {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::Conflict => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Sends an event that the run waits for, or will wait for, with [`Wf::event`](crate::Wf::event). Up to
    /// 64 KB. `NotFound` if there is no such run, `Conflict` if it is finished.
    pub async fn send<E: Serialize>(&self, id: &str, event: &str, value: &E) -> Result<()> {
        let value = serde_json::to_value(value)?;
        if value.to_string().len() > MAX_MESSAGE_BYTES {
            return Err(Error::limit_exceeded(format!("event `{event}` is larger than 64 KB")));
        }
        tell(&self.ctx, W::NAME, id, Event { name: event.to_owned(), value, round: None }, None).await
    }

    /// Ends a run at the next possible moment, also in the middle of a step, together with the children it
    /// waits for. Nothing is undone.
    pub async fn cancel(&self, id: &str, reason: &str) -> Result<()> {
        cancel(&self.ctx, W::NAME, id, reason).await
    }

    /// Lets a paused run go on, after the reason is fixed.
    pub async fn resume(&self, id: &str) -> Result<()> {
        let now = self.ctx.now();
        let run = change(&self.ctx, W::NAME, id, |r| {
            if r.state != State::Paused {
                return Err(Error::conflict(format!("{}/{id} is not paused", W::NAME)));
            }
            (r.state, r.error, r.crashes, r.ready, r.check_at) = (State::Running, None, 0, true, now + crate::GRACE);
            Ok(())
        })
        .await?;
        wake_at(&self.ctx, &run, now).await
    }

    pub async fn get(&self, id: &str) -> Result<Option<Info<W::Output>>> {
        let doc = self.ctx.table::<Row>().get(&header(W::NAME, id)).await?;
        doc.as_deref().and_then(Row::run).map(info::<W>).transpose()
    }

    /// Up to `limit` runs in `state`: those that are due first, or the latest ones that finished.
    /// The list may be a moment behind.
    pub async fn list(&self, state: State, limit: usize) -> Result<Vec<Info<W::Output>>> {
        let group = match state {
            State::Running => "open",
            State::Paused => "paused",
            _ => "closed",
        };
        let shards = futures::future::try_join_all((0..SHARDS).map(|shard| {
            let mut q = self.ctx.table::<Row>().query(index_partition(W::NAME, group, shard));
            if state.is_finished() {
                q = q.desc();
            }
            let found = q.stream().map_ok(Doc::into_inner);
            async move {
                let fits = found.try_filter_map(|row| async move { Ok(row.run().filter(|r| r.state == state).cloned()) });
                futures::StreamExt::take(fits, limit).try_collect::<Vec<Run>>().await
            }
        }))
        .await?;
        let mut all: Vec<Run> = shards.into_iter().flatten().collect();
        all.sort_by_key(|r| r.finished.map_or(r.check_at.as_millis(), |t| -t.as_millis()));
        all.iter().take(limit).map(info::<W>).collect()
    }

    /// Deletes a finished run before its 30 days are over, so its ID can be used again.
    pub async fn remove(&self, id: &str) -> Result<()> {
        let table = self.ctx.table::<Row>();
        let doc = table.get(&header(W::NAME, id)).await?;
        let Some(run) = doc.as_deref().and_then(Row::run) else { return Ok(()) };
        if !run.state.is_finished() || run.closing {
            return Err(Error::conflict(format!("{}/{id} is not finished", W::NAME)));
        }
        // the state last, so that this can be repeated
        let all = table.query(rondine::Partition::from_key(run_key(W::NAME, id))).sort_key(SortKey::begins_with("page/")).stream();
        all.try_for_each(|page| {
            let table = self.ctx.table::<Row>();
            async move { table.delete(&rondine::Entity::key(&*page)).await }
        })
        .await?;
        table.delete(&header(W::NAME, id)).await
    }

    /// Everything saved about a run in its current round, for [`crate::testing::replay`].
    pub async fn history(&self, id: &str) -> Result<Option<History>> {
        let doc = self.ctx.table::<Row>().get(&header(W::NAME, id)).await?;
        let Some(run) = doc.as_deref().and_then(Row::run).cloned() else { return Ok(None) };
        let records = history(&self.ctx, &run).await?;
        Ok(Some(History { run, records }))
    }
}

fn info<W: Workflow>(r: &Run) -> Result<Info<W::Output>> {
    Ok(Info {
        id: r.id.clone(),
        state: r.state,
        output: r.output.clone().map(serde_json::from_value).transpose()?,
        error: r.error.clone(),
        started: r.created,
        finished: r.finished,
        round: r.round,
        open: r.open.keys().cloned().collect(),
    })
}

pub(crate) async fn start(ctx: &Ctx, workflow: &str, id: &str, input: Value, parent: Option<Parent>) -> Result<()> {
    if id.is_empty() || id.len() > 200 || id.chars().any(char::is_control) {
        return Err(Error::invalid(format!("the ID of a workflow run must have 1 to 200 bytes and no control characters: `{}`", id.escape_debug())));
    }
    if input.to_string().len() > MAX_INPUT {
        return Err(Error::limit_exceeded("the input of a workflow is larger than 128 KB; store it in a bucket"));
    }
    let now = ctx.now();
    let run = Run {
        workflow: workflow.to_owned(),
        id: id.to_owned(),
        state: State::Running,
        input,
        output: None,
        error: None,
        created: now,
        finished: None,
        round: 0,
        round_started: now,
        check_at: now + crate::GRACE,
        ready: true,
        closing: false,
        lease: None,
        commits: 0,
        crashes: 0,
        pages: 0,
        tail: Vec::new(),
        open: Default::default(),
        marks: Default::default(),
        parent,
        inbox: 0,
        next_event: 0,
        cancel: None,
    };
    let table = ctx.table::<Row>();
    match table.insert(&run.row()).await {
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::Conflict => {
            let doc = table.get(&header(workflow, id)).await?;
            let same = run.parent.is_some() && doc.as_deref().and_then(Row::run).is_some_and(|r| r.parent == run.parent);
            if !same {
                return Err(Error::conflict(format!("workflow run {workflow}/{id} already exists")));
            }
        }
        Err(e) => return Err(e),
    }
    // if this fails the schedule starts it
    wake_at(ctx, &run, now).await
}

async fn change(ctx: &Ctx, workflow: &str, id: &str, mut f: impl FnMut(&mut Run) -> Result<()>) -> Result<Run> {
    let table = ctx.table::<Row>();
    for _ in 0..UPDATE_RETRIES {
        let (run, doc) = read(ctx, workflow, id).await?;
        let mut run = run;
        f(&mut run)?;
        match table.replace(&Doc::new(run.row(), doc.meta().clone())).await {
            Ok(_) => return Ok(run),
            Err(e) if e.kind() == ErrorKind::PreconditionFailed => {}
            Err(e) => return Err(e),
        }
    }
    Err(Error::unavailable(format!("{workflow}/{id}: too many changes at the same time")))
}

async fn read(ctx: &Ctx, workflow: &str, id: &str) -> Result<(Run, Doc<Row>)> {
    let missing = || Error::not_found(format!("there is no workflow run {workflow}/{id}"));
    let doc = ctx.table::<Row>().get(&header(workflow, id)).await?.ok_or_else(missing)?;
    Ok((doc.run().cloned().ok_or_else(missing)?, doc))
}

pub(crate) async fn cancel(ctx: &Ctx, workflow: &str, id: &str, reason: &str) -> Result<()> {
    let run = change(ctx, workflow, id, |r| {
        if r.state.is_finished() {
            return Err(Error::conflict(format!("{workflow}/{id} is already finished")));
        }
        r.cancel.get_or_insert_with(|| reason.chars().take(1000).collect());
        r.check_at = r.check_at.min(ctx.now() + crate::GRACE);
        Ok(())
    })
    .await?;
    wake_at(ctx, &run, ctx.now()).await
}

/// Puts an event into a run. With `part`, the result of a child, it is only put there once, and it is
/// fine if the run doesn't wait for it any more.
pub(crate) async fn tell(ctx: &Ctx, workflow: &str, id: &str, event: Event, part: Option<String>) -> Result<()> {
    let table = ctx.table::<Row>();
    let partition = || rondine::Partition::from_key(run_key(workflow, id));
    for _ in 0..UPDATE_RETRIES {
        let (mut run, doc) = match read(ctx, workflow, id).await {
            Err(e) if part.is_some() && e.kind() == ErrorKind::NotFound => return Ok(()),
            other => other?,
        };
        if run.state.is_finished() || event.round.is_some_and(|r| r != run.round) {
            return if part.is_some() { Ok(()) } else { Err(Error::conflict(format!("{workflow}/{id} is already finished"))) };
        }
        if run.inbox >= crate::MAX_WAITING_EVENTS {
            return Err(Error::limit_exceeded(format!("{workflow}/{id} has {} events that it hasn't handled", run.inbox)));
        }
        let row = Row {
            run: run_key(workflow, id),
            part: part.clone().unwrap_or_else(|| event_part(run.next_event)),
            body: Body::Event(event.clone()),
            expires: None,
        };
        run.inbox += 1;
        run.next_event += 1;
        // the message may get lost with this process
        run.check_at = run.check_at.min(ctx.now() + crate::GRACE);
        match table.batch(partition()).replace(&Doc::new(run.row(), doc.meta().clone())).insert(&row).commit().await {
            Ok(_) => return wake_at(ctx, &run, ctx.now()).await,
            Err(e) if matches!(e.kind(), ErrorKind::PreconditionFailed | ErrorKind::Conflict) => {
                if part.is_some() && events(ctx, &run_key(workflow, id)).await?.iter().any(|(p, _)| *p == row.part) {
                    return wake_at(ctx, &run, ctx.now()).await;
                }
            }
            Err(e) => return Err(e),
        }
    }
    Err(Error::unavailable(format!("{workflow}/{id}: too many events at the same time")))
}
