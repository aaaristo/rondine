//! Starting runs and talking to them, from anywhere with a [`Ctx`].

use crate::engine::{events, history, pages, paused, split_tail, wake_at};
use crate::model::*;
use crate::{Workflow, MAX_INPUT};
use futures::TryStreamExt;
use rondine::key::SortKey;
use rondine::limits::{MAX_BATCH_OPS, MAX_MESSAGE_BYTES, UPDATE_RETRIES};
use rondine::{BoxFuture, Ctx, Doc, Error, ErrorKind, Result, Timestamp};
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
    /// What the workflow said last with [`Wf::status`](crate::Wf::status).
    pub status: Option<Value>,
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

    /// Stops a run until [`Client::resume`]. Steps that are under way are finished and saved first; no new
    /// ones start. Time goes on: a sleep or a time limit that ends meanwhile has ended when the run resumes.
    /// Events are kept, and children go on by themselves.
    pub async fn pause(&self, id: &str, reason: &str) -> Result<()> {
        pause(&self.ctx, W::NAME, id, reason).await
    }

    /// Lets a paused run go on, after the reason is fixed.
    pub async fn resume(&self, id: &str) -> Result<()> {
        resume(&self.ctx, W::NAME, id).await
    }

    /// Lets a failed run go on from the step that failed. What was done before it is kept; what was done
    /// after it, for example to clean up, is forgotten and done again if the code gets there, with the same
    /// [`StepCtx::key`](crate::StepCtx::key); events that were handled after it wait again. A child that failed is retried the same way.
    ///
    /// If no step failed but the function itself, everything is kept and the code that is deployed now goes
    /// on from there. It is a `Conflict` if the run hasn't failed, or if it can't be told which step was the
    /// reason; then use [`Client::retry_from`].
    pub async fn retry(&self, id: &str) -> Result<()> {
        retry(&self.ctx, W::NAME, id, None).await
    }

    /// Like [`Client::retry`], from the operation with this name: `ship`, or `ship#2` for the second one.
    pub async fn retry_from(&self, id: &str, operation: &str) -> Result<()> {
        retry(&self.ctx, W::NAME, id, Some(operation)).await
    }

    pub async fn get(&self, id: &str) -> Result<Option<Info<W::Output>>> {
        let doc = self.ctx.table::<Row>().get(&header(W::NAME, id)).await?;
        doc.as_deref().and_then(Row::run).map(info::<W>).transpose()
    }

    /// Up to `limit` runs in `state`: those that are due first, or the latest ones that finished.
    /// The list may be a moment behind.
    pub async fn list(&self, state: State, limit: usize) -> Result<Vec<Info<W::Output>>> {
        list(&self.ctx, W::NAME, state, limit).await?.iter().map(info::<W>).collect()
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
        for prefix in ["page/", "event/"] {
            let all = table.query(rondine::Partition::from_key(run_key(W::NAME, id))).sort_key(SortKey::begins_with(prefix)).stream();
            all.try_for_each(|row| {
                let table = self.ctx.table::<Row>();
                async move { table.delete(&rondine::Entity::key(&*row)).await }
            })
            .await?;
        }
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
        status: r.status.clone(),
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
        status: None,
        inbox: 0,
        next_event: 0,
        cancel: None,
        pause: None,
        kept: Default::default(),
    };
    let table = ctx.table::<Row>();
    match table.insert(&run.row()).await {
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::Conflict => {
            let doc = table.get(&header(workflow, id)).await?;
            let Some(theirs) = doc.as_deref().and_then(Row::run).filter(|r| r.parent.is_some() && r.parent == run.parent) else {
                return Err(Error::conflict(format!("workflow run {workflow}/{id} already exists")));
            };
            if theirs.state.is_finished() {
                // a parent that was retried may have missed the answer
                return tell_parent(ctx, theirs).await;
            }
        }
        Err(e) => return Err(e),
    }
    // if this fails the schedule starts it
    wake_at(ctx, &run, now).await
}

pub(crate) async fn list(ctx: &Ctx, workflow: &str, state: State, limit: usize) -> Result<Vec<Run>> {
    let group = match state {
        State::Running => "open",
        State::Paused => "paused",
        _ => "closed",
    };
    let shards = futures::future::try_join_all((0..SHARDS).map(|shard| {
        let mut q = ctx.table::<Row>().query(index_partition(workflow, group, shard));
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
    all.truncate(limit);
    Ok(all)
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

pub(crate) async fn read(ctx: &Ctx, workflow: &str, id: &str) -> Result<(Run, Doc<Row>)> {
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

pub(crate) async fn pause(ctx: &Ctx, workflow: &str, id: &str, reason: &str) -> Result<()> {
    let run = change(ctx, workflow, id, |r| {
        match r.state {
            State::Running => {}
            State::Paused => return Err(Error::conflict(format!("{workflow}/{id} is already paused"))),
            _ => return Err(Error::conflict(format!("{workflow}/{id} is already finished"))),
        }
        if r.lease.is_none() {
            (r.state, r.error, r.check_at) = (State::Paused, Some(paused(reason)), ctx.now());
        } else {
            // its worker does it
            r.pause = Some(reason.chars().take(1000).collect());
            r.check_at = r.check_at.min(ctx.now() + crate::GRACE);
        }
        Ok(())
    })
    .await?;
    if run.pause.is_some() { wake_at(ctx, &run, ctx.now()).await } else { Ok(()) }
}

pub(crate) async fn resume(ctx: &Ctx, workflow: &str, id: &str) -> Result<()> {
    let now = ctx.now();
    let run = change(ctx, workflow, id, |r| {
        // it may not have got to pausing yet
        if r.state != State::Paused && (r.state.is_finished() || r.pause.is_none()) {
            return Err(Error::conflict(format!("{workflow}/{id} is not paused")));
        }
        if r.state == State::Paused {
            (r.state, r.error, r.crashes, r.ready, r.check_at) = (State::Running, None, 0, true, now + crate::GRACE);
        }
        r.pause = None;
        Ok(())
    })
    .await?;
    wake_at(ctx, &run, now).await
}

/// The place in the history of a failed run from which it is tried again.
fn retry_at(run: &Run, records: &[Record], from: Option<&str>) -> Result<usize> {
    let name = run_key(&run.workflow, &run.id);
    if let Some(from) = from {
        return records.iter().position(|r| r.key == from).ok_or_else(|| Error::not_found(format!("{name} has not finished an operation `{from}`")));
    }
    let failed: Vec<usize> = (0..records.len()).filter(|i| matches!(records[*i].out, Outcome::Err(_))).collect();
    let Some(last) = failed.last() else { return Ok(records.len()) };
    let reason = failed.iter().rev().find(|i| matches!((&records[**i].out, &run.error), (Outcome::Err(e), Some(why)) if SavedError::from(&Error::from(e)) == *why));
    match reason {
        Some(i) => Ok(*i),
        // the code may have changed the error
        None if *last + 1 == records.len() => Ok(*last),
        None => {
            let names: Vec<&str> = failed.iter().map(|i| records[*i].key.as_str()).collect();
            Err(Error::conflict(format!("{name} has another error than its failed operations {names:?}; say from which one to try again")))
        }
    }
}

/// `ship#2` is the second one named `ship`.
fn name_of(key: &str) -> &str {
    match key.rsplit_once('#') {
        Some((name, n)) if n.parse::<u32>().is_ok_and(|n| n > 1) => name,
        _ => key,
    }
}

pub(crate) fn retry<'a>(ctx: &'a Ctx, workflow: &'a str, id: &'a str, from: Option<&'a str>) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let table = ctx.table::<Row>();
        let key = run_key(workflow, id);
        for _ in 0..UPDATE_RETRIES {
            let (mut run, doc) = read(ctx, workflow, id).await?;
            if run.state != State::Failed {
                return Err(Error::conflict(format!("{key} has not failed")));
            }
            if run.closing {
                return Err(Error::unavailable(format!("{key} is still finishing; try again in a moment")));
            }
            let records = history(ctx, &run).await?;
            // it may have been given up while it ran, and then it isn't in the history
            let given_up = from.filter(|f| run.kept.contains_key(*f) && !records.iter().any(|r| r.key == *f));
            let at = retry_at(&run, &records, if given_up.is_some() { None } else { from })?;
            if let Some(r) = records.get(at).filter(|r| r.once && from.is_none_or(|f| f != r.key)) {
                let k = &r.key;
                return Err(Error::conflict(format!("{key} would repeat `{k}`, which runs at most once and may have been done; check that first, and to do it again, retry from `{k}`")));
            }
            // what must not be repeated by the way keeps its result
            run.kept.retain(|k, _| from != Some(k.as_str()));
            run.kept.extend(records[at..].iter().filter(|r| r.once && from != Some(r.key.as_str())).map(|r| (r.key.clone(), r.out.clone())));
            if serde_json::to_vec(&run.kept)?.len() > crate::engine::MAX_TAIL {
                let names: Vec<&String> = run.kept.keys().collect();
                return Err(Error::limit_exceeded(format!("{key} can't be tried again from there: the results of {names:?}, which run at most once, are too large to keep")));
            }

            // the child first: if it is done before this run goes on, this run asks for its result
            if let Some(r) = records.get(at).filter(|r| r.kind == Kind::Child && matches!(r.out, Outcome::Err(_))) {
                let us = Parent { workflow: workflow.to_owned(), id: id.to_owned(), round: run.round, key: r.key.clone() };
                for child in [r.key.as_str(), name_of(&r.key)] {
                    let Some((w, c)) = child.split_once('/') else { continue };
                    let doc = table.get(&header(w, c)).await?;
                    let Some(theirs) = doc.as_deref().and_then(Row::run).filter(|r| r.parent.as_ref() == Some(&us)) else { continue };
                    match theirs.state {
                        State::Failed => retry(ctx, w, c, None).await?,
                        State::Cancelled => return Err(Error::conflict(format!("{key} failed because its child {child} was cancelled; remove that run to start it again"))),
                        _ => {}
                    }
                    break;
                }
            }

            // pages that stay must not expire; the one that is cut becomes the recent history again
            let (mut kept, had) = (0, run.pages as usize);
            run.pages = 0;
            for row in pages(ctx, &run).await?.into_iter().take(had) {
                let Body::Page(p) = &row.body else { continue };
                if kept + p.len() > at {
                    break;
                }
                kept += p.len();
                run.pages += 1;
                table.put(&Row { expires: None, ..row }).await?;
            }
            run.tail = records[kept..at].to_vec();
            let page = split_tail(&mut run);

            (run.state, run.output, run.error, run.finished) = (State::Running, None, None, None);
            (run.crashes, run.ready, run.check_at) = (0, true, ctx.now() + crate::GRACE);
            (run.cancel, run.pause) = (None, None);
            // events that nobody waited for must not expire either
            let waiting = events(ctx, &key).await?;
            for (part, e) in &waiting {
                table.put(&Row { run: key.clone(), part: part.clone(), body: Body::Event(e.clone()), expires: None }).await?;
            }
            run.inbox = waiting.len() as u32;
            // and those that were handled after this place are there again
            let again: Vec<Row> = records[at..]
                .iter()
                .filter_map(|r| match (&r.kind, &r.out) {
                    (Kind::Event, Outcome::Ok(v)) => Some((r.event.clone()?, Event { name: name_of(&r.key).to_owned(), value: v.clone(), round: None })),
                    _ => None,
                })
                .map(|(part, e)| {
                    run.inbox += 1;
                    Row { run: key.clone(), part, body: Body::Event(e), expires: None }
                })
                .collect();
            if again.len() + 2 > MAX_BATCH_OPS {
                return Err(Error::limit_exceeded(format!("{key} has handled {} events after the failed operation, too many to take back", again.len())));
            }
            let mut batch = table.batch(rondine::Partition::from_key(key.clone())).replace(&Doc::new(run.row(), doc.meta().clone()));
            if let Some(p) = &page {
                batch = batch.put(p);
            }
            for e in &again {
                batch = batch.insert(e);
            }
            match batch.commit().await {
                Ok(_) => return wake_at(ctx, &run, ctx.now()).await,
                Err(e) if matches!(e.kind(), ErrorKind::PreconditionFailed | ErrorKind::Conflict) => {}
                Err(e) => return Err(e),
            }
        }
        Err(Error::unavailable(format!("{key}: too many changes at the same time")))
    })
}

/// Gives the result of a finished run to the one that started it.
pub(crate) async fn tell_parent(ctx: &Ctx, run: &Run) -> Result<()> {
    let Some(p) = &run.parent else { return Ok(()) };
    let out = match (&run.output, &run.error) {
        (Some(v), _) => Outcome::Ok(v.clone()),
        (None, Some(e)) => Outcome::Err(e.clone()),
        (None, None) => Outcome::Ok(Value::Null),
    };
    answer(ctx, p, out).await
}

pub(crate) async fn answer(ctx: &Ctx, p: &Parent, out: Outcome) -> Result<()> {
    let event = Event { name: p.key.clone(), value: serde_json::to_value(out)?, round: Some(p.round) };
    tell(ctx, &p.workflow, &p.id, event, Some(answer_part(p))).await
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
