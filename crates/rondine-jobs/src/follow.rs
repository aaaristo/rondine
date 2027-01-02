//! The app's side of a run: starts the container, takes over its reports, notices when it is gone.
//!
//! One message per run comes back while it is active. A report wakes the app up at once, without a message of
//! its own. If the message gets lost, the schedule sends a new one. Everything is saved with conditional
//! writes, and whatever follows from a saved state can be done twice.

use crate::model::*;
use crate::messages::take_answers;
use crate::{secrets, Def, Wake, LINKS, PARTS_AHEAD};
use futures::{StreamExt, TryStreamExt};
use rondine::blob::{BlobRef, BlobStore, PresignMethod};
use rondine::jobs::{base_key, ContainerState, JobRunner, JobStart, JOB_VAR, LINK_VAR};
use rondine::key::SortKey;
use rondine::limits::{MAX_PARTS, UPDATE_RETRIES};
use rondine::upload::UploadAt;
use rondine::{Bucket, Ctx, Doc, Error, ErrorKind, Result, Timestamp, UploadRef};
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;

/// Whoever starts a container and is silent for this long has died.
const STARTING: Duration = Duration::from_secs(120);
/// How long the app tries to start a container.
const START_FOR: Duration = Duration::from_secs(15 * 60);
/// So long after its start a cloud may not know a container yet.
const UNKNOWN: Duration = Duration::from_secs(60);
/// A container that was asked to stop is given up after this time.
const STOP: Duration = Duration::from_secs(180);
/// How old links get.
const RENEW: Duration = Duration::from_secs(45 * 60);
/// How late a message may be before the schedule sends another one.
const GRACE: Duration = Duration::from_secs(5 * 60);
/// How often `on_end` is tried.
const CLOSE_TRIES: u32 = 10;

fn runner(ctx: &Ctx) -> Result<Arc<dyn JobRunner>> {
    ctx.platform().jobs().ok_or_else(|| Error::invalid(format!("the target `{}` can't run jobs", ctx.platform().target())))
}

pub(crate) async fn read(ctx: &Ctx, job: &str, id: &str) -> Result<Option<(Run, Doc<Row>)>> {
    let Some(doc) = ctx.table::<Row>().get(&key(job, id, "run")).await? else { return Ok(None) };
    Ok(doc.run().cloned().map(|r| (r, doc)))
}

/// Saves the run and what belongs to it, if nobody else changed it. `false`: read it again.
pub(crate) async fn save(ctx: &Ctx, run: &Run, doc: &Doc<Row>, extra: &[Row]) -> Result<bool> {
    let mut batch = ctx.table::<Row>().batch(partition(&run.job, &run.id)).replace(&Doc::new(run.row(), doc.meta().clone()));
    for r in extra {
        batch = batch.put(r);
    }
    match batch.commit().await {
        Ok(_) => Ok(true),
        Err(e) if matches!(e.kind(), ErrorKind::PreconditionFailed | ErrorKind::Conflict) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Changes a run from outside.
pub(crate) async fn change(ctx: &Ctx, job: &str, id: &str, extra: &[Row], mut f: impl FnMut(&mut Run) -> Result<()>) -> Result<Run> {
    for _ in 0..UPDATE_RETRIES {
        let Some((mut run, doc)) = read(ctx, job, id).await? else { return Err(missing(job, id)) };
        f(&mut run)?;
        if save(ctx, &run, &doc, extra).await? {
            return Ok(run);
        }
    }
    Err(busy(job, id))
}
pub(crate) fn missing(job: &str, id: &str) -> Error {
    Error::not_found(format!("there is no run {job}/{id}"))
}
fn busy(job: &str, id: &str) -> Error {
    Error::unavailable(format!("{job}/{id}: too many changes at the same time"))
}

/// Sends the message that looks after the run next.
pub(crate) async fn poll(ctx: &Ctx, run: &Run, at: Timestamp) -> Result<()> {
    let ms = at.millis_since(ctx.now()).max(0) as u64;
    ctx.send_delayed(Wake { job: run.job.clone(), id: run.id.clone(), poll: Some(at.as_millis()) }, Duration::from_secs(ms.div_ceil(1000))).await
}

/// Reports tell about everything but a container that is gone, so looking after it can become rare.
fn next_poll(run: &Run, now: Timestamp) -> Timestamp {
    let age = now.millis_since(run.attempt_started.unwrap_or(run.attempt_asked)).max(0) as u64 / 1000;
    let next = now + Duration::from_secs(if run.stopping.is_some() { 5 } else { (age / 6).clamp(5, 60) });
    run.limit().filter(|l| *l > now).map_or(next, |l| next.min(l))
}

/// Handles one message (`poll`) or report. `poll`: only the message that the run waits for counts, so there is
/// never more than one chain of them.
pub(crate) async fn follow(defs: &[Def], ctx: &Ctx, job: &str, id: &str, poll_at: Option<i64>) -> Result<()> {
    let mut sent = None;
    for _ in 0..UPDATE_RETRIES {
        let Some((mut run, doc)) = read(ctx, job, id).await? else { return Ok(()) };
        if run.closing {
            return close(defs, ctx, run, doc).await;
        }
        let chain = poll_at == Some(run.poll_at.as_millis());
        if let (true, None, false, Some(c)) = (chain, &run.cancel, run.state.is_ended(), &run.caller) {
            if !c.waits(ctx).await? {
                run.cancel = Some("the workflow that waited for it has ended".into());
            }
        }
        if run.state.is_ended() || (poll_at.is_some() && !chain) {
            return Ok(());
        }
        if chain {
            // before anything is saved: if this fails or dies, the same message comes again and still counts
            let at = match sent {
                Some(at) => at,
                None => {
                    let at = next_poll(&run, ctx.now());
                    poll(ctx, &run, at).await?;
                    *sent.insert(at)
                }
            };
            run.poll_at = at;
        }
        let done = if run.handle.is_none() { begin(defs, ctx, run, doc).await? } else { look(ctx, run, doc, chain).await? };
        match done {
            Next::Done => return Ok(()),
            Next::Again => {}
            Next::Close(run) => {
                let Some((run, doc)) = read(ctx, &run.job, &run.id).await? else { return Ok(()) };
                return if run.closing { close(defs, ctx, run, doc).await } else { Ok(()) };
            }
        }
    }
    Err(busy(job, id))
}

/// Handles a report that has arrived.
pub(crate) async fn reported(defs: &[Def], ctx: &Ctx, report: &str) -> Result<()> {
    let Some((job, id)) = run_of(report) else { return Ok(()) };
    let run = read(ctx, job, id).await?.map(|(r, _)| r);
    if run.is_some_and(|r| report_key(&r) == report && (r.closing || !r.state.is_ended())) {
        return follow(defs, ctx, job, id, None).await;
    }
    // from a container that doesn't count any more
    ctx.bucket::<Files>().delete(report).await
}

enum Next {
    Done,
    /// Somebody else changed the run.
    Again,
    Close(Box<Run>),
}

fn end(run: &mut Run, now: Timestamp, state: State, error: Option<SavedError>) {
    (run.state, run.error, run.finished, run.closing) = (state, error, Some(now), true);
    (run.starting, run.stopping) = (None, None);
}

async fn save_end(ctx: &Ctx, mut run: Run, doc: &Doc<Row>, state: State, error: Option<SavedError>, extra: &[Row]) -> Result<Next> {
    end(&mut run, ctx.now(), state, error);
    Ok(if save(ctx, &run, doc, extra).await? { Next::Close(Box::new(run)) } else { Next::Again })
}

fn cancelled(run: &Run) -> (State, Option<SavedError>) {
    match &run.cancel {
        Some(why) => (State::Cancelled, Some(SavedError { kind: "Cancelled".into(), message: why.clone() })),
        None => (State::TimedOut, Some(SavedError { kind: "TimedOut".into(), message: format!("the job took longer than {} seconds", run.timeout_secs.unwrap_or(0)) })),
    }
}

/// There is no container yet.
async fn begin(defs: &[Def], ctx: &Ctx, mut run: Run, doc: Doc<Row>) -> Result<Next> {
    let now = ctx.now();
    if let Some(since) = run.starting {
        if now.millis_since(since) < STARTING.as_millis() as i64 {
            return Ok(if save(ctx, &run, &doc, &[]).await? { Next::Done } else { Next::Again });
        }
        run.starting = None;
    }
    if run.cancel.is_some() {
        let (state, error) = cancelled(&run);
        return save_end(ctx, run, &doc, state, error, &[]).await;
    }
    if now.millis_since(run.attempt_asked) > START_FOR.as_millis() as i64 {
        let why = run.error.take().map(|e| e.message).unwrap_or_else(|| "no answer from the cloud".into());
        let error = SavedError { kind: "Interrupted".into(), message: format!("the container could not be started: {why}") };
        return save_end(ctx, run, &doc, State::Interrupted, Some(error), &[]).await;
    }

    // the last container may exist all the same; without its sheet it ends by itself. After a failed start its files are
    // already deleted, but it may have reported since then, and with the new token nobody would find that
    forget(ctx, &run).await?;
    // from here on nobody else starts one
    run.token = ctx.ulid().to_string().to_ascii_lowercase();
    run.starting = Some(now);
    (run.answered, run.checkpoint, run.sheet_at, run.key) = (0, 0, now, None);
    run.broken.clear();
    if !save(ctx, &run, &doc, &[]).await? {
        return Ok(Next::Again);
    }
    let handle = match launch(defs, ctx, &run).await {
        Ok(h) => h,
        Err(e) => {
            rondine::warn!(ctx, "a job could not be started", job = run.job, run = run.id, error = e.to_string());
            // it may have worked all the same; without its sheet that container ends by itself
            forget(ctx, &run).await?;
            let token = run.token.clone();
            let error = SavedError::from(&e);
            // a wrong request stays wrong
            let hopeless = matches!(e.kind(), ErrorKind::Invalid | ErrorKind::NotFound | ErrorKind::LimitExceeded);
            let mut over = None;
            let kept = change(ctx, &run.job, &run.id, &[], |r| {
                if r.token == token && r.handle.is_none() && !r.state.is_ended() {
                    (r.starting, r.error) = (None, Some(error.clone()));
                    if hopeless {
                        end(r, now, State::Failed, Some(error.clone()));
                    }
                    over = Some(hopeless);
                }
                Ok(())
            })
            .await?;
            return Ok(if over == Some(true) { Next::Close(Box::new(kept)) } else { Next::Done });
        }
    };
    let (token, mut ours) = (run.token.clone(), false);
    let saved = change(ctx, &run.job, &run.id, &[], |r| {
        ours = r.token == token && !r.state.is_ended();
        if ours {
            (r.starting, r.error, r.attempt_started) = (None, None, Some(ctx.now()));
            r.handle = Some(handle.clone());
        }
        Ok(())
    })
    .await;
    match saved {
        Ok(_) if ours => Ok(Next::Done),
        // this took so long that another container was started, or the run was removed
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => {
            runner(ctx)?.stop(&handle).await?;
            Ok(Next::Done)
        }
    }
}

async fn launch(defs: &[Def], ctx: &Ctx, run: &Run) -> Result<String> {
    let runner = runner(ctx)?;
    let table = ctx.table::<Row>();
    let input = table.get(&key(&run.job, &run.id, "input")).await?.and_then(|d| d.into_inner().into_data()).unwrap_or_default();
    let checkpoint = table.get(&key(&run.job, &run.id, "checkpoint")).await?.and_then(|d| d.into_inner().into_data());
    put_json(ctx, &start_key(run), &Start { id: run.id.clone(), attempt: run.attempt, input, checkpoint }).await?;
    let link = write_sheet(ctx, run).await?;
    let env = [(JOB_VAR.to_owned(), run.job.clone()), (LINK_VAR.to_owned(), link)].into();
    let base = defs.iter().find(|d| d.job.info.name == run.job).and_then(|d| d.job.info.base).map(base_key);
    runner.start(JobStart { job: run.job.clone(), token: run.token.clone(), size: run.size, base, env }).await
}

/// There is a container: is it still there, and what does it say?
async fn look(ctx: &Ctx, mut run: Run, doc: Doc<Row>, chain: bool) -> Result<Next> {
    let runner = runner(ctx)?;
    let handle = run.handle.clone().unwrap_or_default();
    let now = ctx.now();
    // first this and then the report, because a report is the last thing a container does
    let container = if chain {
        match runner.state(&handle).await {
            Ok(ContainerState::Gone) if now.millis_since(run.attempt_started.unwrap_or(now)) < UNKNOWN.as_millis() as i64 => ContainerState::Starting,
            Ok(s) => s,
            Err(e) => {
                rondine::warn!(ctx, "the state of a job is unknown", job = run.job, run = run.id, error = e.to_string());
                ContainerState::Running
            }
        }
    } else {
        ContainerState::Running
    };
    let gone = matches!(container, ContainerState::Exited(_) | ContainerState::Gone);
    let report = get_json::<Report>(ctx, &report_key(&run)).await?;

    let mut extra = Vec::new();
    let mut fresh = false;
    if let Some(r) = report {
        run.state = State::Running;
        // the report was announced again, perhaps because the last sheet got lost
        fresh = !chain;
        if r.no > run.answered {
            fresh = true;
            take_over(ctx, &mut run, &r).await?;
            take_key(ctx, &mut run, r.key.as_deref());
            if let Some((number, value)) = r.checkpoint.filter(|(n, _)| *n > run.checkpoint) {
                run.checkpoint = number;
                extra.push(Row::data(&run, "checkpoint", value));
            }
            run.answered = r.no;
        }
        // whoever asked for the end doesn't want the result any more
        if let Some(e) = r.end.filter(|_| run.stopping.is_none() && run.cancel.is_none()) {
            let (state, error) = match e {
                End::Ok(v) => {
                    extra.push(Row::data(&run, "result", v));
                    (State::Completed, None)
                }
                End::Err(e) => (State::Failed, Some(e)),
            };
            return save_end(ctx, run, &doc, state, error, &extra).await;
        }
    } else if container == ContainerState::Running && chain {
        run.state = State::Running;
    }

    if run.stopping.is_none() && (run.cancel.is_some() || run.time_is_up(now)) {
        run.stopping = Some(now);
    }
    if let Some(since) = run.stopping {
        if gone || now.millis_since(since) > STOP.as_millis() as i64 {
            let (state, error) = cancelled(&run);
            return save_end(ctx, run, &doc, state, error, &extra).await;
        }
        // before it is saved, so that it is not forgotten; again and again, because it may not have worked
        runner.stop(&handle).await?;
    } else if gone {
        let how = match container {
            // the system killed it
            ContainerState::Exited(Some(137)) => "it was killed, probably because it ran out of memory".into(),
            ContainerState::Exited(Some(code)) => format!("it ended with exit code {code} and without a result"),
            ContainerState::Exited(None) => "it ended without a result".into(),
            _ => "the cloud no longer knows it".into(),
        };
        let error = SavedError { kind: "Interrupted".into(), message: format!("the container is gone: {how}") };
        return save_end(ctx, run, &doc, State::Interrupted, Some(error), &extra).await;
    }

    fresh |= now.millis_since(run.sheet_at) > RENEW.as_millis() as i64;
    let days = days_passed(run.attempt_started.unwrap_or(now), run.sheet_at, now);
    if fresh {
        run.sheet_at = now;
    }
    if !save(ctx, &run, &doc, &extra).await? {
        return Ok(Next::Again);
    }
    if fresh {
        write_sheet(ctx, &run).await?;
        if let Some(days) = days {
            rondine::warn!(ctx, "a job has been running for more than a day", job = run.job, run = run.id, days = days);
        }
    }
    Ok(Next::Done)
}

/// The days since `start`, if another one has passed since `before`. The links are renewed several times a day,
/// so somebody who forgot a job is told once a day.
fn days_passed(start: Timestamp, before: Timestamp, now: Timestamp) -> Option<i64> {
    let days = |t: Timestamp| t.millis_since(start) / 86_400_000;
    (days(now) > days(before)).then(|| days(now))
}

fn at(u: &UploadRef) -> UploadAt<'_> {
    UploadAt { bucket: &u.bucket, key: &u.key, id: &u.id }
}

/// Remembers the first key that comes from the container.
fn take_key(ctx: &Ctx, run: &mut Run, key: Option<&str>) {
    let Some(key) = key.filter(|_| !run.secrets.is_empty()) else { return };
    match &run.key {
        None if secrets::seal([1; 32], key, "", "", "").is_ok() => run.key = Some(key.to_owned()),
        Some(first) if first == key => {}
        _ => rondine::error!(ctx, "somebody else may have answered in the place of a job to get its secrets", job = run.job, run = run.id),
    }
}

/// Encrypts the secrets of the run for its container.
async fn seal(ctx: &Ctx, run: &Run) -> Result<Option<Sealed>> {
    let Some(container) = run.key.clone() else { return Ok(None) };
    let mut sealed = Sealed { key: container, values: Default::default(), errors: Default::default() };
    let mut plain = std::collections::BTreeMap::new();
    if let Some(part) = &run.secrets.part {
        let row = ctx.table::<Row>().get(&key(&run.job, &run.id, part)).await?;
        plain = row.and_then(|d| d.into_inner().secrets).map(rondine::Encrypted::into_inner).unwrap_or_default();
    }
    for name in &run.secrets.app {
        match ctx.secret(name).await {
            Ok(v) => drop(plain.insert(name.clone(), v)),
            // the store may answer the next time
            Err(e) if e.kind() == ErrorKind::Unavailable => return Err(e),
            Err(e) => drop(sealed.errors.insert(name.clone(), SavedError::from(&e))),
        }
    }
    for (name, value) in plain {
        let mut random = [0; 32];
        random.as_chunks_mut::<16>().0.iter_mut().for_each(|c| *c = ctx.platform().random_u128().to_le_bytes());
        sealed.values.insert(name.clone(), secrets::seal(random, &sealed.key, &run.name(), &name, &value)?);
    }
    Ok(Some(sealed))
}

/// Starts and finishes the files a container writes.
async fn take_over(ctx: &Ctx, run: &mut Run, report: &Report) -> Result<()> {
    let blobs = ctx.platform().blobs();
    for (name, p) in &report.files {
        if run.broken.contains_key(name) || run.done.get(name).is_some_and(|d| d.attempt == run.attempt) {
            continue;
        }
        // the container is ours, but its words become keys
        check_name("file name", name, 100)?;
        let place = run.place(name);
        if let Some(open) = run.open.get_mut(name) {
            open.sent = p.sent.min(MAX_PARTS);
        } else if p.size != Some(0) {
            let id = blobs.create_upload(&place.bucket, &place.key, None).await?;
            let upload = UploadRef { bucket: place.bucket.clone(), key: place.key.clone(), id, part_size: p.part_size, size: None };
            run.open.insert(name.clone(), Open { upload, sent: 0 });
        }
        let Some(size) = p.size else { continue };
        let finished = if size == 0 {
            blobs.put(&place.bucket, &place.key, Default::default(), None).await.map(drop)
        } else {
            complete(&*blobs, &run.open[name].upload, p.sent, size).await
        };
        match finished {
            Ok(()) => {
                run.done.insert(name.clone(), Done { file: place, size, attempt: run.attempt });
            }
            Err(e) if matches!(e.kind(), ErrorKind::Invalid | ErrorKind::NotFound) => {
                run.broken.insert(name.clone(), SavedError::from(&e));
            }
            Err(e) => return Err(e),
        }
        run.open.remove(name);
    }
    Ok(())
}

/// Two messages may bring the same report at the same time, and then both complete its uploads.
async fn complete(blobs: &dyn BlobStore, upload: &UploadRef, count: u32, size: u64) -> Result<()> {
    match complete_parts(blobs, upload, count, size).await {
        // completed before, by somebody else or by a program that ended before it saved that
        Err(e) if e.kind() == ErrorKind::NotFound => {
            let there = blobs.head(&upload.bucket, &upload.key).await?;
            if there.is_some_and(|f| f.size == size) { Ok(()) } else { Err(e) }
        }
        done => done,
    }
}

async fn complete_parts(blobs: &dyn BlobStore, upload: &UploadRef, count: u32, size: u64) -> Result<()> {
    let mut parts = blobs.parts(at(upload)).await?;
    parts.sort_by_key(|p| p.number);
    let whole = parts.iter().map(|p| p.number).eq(1..=count) && parts.iter().map(|p| p.size).sum::<u64>() == size;
    if !whole {
        return Err(Error::invalid(format!("{}: {} of {count} parts arrived, or they have the wrong size", upload.key, parts.len())));
    }
    blobs.complete_upload(at(upload), &parts).await
}

pub(crate) async fn put_json<T: Serialize>(ctx: &Ctx, key: &str, value: &T) -> Result<()> {
    ctx.bucket::<Files>().put(key, serde_json::to_vec(value)?).content_type("application/json").await.map(drop)
}
pub(crate) async fn get_json<T: serde::de::DeserializeOwned>(ctx: &Ctx, key: &str) -> Result<Option<T>> {
    Ok(ctx.bucket::<Files>().try_get(key).await?.map(|b| serde_json::from_slice(&b.bytes)).transpose()?)
}

/// Writes the links that the container needs next, and returns the one to them.
async fn write_sheet(ctx: &Ctx, run: &Run) -> Result<String> {
    let blobs = runner(ctx)?.blobs().unwrap_or_else(|| ctx.platform().blobs());
    let get = |file: BlobRef| {
        let blobs = blobs.clone();
        async move { Ok::<_, Error>(blobs.presign(&file.bucket, &file.key, PresignMethod::Get, LINKS).await?.url) }
    };
    let ours = |key: String| BlobRef { bucket: Files::NAME.into(), key };
    // what the run has written replaces input of the same name
    let mut names = run.inputs.clone();
    names.extend(run.done.iter().map(|(n, d)| (n.clone(), d.file.clone())));
    // some clouds need a request for every link
    let files = futures::stream::iter(names).map(|(n, f)| async { Ok::<_, Error>((n, get(f).await?)) }).buffer_unordered(16).try_collect().await?;
    let mut uploads = std::collections::BTreeMap::new();
    for (name, open) in &run.open {
        let from = open.sent + 1;
        let to = (open.sent + PARTS_AHEAD).min(MAX_PARTS);
        let parts = futures::stream::iter(from..=to).map(|n| blobs.presign_part(at(&open.upload), n, LINKS)).buffered(16).try_collect().await?;
        uploads.insert(name.clone(), Links { from, parts });
    }
    let sheet = Sheet {
        answered: run.answered,
        next: get(ours(sheet_key(run))).await?,
        start: get(ours(start_key(run))).await?,
        report: blobs.presign(Files::NAME, &report_key(run), PresignMethod::Put, LINKS).await?,
        inbox: Some(get(ours(inbox_key(run))).await?),
        outbox: Some(blobs.presign(Files::NAME, &outbox_key(run), PresignMethod::Put, LINKS).await?),
        files,
        uploads,
        done: run.done.iter().filter(|(_, d)| d.attempt == run.attempt).map(|(n, _)| n.clone()).collect(),
        broken: run.broken.clone(),
        secrets: run.secrets.given.iter().chain(&run.secrets.app).cloned().collect(),
        sealed: seal(ctx, run).await?,
    };
    put_json(ctx, &sheet_key(run), &sheet).await?;
    Ok(sheet.next)
}

/// Deletes what the container was told, which also tells it to stop.
async fn forget(ctx: &Ctx, run: &Run) -> Result<()> {
    if run.token.is_empty() {
        return Ok(());
    }
    let files = ctx.bucket::<Files>();
    for key in [sheet_key(run), start_key(run), report_key(run)] {
        files.delete(&key).await?;
    }
    if run.messages > 0 {
        files.delete(&inbox_key(run)).await?;
        files.delete(&outbox_key(run)).await?;
    }
    Ok(())
}

/// What follows from the end of a run. May happen more than once.
async fn close(defs: &[Def], ctx: &Ctx, mut run: Run, doc: Doc<Row>) -> Result<()> {
    let blobs = ctx.platform().blobs();
    if !run.waiting.is_empty() {
        // somebody may still ask for the last answers
        if let Some(out) = get_json::<Outbox>(ctx, &outbox_key(&run)).await? {
            take_answers(ctx, Some((run.clone(), doc.clone())), &run.token, &out).await?;
        }
    }
    forget(ctx, &run).await?;
    for open in run.open.values() {
        match blobs.abort_upload(at(&open.upload)).await {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    if run.goes_on() {
        if let Some(why) = run.cancel.clone() {
            // asked for between two attempts
            (run.state, run.error) = (State::Cancelled, Some(SavedError { kind: "Cancelled".into(), message: why }));
        } else {
            let why = run.error.as_ref().map(|e| e.message.clone()).unwrap_or_default();
            rondine::warn!(ctx, "a job starts again", job = run.job, run = run.id, attempt = run.attempt + 1, error = why);
            run.next_attempt(ctx.now());
            if !save(ctx, &run, &doc, &[]).await? {
                return Err(busy(&run.job, &run.id));
            }
            // if this fails the schedule does it
            return poll(ctx, &run, run.poll_at).await;
        }
    }
    if let Some(c) = &run.caller {
        let out = match run.state {
            State::Completed => serde_json::to_value(crate::client::info::<serde_json::Value>(ctx, run.clone()).await?).map_err(Error::from),
            _ => Err(run.failure()),
        };
        c.answer(ctx, out).await?;
    }
    let table = ctx.table::<Row>();
    if let Some(part) = &run.secrets.part {
        table.delete(&key(&run.job, &run.id, part)).await?;
    }
    let expires = run.finished.map(|t| t + crate::KEEP_ENDED);
    for part in ["input", "checkpoint", "result"] {
        if let Some(d) = table.get(&key(&run.job, &run.id, part)).await? {
            table.put(&Row { expires, ..d.into_inner() }).await?;
        }
    }
    let told = match defs.iter().find(|d| d.job.info.name == run.job).and_then(|d| d.on_end.clone()) {
        Some(f) => f(ctx.clone(), run.clone()).await,
        None => Ok(()),
    };
    run.close_tries += 1;
    if let Err(e) = &told {
        rondine::error!(ctx, "`on_end` of a job failed", job = run.job, run = run.id, attempt = run.close_tries, error = e.to_string());
    }
    if told.is_ok() || run.close_tries >= CLOSE_TRIES {
        run.closing = false;
        run.open.clear();
    }
    // if somebody else changed it, they have done the same
    save(ctx, &run, &doc, &[]).await?;
    if run.closing { told } else { Ok(()) }
}

/// Finds runs whose message was lost.
pub(crate) async fn sweep(defs: &[Def], ctx: &Ctx, deadline: Timestamp) -> Result<()> {
    let late = ctx.now() - GRACE;
    for def in defs {
        for shard in 0..SHARDS {
            let due = ctx.table::<Row>().query(index_partition(def.job.info.name, "open", shard)).sort_key(SortKey::le(&late)).limit(100).stream();
            due.try_for_each_concurrent(16, |doc| async move {
                let Some(mut run) = doc.run().cloned() else { return Ok(()) };
                if ctx.now() > deadline {
                    return Ok(());
                }
                run.poll_at = ctx.now();
                poll(ctx, &run, run.poll_at).await?;
                save(ctx, &run, &doc, &[]).await.map(drop)
            })
            .await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_warning_a_day() {
        let hour = |h: i64| Timestamp::from_millis(h * 3_600_000);
        assert_eq!(days_passed(hour(1), hour(20), hour(24)), None);
        assert_eq!(days_passed(hour(1), hour(24), hour(26)), Some(1));
        assert_eq!(days_passed(hour(1), hour(26), hour(30)), None);
        assert_eq!(days_passed(hour(1), hour(46), hour(98)), Some(4), "after a pause");
    }
}
