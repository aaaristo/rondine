//! The app's side of messages to a running job.
//!
//! The app writes the messages without an answer into one file, the inbox, and the container writes its answers into
//! another one, the outbox. Both have everything that matters, so a version of them can be lost. What counts is in the
//! table: a message has a key from whoever sends it, gets the next number of its run, and keeps its answer. Files are only
//! written for the container that counts, so no message reaches two of them.

use crate::follow::{get_json, missing, put_json, read, save};
use crate::model::*;
use futures::future::{try_join, try_join_all};
use rondine::limits::UPDATE_RETRIES;
use rondine::{BoxFuture, Ctx, Doc, Error, ErrorKind, Result, Timestamp};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::future::IntoFuture;
use std::marker::PhantomData;
use std::time::Duration;

/// A message that a job understands, and what it answers:
///
/// ```ignore
/// #[derive(Serialize, Deserialize)]
/// enum Command { Look, Click(u32) }
/// impl JobMessage for Command {
///     type Reply = View;
/// }
/// ```
pub trait JobMessage: Serialize + DeserializeOwned + Send + 'static {
    type Reply: Serialize + DeserializeOwned + Send + 'static;
}

/// How long [`Question`] waits unless told otherwise. Requests of browsers often may not take more than 30 seconds.
const WAIT: Duration = Duration::from_secs(20);
/// How often the app looks for an answer.
const LOOK: Duration = Duration::from_millis(250);
/// How often it looks after the run meanwhile, and whether its container is there.
const CHECK: Duration = Duration::from_secs(3);
const CHECK_START: Duration = Duration::from_secs(1);
/// So many messages of a run can wait for their answers.
const MAX_WAITING: usize = 16;

/// A question to a running job, see [`Client::ask`](crate::Client::ask). Nothing happens until it is awaited.
#[must_use = "a message is sent when this is awaited"]
pub struct Question<M> {
    pub(crate) ctx: Ctx,
    pub(crate) job: &'static str,
    pub(crate) id: String,
    pub(crate) key: String,
    pub(crate) message: Result<Value>,
    pub(crate) wait: Duration,
    pub(crate) _m: PhantomData<fn() -> M>,
}

impl<M: JobMessage> Question<M> {
    pub(crate) fn new(ctx: &Ctx, job: &'static str, id: &str, key: &str, message: &M) -> Self {
        let message = crate::inside::data("message", message);
        Question { ctx: ctx.clone(), job, id: id.into(), key: key.into(), message, wait: WAIT, _m: PhantomData }
    }
    /// How long to wait for the answer, 20 seconds by default. The function that asks runs all that time.
    pub fn wait(mut self, d: Duration) -> Self {
        self.wait = d;
        self
    }
}

impl<M: JobMessage> IntoFuture for Question<M> {
    type Output = Result<M::Reply>;
    type IntoFuture = BoxFuture<'static, Result<M::Reply>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let answer = ask(&self.ctx, self.job, &self.id, &self.key, self.message?, self.wait).await?;
            serde_json::from_value(answer).map_err(|e| Error::internal(format!("the answer of the job does not fit its type: {e}")))
        })
    }
}

fn part(key: &str) -> String {
    format!("message-{key}")
}

async fn letter(ctx: &Ctx, job: &str, id: &str, name: &str) -> Result<Option<Letter>> {
    let row = ctx.table::<Row>().get(&key(job, id, &part(name))).await?;
    Ok(row.and_then(|d| d.into_inner().into_data()).map(serde_json::from_value).transpose()?)
}

fn row(run: &Run, name: &str, letter: &Letter, now: Timestamp) -> Result<Row> {
    Ok(Row { expires: Some(now + crate::KEEP_ENDED), ..Row::data(run, &part(name), serde_json::to_value(letter)?) })
}

fn over(run: &Run) -> Error {
    Error::conflict(format!("{} has ended", run.name()))
}

/// Gives the message its number, unless it has one. Also returns the run as it was saved with a new message.
async fn register(ctx: &Ctx, job: &str, id: &str, name: &str, message: Value) -> Result<(Letter, Option<Run>)> {
    let hash = Sha256::digest(serde_json::to_vec(&message)?).iter().map(|b| format!("{b:02x}")).collect::<String>();
    for _ in 0..UPDATE_RETRIES {
        // somebody else may send the same message in between; then it can't be inserted below
        let (run, there) = try_join(read(ctx, job, id), letter(ctx, job, id, name)).await?;
        if let Some(l) = there {
            if l.hash != hash {
                return Err(Error::conflict(format!("{job}/{id} already got another message with the key `{name}`")));
            }
            return Ok((l, None));
        }
        let Some((mut run, doc)) = run else { return Err(missing(job, id)) };
        if run.is_over() {
            return Err(over(&run));
        }
        if run.cancel.is_some() || run.stopping.is_some() {
            return Err(Error::conflict(format!("{} is asked to stop", run.name())));
        }
        if run.state.is_ended() {
            return Err(Error::unavailable(format!("{} is about to start again", run.name())));
        }
        if run.waiting.len() >= MAX_WAITING {
            return Err(Error::unavailable(format!("{MAX_WAITING} messages to {} already wait for an answer", run.name())));
        }
        run.messages += 1;
        run.waiting.insert(run.messages, name.to_owned());
        let l = Letter { no: run.messages, attempt: run.attempt, hash: hash.clone(), message: Some(message.clone()), answer: None };
        let replaced = Doc::new(run.row(), doc.meta().clone());
        let batch = ctx.table::<Row>().batch(partition(job, id)).replace(&replaced).insert(&row(&run, name, &l, ctx.now())?);
        match batch.commit().await {
            Ok(_) => return Ok((l, Some(run))),
            Err(e) if matches!(e.kind(), ErrorKind::PreconditionFailed | ErrorKind::Conflict) => {}
            Err(e) => return Err(e),
        }
    }
    Err(Error::unavailable(format!("{job}/{id}: too many changes at the same time")))
}

/// Writes the inbox. `mine`: a message that doesn't have to be read again.
async fn publish(ctx: &Ctx, run: &Run, mine: &Letter) -> Result<()> {
    let mut inbox = Inbox { saved: run.waiting.keys().next().map_or(run.messages, |first| first - 1), messages: Default::default() };
    let messages = try_join_all(run.waiting.iter().map(|(no, name)| async move {
        let message = if *no == mine.no { mine.message.clone() } else { letter(ctx, &run.job, &run.id, name).await?.and_then(|l| l.message) };
        Ok::<_, Error>(message.map(|m| (*no, m)))
    }));
    inbox.messages.extend(messages.await?.into_iter().flatten());
    put_json(ctx, &inbox_key(run), &inbox).await
}

/// Saves the answers in the outbox of this container. When a run has ended, only the answers are saved and not the run,
/// which somebody else is working on.
pub(crate) async fn take_answers(ctx: &Ctx, mut current: Option<(Run, Doc<Row>)>, token: &str, outbox: &Outbox) -> Result<()> {
    for _ in 0..UPDATE_RETRIES {
        let Some((mut run, doc)) = current.take() else { return Ok(()) };
        if run.token != token {
            return Ok(());
        }
        let new: Vec<_> = outbox.answers.iter().filter_map(|(no, answer)| Some((run.waiting.remove(no)?, answer))).collect();
        let letters = try_join_all(new.iter().map(|(name, _)| letter(ctx, &run.job, &run.id, name))).await?;
        let mut rows = Vec::new();
        for ((name, answer), l) in new.iter().zip(letters) {
            if let Some(l) = l.filter(|l| l.answer.is_none()) {
                rows.push(row(&run, name, &Letter { message: None, answer: Some((*answer).clone()), ..l }, ctx.now())?);
            }
        }
        if run.state.is_ended() {
            for r in &rows {
                ctx.table::<Row>().put(r).await?;
            }
            return Ok(());
        }
        if rows.is_empty() || save(ctx, &run, &doc, &rows).await? {
            return Ok(());
        }
        current = read(ctx, &run.job, &run.id).await?;
    }
    Err(Error::unavailable("too many changes of a job at the same time"))
}

fn open(answer: End) -> Result<Value> {
    match answer {
        End::Ok(v) => Ok(v),
        End::Err(e) => Err((&e).into()),
    }
}

async fn ask(ctx: &Ctx, job: &str, id: &str, name: &str, message: Value, wait: Duration) -> Result<Value> {
    check_name("run ID", id, 200)?;
    check_name("key of a message", name, 100)?;
    let begun = ctx.now();
    let (letter, mut fresh) = register(ctx, job, id, name, message).await?;
    if let Some(a) = letter.answer {
        return open(a);
    }
    let (mut slept, mut checked, mut pause) = (Duration::ZERO, None::<Duration>, Duration::from_millis(100));
    // the container's run, once it is there
    let mut place: Option<Run> = None;
    loop {
        if checked.is_none_or(|t| slept - t >= if place.is_some() { CHECK } else { CHECK_START }) {
            checked = Some(slept);
            let known = fresh.take();
            let new = known.is_some();
            let run = match known {
                Some(r) => r,
                None => read(ctx, job, id).await?.ok_or_else(|| missing(job, id))?.0,
            };
            if run.attempt != letter.attempt || run.state.is_ended() {
                return last_look(ctx, &run, name, &letter).await;
            }
            if run.handle.is_some() {
                // somebody else may have written an older inbox at the same time
                let there = !new && get_json::<Inbox>(ctx, &inbox_key(&run)).await?.is_some_and(|i| i.messages.contains_key(&letter.no));
                if !there {
                    publish(ctx, &run, &letter).await?;
                }
                place = Some(run);
            }
        }
        if let Some(run) = &place {
            if let Some(out) = get_json::<Outbox>(ctx, &outbox_key(run)).await? {
                if let Some(a) = out.answers.get(&letter.no) {
                    // before anybody hears it, so that the same key gets the same answer again
                    take_answers(ctx, read(ctx, job, id).await?, &run.token, &out).await?;
                    return open(a.clone());
                }
            }
        }
        // the clock of a test may stand still
        let passed = slept.max(Duration::from_millis(ctx.now().millis_since(begun).max(0) as u64));
        if passed >= wait {
            // somebody else may have saved it and the container forgotten it
            if let Some(a) = self::letter(ctx, job, id, name).await?.and_then(|l| l.answer) {
                return open(a);
            }
            let why = if place.is_some() { "has not answered yet" } else { "is still starting" };
            return Err(Error::unavailable(format!("{job}/{id} {why}; ask again with the key `{name}` to go on waiting")));
        }
        ctx.sleep(pause).await;
        slept += pause;
        pause = (pause * 2).min(LOOK);
    }
}

/// The container is gone. Did it answer?
async fn last_look(ctx: &Ctx, run: &Run, name: &str, letter: &Letter) -> Result<Value> {
    if run.attempt == letter.attempt && !run.token.is_empty() {
        // whoever ends the run saves the answers before the file is deleted, so the table comes second
        if let Some(a) = get_json::<Outbox>(ctx, &outbox_key(run)).await?.and_then(|mut o| o.answers.remove(&letter.no)) {
            let row = row(run, name, &Letter { message: None, answer: Some(a.clone()), ..letter.clone() }, ctx.now())?;
            ctx.table::<Row>().put(&row).await?;
            return open(a);
        }
        // in case it was written after the end
        ctx.bucket::<Files>().delete(&inbox_key(run)).await?;
    }
    match self::letter(ctx, &run.job, &run.id, name).await?.and_then(|l| l.answer) {
        Some(a) => open(a),
        None => Err(Error::new(ErrorKind::Conflict, format!("{} ended without answering the message `{name}`, which may have had an effect", run.name()))),
    }
}
