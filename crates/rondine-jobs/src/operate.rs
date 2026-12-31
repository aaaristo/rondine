//! What `rondine jobs` can ask a deployed app.

use crate::client;
use crate::follow::{missing, read};
use crate::model::*;
use crate::Def;
use futures::{StreamExt, TryStreamExt};
use rondine::{Ctx, Error, Result, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

/// Answers must stay below 6 MB, so long contents are cut.
const MAX_CONTENT: usize = 4096;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Ask {
    /// All jobs if none is given. Answers a list of [`Summary`].
    List { job: Option<String>, running: bool, limit: usize },
    /// Answers [`Details`]; with input, checkpoint and result only if `contents` is set.
    Show { job: String, id: String, contents: bool },
    Again { job: String, id: String },
    Cancel { job: String, id: String, reason: String },
    CleanUp { job: String, id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Summary {
    pub job: String,
    pub id: String,
    pub state: State,
    pub attempt: u32,
    /// It is asked to stop.
    pub stopping: bool,
    pub started: Timestamp,
    pub finished: Option<Timestamp>,
    pub error: Option<SavedError>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Details {
    pub run: Summary,
    /// When the container of this attempt was started, and the cloud's name for it.
    pub attempt_started: Option<Timestamp>,
    pub container: Option<String>,
    pub limit: Option<Timestamp>,
    /// `<workflow>/<id>` of the run that waits for it.
    pub workflow: Option<String>,
    pub files: Vec<File>,
    pub input: Option<Value>,
    pub checkpoint: Option<Value>,
    pub output: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct File {
    pub name: String,
    /// `<bucket>/<key>`.
    pub place: String,
    pub size: u64,
    pub attempt: u32,
}

fn summary(r: &Run) -> Summary {
    let goes_on = r.goes_on();
    Summary {
        job: r.job.clone(),
        id: r.id.clone(),
        state: if goes_on { State::Starting } else { r.state },
        attempt: r.attempt,
        stopping: r.stopping.is_some() || (r.cancel.is_some() && !r.is_over()),
        started: r.started,
        finished: r.finished.filter(|_| !goes_on),
        // before the end it is why the last start didn't work, which helps here
        error: r.error.clone(),
    }
}

fn content(v: &Value) -> Value {
    let text = v.to_string();
    match text.char_indices().nth(MAX_CONTENT) {
        Some((i, _)) => Value::String(format!("{}… ({} bytes)", &text[..i], text.len())),
        None => v.clone(),
    }
}

async fn list(ctx: &Ctx, job: &str, group: &str, limit: usize) -> Result<Vec<Run>> {
    let shards = (0..SHARDS).map(|shard| {
        let mut q = ctx.table::<Row>().query(index_partition(job, group, shard));
        if group == "closed" {
            q = q.desc();
        }
        q.stream().try_filter_map(|d| async move { Ok(d.run().cloned()) }).take(limit).try_collect::<Vec<Run>>()
    });
    Ok(futures::future::try_join_all(shards).await?.into_iter().flatten().collect())
}

async fn show(ctx: &Ctx, job: &str, id: &str, contents: bool) -> Result<Details> {
    let (run, _) = read(ctx, job, id).await?.ok_or_else(|| missing(job, id))?;
    let part = |name: &'static str| async move {
        if !contents {
            return Ok::<_, Error>(None);
        }
        Ok(ctx.table::<Row>().get(&key(job, id, name)).await?.and_then(|d| d.into_inner().into_data()).map(|v| content(&v)))
    };
    let files = run.done.iter().map(|(name, d)| File { name: name.clone(), place: format!("{}/{}", d.file.bucket, d.file.key), size: d.size, attempt: d.attempt });
    Ok(Details {
        run: summary(&run),
        attempt_started: run.attempt_started,
        container: run.handle.clone(),
        limit: run.limit().filter(|_| !run.state.is_ended()),
        workflow: run.caller.as_ref().map(|c| format!("{}/{}", c.workflow(), c.run())),
        files: files.collect(),
        input: part("input").await?,
        checkpoint: part("checkpoint").await?,
        output: if run.state == State::Completed { part("result").await? } else { None },
    })
}

pub(crate) async fn run(defs: Arc<Vec<Def>>, ctx: Ctx, input: Value) -> Result<Value> {
    let ask: Ask = serde_json::from_value(input).map_err(|e| Error::invalid(format!("the app does not know this command; use the version of `rondine` it was deployed with ({e})")))?;
    let known = |name: &str| {
        defs.iter().find(|d| d.job.info.name == name).map(|d| d.job.info.size).ok_or_else(|| {
            let names: Vec<&str> = defs.iter().map(|d| d.job.info.name).collect();
            Error::not_found(format!("this app has no job `{name}`; it has {}", names.join(", ")))
        })
    };
    let changed = |what: &str, job: &str, id: &str| {
        rondine::info!(ctx, format!("job {job} was {what} with `rondine jobs`"), run = id);
        Ok(Value::Null)
    };
    match ask {
        Ask::List { job, running, limit } => {
            if let Some(j) = &job {
                known(j)?;
            }
            let limit = limit.clamp(1, 500);
            let groups: &[&str] = if running { &["open"] } else { &["open", "closed"] };
            let ctx = &ctx;
            let wanted = defs.iter().map(|d| d.job.info.name).filter(|n| job.as_deref().is_none_or(|j| j == *n));
            let found = wanted.flat_map(|j| groups.iter().map(move |g| list(ctx, j, g, limit)));
            let mut all: Vec<Summary> = futures::future::try_join_all(found).await?.iter().flatten().map(summary).collect();
            // what runs comes first, because it costs money
            all.sort_by_key(|r| (r.finished.is_some(), std::cmp::Reverse(r.finished.unwrap_or(r.started))));
            all.truncate(limit);
            Ok(serde_json::to_value(all)?)
        }
        Ask::Show { job, id, contents } => {
            known(&job)?;
            Ok(serde_json::to_value(show(&ctx, &job, &id, contents).await?)?)
        }
        Ask::Again { job, id } => {
            client::again(&ctx, &job, &id, known(&job)?, None).await?;
            changed("started again", &job, &id)
        }
        Ask::Cancel { job, id, reason } => {
            known(&job)?;
            client::cancel(&ctx, &job, &id, &reason).await?;
            changed("cancelled", &job, &id)
        }
        Ask::CleanUp { job, id } => {
            known(&job)?;
            client::clean_up(&ctx, &job, &id).await?;
            changed("cleaned up", &job, &id)
        }
    }
}
