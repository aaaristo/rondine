//! What `rondine workflows` can ask a deployed app.

use crate::client;
use crate::engine::history;
use crate::model::{Kind, Outcome, Run, SavedError, State};
use crate::Def;
use rondine::{Ctx, Error, Result, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

/// Steps in one answer; the latest ones.
const MAX_DONE: usize = 200;
/// Answers must stay below 6 MB, so long contents are cut.
const MAX_CONTENT: usize = 4096;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Ask {
    /// All workflows or states where they aren't given. Answers a list of [`Summary`].
    List { workflow: Option<String>, state: Option<State>, limit: usize },
    /// Answers [`Details`]; with inputs and results only if `contents` is set.
    Show { workflow: String, id: String, contents: bool },
    Pause { workflow: String, id: String, reason: String },
    Resume { workflow: String, id: String },
    Cancel { workflow: String, id: String, reason: String },
    Retry { workflow: String, id: String, from: Option<String> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Summary {
    pub workflow: String,
    pub id: String,
    pub state: State,
    /// It is asked to pause, but a step is still under way.
    pub pausing: bool,
    pub started: Timestamp,
    pub finished: Option<Timestamp>,
    pub error: Option<SavedError>,
    pub status: Option<Value>,
    /// What it works on or waits for, and until when at most.
    pub open: Vec<(String, Option<Timestamp>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Details {
    pub run: Summary,
    pub round: u64,
    /// `<workflow>/<id>` of the run that started it.
    pub parent: Option<String>,
    /// Events it hasn't handled.
    pub events: u32,
    pub input: Option<Value>,
    pub output: Option<Value>,
    pub done: Vec<Done>,
    /// Older ones that are not in `done`.
    pub earlier: usize,
}

/// A step, sleep, event or child that is done.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Done {
    pub name: String,
    pub kind: String,
    pub at: Timestamp,
    pub error: Option<SavedError>,
    pub result: Option<Value>,
}

fn summary(r: &Run) -> Summary {
    Summary {
        workflow: r.workflow.clone(),
        id: r.id.clone(),
        state: r.state,
        pausing: r.pause.is_some() && r.state == State::Running,
        started: r.created,
        finished: r.finished,
        error: r.error.clone(),
        status: r.status.clone(),
        open: r.open.iter().map(|(k, o)| (k.clone(), o.due)).collect(),
    }
}

fn content(v: &Value) -> Value {
    let text = v.to_string();
    match text.char_indices().nth(MAX_CONTENT) {
        Some((i, _)) => Value::String(format!("{}… ({} bytes)", &text[..i], text.len())),
        None => v.clone(),
    }
}

async fn show(ctx: &Ctx, workflow: &str, id: &str, contents: bool) -> Result<Details> {
    let (run, _) = client::read(ctx, workflow, id).await?;
    let all = history(ctx, &run).await?;
    let earlier = all.len().saturating_sub(MAX_DONE);
    let done = all[earlier..].iter().map(|r| Done {
        name: r.key.clone(),
        kind: match r.kind {
            Kind::Step => "step",
            Kind::Sleep => "sleep",
            Kind::Event => "event",
            Kind::Child => "child",
        }
        .to_owned(),
        at: r.at,
        error: match &r.out {
            Outcome::Err(e) => Some(e.clone()),
            Outcome::TimedOut => Some(SavedError { kind: "TimedOut".into(), message: "nothing arrived in time".into() }),
            Outcome::Ok(_) => None,
        },
        result: match &r.out {
            Outcome::Ok(v) if contents && r.kind != Kind::Sleep => Some(content(v)),
            _ => None,
        },
    });
    Ok(Details {
        run: summary(&run),
        round: run.round,
        parent: run.parent.as_ref().map(|p| format!("{}/{}", p.workflow, p.id)),
        events: run.inbox,
        input: contents.then(|| content(&run.input)),
        output: run.output.as_ref().filter(|_| contents).map(content),
        done: done.collect(),
        earlier,
    })
}

pub(crate) async fn run(defs: Arc<Vec<Def>>, ctx: Ctx, input: Value) -> Result<Value> {
    let ask: Ask = serde_json::from_value(input).map_err(|e| Error::invalid(format!("the app does not know this command; use the version of `rondine` it was deployed with ({e})")))?;
    let known = |name: &str| {
        let names: Vec<&str> = defs.iter().map(|d| d.name).collect();
        if names.contains(&name) { Ok(()) } else { Err(Error::not_found(format!("this app has no workflow `{name}`; it has {}", names.join(", ")))) }
    };
    let changed = |what: &str, workflow: &str, id: &str| {
        rondine::info!(ctx, format!("workflow {workflow} was {what} with `rondine workflows`"), run = id);
        Ok(Value::Null)
    };
    match ask {
        Ask::List { workflow, state, limit } => {
            if let Some(w) = &workflow {
                known(w)?;
            }
            let limit = limit.clamp(1, 500);
            let states = match state {
                Some(s) => vec![s],
                None => vec![State::Running, State::Paused, State::Failed, State::Cancelled, State::Completed],
            };
            let ctx = &ctx;
            let wanted = defs.iter().map(|d| d.name).filter(|n| workflow.as_deref().is_none_or(|w| w == *n));
            let found = wanted.flat_map(|w| states.iter().map(move |s| client::list(ctx, w, *s, limit)));
            let mut all: Vec<Summary> = futures::future::try_join_all(found).await?.iter().flatten().map(summary).collect();
            all.sort_by_key(|r| std::cmp::Reverse(r.finished.unwrap_or(r.started)));
            all.truncate(limit);
            Ok(serde_json::to_value(all)?)
        }
        Ask::Show { workflow, id, contents } => {
            known(&workflow)?;
            Ok(serde_json::to_value(show(&ctx, &workflow, &id, contents).await?)?)
        }
        Ask::Pause { workflow, id, reason } => {
            known(&workflow)?;
            client::pause(&ctx, &workflow, &id, &reason).await?;
            changed("paused", &workflow, &id)
        }
        Ask::Resume { workflow, id } => {
            known(&workflow)?;
            client::resume(&ctx, &workflow, &id).await?;
            changed("resumed", &workflow, &id)
        }
        Ask::Cancel { workflow, id, reason } => {
            known(&workflow)?;
            client::cancel(&ctx, &workflow, &id, &reason).await?;
            changed("cancelled", &workflow, &id)
        }
        Ask::Retry { workflow, id, from } => {
            known(&workflow)?;
            client::retry(&ctx, &workflow, &id, from.as_deref()).await?;
            changed("retried", &workflow, &id)
        }
    }
}
