//! `rondine workflows`: what the commands ask the app, and how its answers are shown.

use clap::{Args, Subcommand};
use rondine::operate::Operation;
use rondine::Timestamp;
use crate::cloud::Asks;
use rondine_workflows::{Ask, Details, State, Summary};
use serde_json::Value;

#[derive(Args)]
pub struct Which {
    env: String,
    /// The workflow's name, which `rondine workflows list` shows.
    workflow: String,
    /// The run's id.
    id: String,
    #[arg(long)]
    target: Option<String>,
}

#[derive(Subcommand)]
pub enum Cmd {
    /// Show the runs of an environment, the latest first.
    List {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
        /// Only this workflow.
        #[arg(long)]
        workflow: Option<String>,
        /// Only runs in this state: running, paused, completed, failed or cancelled.
        #[arg(long, value_parser = state)]
        state: Option<State>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Show one run: its state, what it waits for, and what it has done.
    Show {
        #[command(flatten)]
        which: Which,
        /// Also show inputs and results. They can hold personal data.
        #[arg(long)]
        contents: bool,
    },
    /// Pause a run. Steps that have started finish first.
    Pause {
        #[command(flatten)]
        which: Which,
        #[arg(long, default_value = "paused with `rondine workflows pause`")]
        reason: String,
    },
    /// Let a paused run go on.
    Resume {
        #[command(flatten)]
        which: Which,
    },
    /// Let a failed run go on from the step that failed. What it did before is kept.
    Retry {
        #[command(flatten)]
        which: Which,
        /// Go back to this earlier step instead.
        #[arg(long)]
        from: Option<String>,
    },
    /// Cancel a run for good.
    Cancel {
        #[command(flatten)]
        which: Which,
        #[arg(long, default_value = "cancelled with `rondine workflows cancel`")]
        reason: String,
        #[arg(long)]
        yes: bool,
    },
}

fn state(s: &str) -> Result<State, String> {
    serde_json::from_value(Value::String(s.to_owned())).map_err(|_| "use running, paused, completed, failed or cancelled".to_owned())
}

pub struct Asked {
    ask: Ask,
    question: Option<String>,
}

impl Cmd {
    /// The environment, the target and the question.
    pub fn split(self) -> (Option<String>, Option<String>, Asked) {
        let mut question = None;
        let (which, ask): (Which, fn(String, String, Extra) -> Ask);
        let mut extra = Extra::default();
        match self {
            Cmd::List { env, target, workflow, state, limit } => {
                return (env, target, Asked { ask: Ask::List { workflow, state, limit }, question });
            }
            Cmd::Show { which: w, contents } => {
                extra.contents = contents;
                (which, ask) = (w, |workflow, id, x: Extra| Ask::Show { workflow, id, contents: x.contents });
            }
            Cmd::Pause { which: w, reason } => {
                extra.reason = reason;
                (which, ask) = (w, |workflow, id, x: Extra| Ask::Pause { workflow, id, reason: x.reason });
            }
            Cmd::Resume { which: w } => (which, ask) = (w, |workflow, id, _: Extra| Ask::Resume { workflow, id }),
            Cmd::Retry { which: w, from } => {
                extra.from = from;
                (which, ask) = (w, |workflow, id, x: Extra| Ask::Retry { workflow, id, from: x.from });
            }
            Cmd::Cancel { which: w, reason, yes } => {
                if !yes {
                    question = Some(format!("Cancel {}/{} in `{}`? It can't go on afterwards. [y/N]", w.workflow, w.id, w.env));
                }
                extra.reason = reason;
                (which, ask) = (w, |workflow, id, x: Extra| Ask::Cancel { workflow, id, reason: x.reason });
            }
        }
        (Some(which.env), which.target, Asked { ask: ask(which.workflow, which.id, extra), question })
    }
}

#[derive(Default)]
struct Extra {
    contents: bool,
    reason: String,
    from: Option<String>,
}

impl Asks for Asked {
    fn schedule(&self) -> &'static str {
        rondine_workflows::SCHEDULE
    }
    fn is_list(&self) -> bool {
        matches!(self.ask, Ask::List { .. })
    }
    fn question(&self) -> Option<String> {
        self.question.clone()
    }
    fn operation(&self) -> Result<Operation, String> {
        Ok(Operation { name: "workflows".into(), input: serde_json::to_value(&self.ask).map_err(|e| e.to_string())? })
    }
    fn print(&self, answer: Value, now: Timestamp) -> Result<Vec<String>, String> {
        print(self, answer, now)
    }
}

/// App data can hold anything; it must not control the terminal.
pub(crate) fn clean(s: &str) -> String {
    s.chars().map(|c| if c.is_control() { ' ' } else { c }).collect()
}

fn name(s: State) -> &'static str {
    match s {
        State::Running => "running",
        State::Paused => "paused",
        State::Completed => "completed",
        State::Failed => "failed",
        State::Cancelled => "cancelled",
    }
}

fn state_of(r: &Summary) -> &'static str {
    if r.pausing { "pausing" } else { name(r.state) }
}

pub(crate) fn ago(t: Timestamp, now: Timestamp) -> String {
    let s = (now.as_millis() - t.as_millis()).max(0) / 1000;
    match s {
        0..60 => format!("{s}s ago"),
        60..3600 => format!("{}m ago", s / 60),
        3600..86_400 => format!("{}h ago", s / 3600),
        _ => format!("{}d ago", s / 86_400),
    }
}

/// The reason, the app's own status, or what the run waits for: whatever says most.
fn note(r: &Summary) -> String {
    if let Some(e) = &r.error {
        return clean(&e.message);
    }
    if r.state.is_finished() {
        return String::new();
    }
    if let Some(s) = &r.status {
        return clean(&s.as_str().map_or_else(|| s.to_string(), str::to_owned));
    }
    r.open.iter().map(|(k, _)| clean(k)).collect::<Vec<_>>().join(", ")
}

pub(crate) fn short(s: String, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s,
    }
}

pub(crate) fn read<T: serde::de::DeserializeOwned>(v: Value) -> Result<T, String> {
    serde_json::from_value(v).map_err(|e| format!("the app answered something this version of `rondine` does not know: {e}"))
}

fn print(asked: &Asked, answer: Value, now: Timestamp) -> Result<Vec<String>, String> {
    Ok(match &asked.ask {
        Ask::List { .. } => list(&read::<Vec<Summary>>(answer)?, now),
        Ask::Show { .. } => show(&read::<Details>(answer)?, now),
        Ask::Pause { workflow, id, .. } => vec![format!("{workflow}/{id} pauses as soon as no step is under way")],
        Ask::Resume { workflow, id } => vec![format!("{workflow}/{id} goes on")],
        Ask::Cancel { workflow, id, .. } => vec![format!("{workflow}/{id} is cancelled")],
        Ask::Retry { workflow, id, .. } => vec![format!("{workflow}/{id} goes on from the failed step")],
    })
}

fn list(runs: &[Summary], now: Timestamp) -> Vec<String> {
    if runs.is_empty() {
        return vec!["  no runs".to_owned()];
    }
    let wide = |f: fn(&Summary) -> &str| runs.iter().map(|r| f(r).chars().count()).max().unwrap_or(0).max(8);
    let (w, i) = (wide(|r| &r.workflow), wide(|r| &r.id));
    let mut out = vec![format!("  {:<w$}  {:<i$}  {:<9}  {:<8}  {:<8}  note", "workflow", "id", "state", "started", "finished")];
    out.extend(runs.iter().map(|r| {
        let finished = r.finished.map(|t| ago(t, now)).unwrap_or_default();
        let line = format!("  {:<w$}  {:<i$}  {:<9}  {:<8}  {finished:<8}  {}", clean(&r.workflow), clean(&r.id), state_of(r), ago(r.started, now), short(note(r), 80));
        line.trim_end().to_owned()
    }));
    out
}

fn show(d: &Details, now: Timestamp) -> Vec<String> {
    let r = &d.run;
    let mut out = vec![format!("{}/{}", clean(&r.workflow), clean(&r.id))];
    let mut field = |k: &str, v: String| out.push(format!("  {k:<10} {v}"));
    field("state", state_of(r).to_owned());
    field("started", format!("{} ({})", r.started, ago(r.started, now)));
    if let Some(t) = r.finished {
        field("finished", format!("{t} ({})", ago(t, now)));
    }
    if let Some(e) = &r.error {
        field("reason", clean(&e.message));
    }
    if let Some(s) = &r.status {
        field("status", clean(&s.to_string()));
    }
    if let Some(p) = &d.parent {
        field("started by", clean(p));
    }
    if d.round > 0 {
        field("round", d.round.to_string());
    }
    if d.events > 0 {
        field("events", format!("{} not handled yet", d.events));
    }
    for (k, due) in &r.open {
        field("waits for", format!("{}{}", clean(k), due.map(|t| format!(" (until {t} at most)")).unwrap_or_default()));
    }
    if let Some(v) = &d.input {
        field("input", clean(&v.to_string()));
    }
    if let Some(v) = &d.output {
        field("output", clean(&v.to_string()));
    }
    if d.done.is_empty() {
        return out;
    }
    out.push("\n  done:".to_owned());
    if d.earlier > 0 {
        out.push(format!("    … {} earlier", d.earlier));
    }
    let w = d.done.iter().map(|s| s.name.chars().count()).max().unwrap_or(0);
    for s in &d.done {
        let end = match (&s.error, &s.result) {
            (Some(e), _) => format!("failed: {}", clean(&e.message)),
            (None, Some(v)) => clean(&v.to_string()),
            (None, None) => String::new(),
        };
        out.push(format!("    {}  {:<5}  {:<w$}  {end}", s.at, s.kind, clean(&s.name)).trim_end().to_owned());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(state: &str) -> Value {
        json!({ "workflow": "order", "id": "o-1", "state": state, "pausing": false, "started": 1_798_538_400_000i64, "finished": null,
                "error": null, "status": "packing", "open": [["ship", null]] })
    }

    #[test]
    fn lists_and_details() {
        let now = Timestamp::parse_rfc3339("2026-12-29T12:00:00Z").unwrap();
        let mut failed = run("failed");
        failed["error"] = json!({ "kind": "Internal", "message": "no\u{1b}[2J stock" });
        failed["finished"] = json!(1_798_545_570_000i64);
        let lines = list(&read::<Vec<Summary>>(json!([run("running"), failed.clone()])).unwrap(), now);
        assert!(lines[1].contains("running") && lines[1].contains("2h ago") && lines[1].ends_with("packing"), "{lines:?}");
        assert!(lines[2].contains("30s ago") && lines[2].ends_with("no [2J stock"), "no control characters: {lines:?}");
        assert_eq!(list(&[], now), ["  no runs"]);

        let d = json!({ "run": failed, "round": 0, "parent": null, "events": 0, "input": null, "output": null, "earlier": 3,
                        "done": [{ "name": "charge", "kind": "step", "at": 1_798_538_401_000i64, "error": null, "result": null }] });
        let text = show(&read(d).unwrap(), now).join("\n");
        assert!(text.contains("3 earlier") && text.contains("step   charge"), "{text}");
    }

    #[test]
    fn states() {
        assert_eq!(state("failed"), Ok(State::Failed));
        assert!(state("broken").is_err());
    }
}
