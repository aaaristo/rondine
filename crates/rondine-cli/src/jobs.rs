//! `rondine jobs`: what the commands ask the app, and how its answers are shown.

use crate::cloud::Asks;
use crate::workflows::{ago, clean, read, short};
use clap::{Args, Subcommand};
use rondine::operate::Operation;
use rondine::Timestamp;
use rondine_jobs::{Ask, Details, State, Summary};
use serde_json::Value;

#[derive(Args)]
pub struct Which {
    env: String,
    /// The job's name, which `rondine jobs list` shows.
    job: String,
    /// The run's id.
    id: String,
    #[arg(long)]
    target: Option<String>,
}

#[derive(Subcommand)]
pub enum Cmd {
    /// Show the runs of an environment: first what is running, then the latest.
    List {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
        /// Only this job.
        #[arg(long)]
        job: Option<String>,
        /// Only what is running.
        #[arg(long)]
        running: bool,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Show one run: its state, its container and its files.
    Show {
        #[command(flatten)]
        which: Which,
        /// Also show the input, the last checkpoint and the result. They can hold personal data.
        #[arg(long)]
        contents: bool,
    },
    /// Start a run again that did not complete. It goes on from its last checkpoint.
    Again {
        #[command(flatten)]
        which: Which,
    },
    /// Stop a run.
    Cancel {
        #[command(flatten)]
        which: Which,
        #[arg(long, default_value = "cancelled with `rondine jobs cancel`")]
        reason: String,
        #[arg(long)]
        yes: bool,
    },
    /// Delete the files that an ended run has left in the bucket `jobs`.
    Clean {
        #[command(flatten)]
        which: Which,
        #[arg(long)]
        yes: bool,
    },
    /// Show the digest of a public container image, for `#[job(base = "...")]`.
    Image {
        /// Such as `docker.io/library/debian:stable-slim`.
        image: String,
    },
}

pub struct Asked {
    ask: Ask,
    question: Option<String>,
}

impl Cmd {
    /// The environment, the target and the question.
    pub fn split(self) -> (Option<String>, Option<String>, Asked) {
        let (which, question, ask) = match self {
            Cmd::Image { .. } => unreachable!("answered without an app"),
            Cmd::List { env, target, job, running, limit } => return (env, target, Asked { ask: Ask::List { job, running, limit }, question: None }),
            Cmd::Show { which: w, contents } => {
                let ask = Ask::Show { job: w.job.clone(), id: w.id.clone(), contents };
                (w, None, ask)
            }
            Cmd::Again { which: w } => {
                let ask = Ask::Again { job: w.job.clone(), id: w.id.clone() };
                (w, None, ask)
            }
            Cmd::Cancel { which: w, reason, yes } => {
                let question = format!("Stop {}/{} in `{}`? What it did after its last checkpoint is lost. [y/N]", w.job, w.id, w.env);
                let ask = Ask::Cancel { job: w.job.clone(), id: w.id.clone(), reason };
                (w, (!yes).then_some(question), ask)
            }
            Cmd::Clean { which: w, yes } => {
                let question = format!("Delete the files of {}/{} in `{}`? Files with a place of their own stay. [y/N]", w.job, w.id, w.env);
                let ask = Ask::CleanUp { job: w.job.clone(), id: w.id.clone() };
                (w, (!yes).then_some(question), ask)
            }
        };
        (Some(which.env), which.target, Asked { ask, question })
    }
}

impl Asks for Asked {
    fn schedule(&self) -> &'static str {
        rondine_jobs::SCHEDULE
    }
    fn is_list(&self) -> bool {
        matches!(self.ask, Ask::List { .. })
    }
    fn question(&self) -> Option<String> {
        self.question.clone()
    }
    fn operation(&self) -> Result<Operation, String> {
        Ok(Operation { name: "jobs".into(), input: serde_json::to_value(&self.ask).map_err(|e| e.to_string())? })
    }
    fn print(&self, answer: Value, now: Timestamp) -> Result<Vec<String>, String> {
        Ok(match &self.ask {
            Ask::List { .. } => list(&read::<Vec<Summary>>(answer)?, now),
            Ask::Show { .. } => show(&read::<Details>(answer)?, now),
            Ask::Again { job, id } => vec![format!("{job}/{id} starts again")],
            Ask::Cancel { job, id, .. } => vec![format!("{job}/{id} is asked to stop; `rondine jobs show` says when it has ended")],
            Ask::CleanUp { job, id } => vec![format!("the files of {job}/{id} are deleted")],
        })
    }
}

fn state(r: &Summary) -> &'static str {
    match r.state {
        State::Starting | State::Running if r.stopping => "stopping",
        State::Starting => "starting",
        State::Running => "running",
        State::Completed => "completed",
        State::Failed => "failed",
        State::Interrupted => "interrupted",
        State::TimedOut => "timed out",
        State::Cancelled => "cancelled",
    }
}

fn size(bytes: u64) -> String {
    match bytes {
        0..1_000 => format!("{bytes} B"),
        1_000..1_000_000 => format!("{:.1} KB", bytes as f64 / 1e3),
        1_000_000..1_000_000_000 => format!("{:.1} MB", bytes as f64 / 1e6),
        _ => format!("{:.1} GB", bytes as f64 / 1e9),
    }
}

fn list(runs: &[Summary], now: Timestamp) -> Vec<String> {
    if runs.is_empty() {
        return vec!["  no runs".to_owned()];
    }
    let wide = |f: fn(&Summary) -> &str| runs.iter().map(|r| f(r).chars().count()).max().unwrap_or(0).max(8);
    let (j, i) = (wide(|r| &r.job), wide(|r| &r.id));
    let mut out = vec![format!("  {:<j$}  {:<i$}  {:<11}  {:<7}  {:<8}  {:<8}  note", "job", "id", "state", "attempt", "started", "finished")];
    out.extend(runs.iter().map(|r| {
        let finished = r.finished.map(|t| ago(t, now)).unwrap_or_default();
        let note = r.error.as_ref().map(|e| short(clean(&e.message), 80)).unwrap_or_default();
        let line = format!("  {:<j$}  {:<i$}  {:<11}  {:<7}  {:<8}  {finished:<8}  {note}", clean(&r.job), clean(&r.id), state(r), r.attempt, ago(r.started, now));
        line.trim_end().to_owned()
    }));
    out
}

fn show(d: &Details, now: Timestamp) -> Vec<String> {
    let r = &d.run;
    let mut out = vec![format!("{}/{}", clean(&r.job), clean(&r.id))];
    let mut field = |k: &str, v: String| out.push(format!("  {k:<10} {v}"));
    let time = |t: Timestamp| format!("{t} ({})", ago(t, now));
    field("state", state(r).to_owned());
    field("started", time(r.started));
    field("attempt", format!("{}{}", r.attempt, d.attempt_started.map(|t| format!(", since {}", time(t))).unwrap_or_default()));
    if let Some(t) = r.finished {
        field("finished", time(t));
    }
    if let Some(t) = d.limit {
        field("time limit", t.to_string());
    }
    if let Some(e) = &r.error {
        field("reason", clean(&e.message));
    }
    if let Some(w) = &d.workflow {
        field("workflow", clean(w));
    }
    if let Some(c) = &d.container {
        field("container", clean(c));
    }
    for (k, v) in [("input", &d.input), ("checkpoint", &d.checkpoint), ("output", &d.output)] {
        if let Some(v) = v {
            field(k, clean(&v.to_string()));
        }
    }
    if !d.files.is_empty() {
        out.push("\n  files:".to_owned());
        let w = d.files.iter().map(|f| f.name.chars().count()).max().unwrap_or(0);
        out.extend(d.files.iter().map(|f| format!("    {:<w$}  {:>9}  {}", clean(&f.name), size(f.size), clean(&f.place))));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn lists_and_details() {
        let now = Timestamp::parse_rfc3339("2026-12-29T12:00:00Z").unwrap();
        let run = |state: &str, error: Value| {
            json!({ "job": "clean", "id": "i-1", "state": state, "attempt": 2, "stopping": state == "running", "started": 1_798_538_400_000i64,
                    "finished": null, "error": error })
        };
        let failed = run("interrupted", json!({ "kind": "Interrupted", "message": "the container\u{1b}[2J is gone" }));
        let lines = list(&read::<Vec<Summary>>(json!([run("running", Value::Null), failed])).unwrap(), now);
        assert!(lines[1].contains("stopping") && lines[1].contains("2h ago"), "{lines:?}");
        assert!(lines[2].ends_with("container [2J is gone"), "no control characters: {lines:?}");
        assert_eq!(list(&[], now), ["  no runs"]);

        let d = json!({ "run": run("completed", Value::Null), "attempt_started": null, "container": "c-1", "limit": null, "workflow": "import/w",
                        "files": [{ "name": "rows.jsonl", "place": "jobs/files/x", "size": 1_500_000, "attempt": 1 }],
                        "input": null, "checkpoint": null, "output": 7 });
        let text = show(&read(d).unwrap(), now).join("\n");
        assert!(text.contains("rows.jsonl     1.5 MB  jobs/files/x") && text.contains("output     7") && text.contains("import/w"), "{text}");
    }
}
