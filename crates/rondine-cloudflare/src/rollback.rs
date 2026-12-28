//! Rolling the tables back in place (`rondine rollback`): what the CLI, the Worker and the partition
//! objects say to each other.
//!
//! While the secret [`KEY_BINDING`] is on the Worker, the app is paused: the Worker answers 503,
//! retries its queue messages later, and partition objects refuse everything but the steps below. The
//! CLI sets the secret, drives the steps through [`ROUTE`] with the secret as the key, and removes it.
//!
//! 1. `Begin` records the job in a partition object of its own, or finds the unfinished one.
//! 2. `Rewind`, for every object: its current bookmark is recorded, for undo; then it is told to go back
//!    and restarted, which is when Cloudflare does it.
//! 3. `ClearIndex` empties the index database, which only has copies of rows.
//! 4. `Settle`, for every object: checks that it went back, and writes its index rows again.
//! 5. `End` marks the job finished.
//!
//! Cloudflare's list of objects lags behind by minutes or more, so every partition enters itself in one
//! of the [`REGISTRIES`] before its first write; the CLI goes through both.
//!
//! Every step can be repeated, so a rollback that stopped halfway continues when it is run again.

use serde::{Deserialize, Serialize};

/// The secret that pauses the app and guards [`ROUTE`].
pub const KEY_BINDING: &str = "RONDINE_ROLLBACK_KEY";
pub const ROUTE: &str = "/_rondine/rollback";
pub const KEY_HEADER: &str = "x-rondine-rollback-key";
/// The name of the object with the job. Partition objects have JSON arrays as names.
pub const JOB_OBJECT: &str = "rondine-rollback";
/// Objects that know which partitions exist, each its share of them.
pub const REGISTRIES: usize = 16;

/// The name of a registry.
pub fn registry_name(n: usize) -> String {
    format!("rondine-partitions-{n}")
}

/// The registry of the object with this id (hexadecimal).
pub fn registry_of(id: &str) -> usize {
    id.bytes().fold(0usize, |h, b| (h * 31 + b as usize) % 65_521) % REGISTRIES
}

/// What an object answers that still runs the paused version. It did nothing, so asking again is safe.
pub const PAUSED: &str = "the app is paused for a rollback";

/// How long Cloudflare keeps the history of Durable Objects.
pub const HISTORY_DAYS: i64 = 30;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Job {
    /// The moment to go back to (ms).
    pub to: i64,
    /// When it began (ms); also its name.
    pub started: i64,
    /// Undoing it.
    pub undo: bool,
    pub finished: bool,
}

impl Job {
    /// Tells the runs of a rollback and of its undo apart.
    pub fn name(&self) -> String {
        format!("{}{}", self.started, if self.undo { "-undo" } else { "" })
    }

    /// The job to run now, given the last one. `to` is `None` to undo.
    pub fn next(last: Option<Job>, to: Option<i64>, now: i64) -> Result<Job, String> {
        match (last, to) {
            (Some(j), None) if j.undo && j.finished => Err("the last rollback is already undone".into()),
            (Some(j), None) => Ok(Job { undo: true, finished: false, ..j }),
            (None, None) => Err("there is no rollback to undo".into()),
            (Some(j), Some(to)) if !j.finished && (j.undo || j.to != to) => {
                Err("another rollback has not finished; run that one again, or undo it with `--undo`".into())
            }
            (Some(j), Some(_)) if !j.finished => Ok(j),
            (_, Some(to)) if to >= now => Err("that moment is in the future".into()),
            (_, Some(to)) if to < now - HISTORY_DAYS * 86_400_000 => Err(format!("Cloudflare keeps {HISTORY_DAYS} days of history")),
            (_, Some(to)) => Ok(Job { to, started: now, undo: false, finished: false }),
        }
    }
}

/// What a job does with one object.
#[derive(Debug, Clone, PartialEq)]
pub enum Plan {
    /// Back to this bookmark.
    Bookmark(String),
    /// Back to the job's moment.
    Moment,
    /// It didn't exist then: remove its rows.
    Empty,
    /// The rollback being undone never got to it.
    Nothing,
}

impl Job {
    /// `bookmark` is the one kept for undo, `born` when the object was made, if known.
    pub fn plan(&self, bookmark: Option<String>, born: Option<i64>) -> Plan {
        match (self.undo, bookmark) {
            (true, Some(b)) => Plan::Bookmark(b),
            (true, None) if born.is_some_and(|b| b > self.started) => Plan::Empty,
            (true, None) => Plan::Nothing,
            (false, _) if born.is_some_and(|b| b > self.to) => Plan::Empty,
            (false, _) => Plan::Moment,
        }
    }
}

/// CLI to Worker.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    Begin { to: Option<i64> },
    /// The registered partitions after this one, in order; `Left` with none at the end.
    Known { registry: usize, after: String },
    Rewind { job: Job, ids: Vec<String> },
    ClearIndex,
    Settle { job: Job, ids: Vec<String> },
    End { job: Job },
}

/// Worker to CLI.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    Job(Job),
    /// Objects that still have work to do; repeat the step for them.
    Left(Vec<String>),
    /// Repeat the step.
    More(bool),
    Error(String),
}

/// Worker to object.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectStep {
    /// To a registry: this partition exists.
    Register { id: String },
    /// To a registry: the partitions after this one.
    Known { after: String },
    /// To the job's object: the last job.
    Last,
    /// To the job's object: record the job.
    Record(Job),
    /// To the job's object: keep this bookmark of an object unless there is one; the one kept.
    Keep { id: String, bookmark: String },
    /// To the job's object: the bookmark kept for an object.
    Kept { id: String },
    /// The object's bookmark now, or `None` if this job is done with it.
    Bookmark { job: Job },
    /// Go back to `bookmark`, or to the job's moment. The object restarts right after its answer.
    Rewind { job: Job, bookmark: Option<String> },
    /// Whether index rows are still to be written.
    Settle { job: Job },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectAnswer {
    Job(Option<Job>),
    Bookmark(Option<String>),
    Known(Vec<String>),
    Done,
    More(bool),
    Error(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 86_400_000;

    #[test]
    fn jobs_continue_and_are_undone_once() {
        let now = 100 * DAY;
        let job = Job::next(None, Some(now - DAY), now).unwrap();
        assert_eq!(job, Job { to: now - DAY, started: now, undo: false, finished: false });
        // it stopped halfway: the same one continues, another is refused, undo is possible
        assert_eq!(Job::next(Some(job.clone()), Some(now - DAY), now + 5).unwrap(), job);
        assert!(Job::next(Some(job.clone()), Some(now - 2 * DAY), now + 5).is_err());
        let done = Job { finished: true, ..job };
        let undo = Job::next(Some(done.clone()), None, now + 9).unwrap();
        assert!(undo.undo && !undo.finished && undo.started == done.started && undo.name() != done.name());
        // an undo that stopped halfway continues, and nothing else starts
        assert_eq!(Job::next(Some(undo.clone()), None, now + 10).unwrap(), undo);
        assert!(Job::next(Some(undo.clone()), Some(now - DAY), now + 10).is_err());
        let undone = Job { finished: true, ..undo };
        assert!(Job::next(Some(undone.clone()), None, now + 11).is_err());
        assert_eq!(Job::next(Some(undone), Some(now - DAY), now + 12).unwrap().started, now + 12);
    }

    #[test]
    fn undo_only_touches_what_the_rollback_changed() {
        let job = Job { to: 10, started: 50, undo: false, finished: false };
        assert_eq!(job.plan(None, Some(5)), Plan::Moment);
        assert_eq!(job.plan(None, None), Plan::Moment);
        assert_eq!(job.plan(None, Some(11)), Plan::Empty);
        let undo = Job { undo: true, ..job };
        assert_eq!(undo.plan(Some("b".into()), Some(5)), Plan::Bookmark("b".into()));
        // the rollback stopped before this one: its rows must stay
        assert_eq!(undo.plan(None, Some(20)), Plan::Nothing);
        assert_eq!(undo.plan(None, None), Plan::Nothing);
        // made after the rollback
        assert_eq!(undo.plan(None, Some(60)), Plan::Empty);
    }

    #[test]
    fn partitions_spread_over_the_registries() {
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..500 {
            let r = registry_of(&format!("{i:064x}"));
            assert!(r < REGISTRIES);
            seen.insert(r);
        }
        assert_eq!(seen.len(), REGISTRIES);
    }

    #[test]
    fn moments_without_history_are_refused() {
        let now = 100 * DAY;
        assert!(Job::next(None, Some(now), now).is_err());
        assert!(Job::next(None, Some(now - 31 * DAY), now).is_err());
        assert!(Job::next(None, None, now).is_err());
    }
}
