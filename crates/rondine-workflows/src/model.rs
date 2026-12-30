//! What is stored. A run is one partition: its state with the recent history, pages with older history,
//! and the events that wait. Everything a worker saves goes through a conditional write of the state, so
//! a worker that lost its lease can't save anything.

use rondine::entity::{Entity, IndexDescriptor, IndexKey, Replicate, TableDescriptor};
use rondine::key::{IndexPartition, KeyPart};
use rondine::{Error, ErrorKind, Key, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub(crate) const TABLE: &str = "workflow-runs";
pub(crate) const INDEX: &str = "by_check";
/// Index partitions per workflow, so many runs don't share one.
pub(crate) const SHARDS: u32 = 4;
/// "No time set": the end of the year 9999.
pub(crate) const NEVER: Timestamp = Timestamp::from_millis(253_402_300_799_000);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Row {
    /// `<workflow>/<id>`.
    pub run: String,
    /// `run`, `page/<round>/<n>` or `event/<n>`.
    pub part: String,
    pub body: Body,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires: Option<Timestamp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Body {
    Run(Box<Run>),
    Page(Vec<Record>),
    Event(Event),
}

/// How a run is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Working, or waiting for a time, an event or a child.
    Running,
    /// Stopped by hand, or because going on would be a guess: the code no longer fits what was saved, or
    /// the function kept crashing. Goes on with `resume`.
    Paused,
    Completed,
    Failed,
    Cancelled,
}

impl State {
    pub fn is_finished(self) -> bool {
        !matches!(self, State::Running | State::Paused)
    }
}

/// The kind of [`SavedError`] of a step that runs at most once and was interrupted.
const INTERRUPTED: &str = "Interrupted";

impl SavedError {
    pub(crate) fn interrupted(key: &str, why: &str) -> Self {
        let message = format!("step `{key}` {why}, and it isn't known whether it was done; it runs at most once, so it was not repeated");
        SavedError { kind: INTERRUPTED.into(), message }
    }
    pub(crate) fn is_interrupted(&self) -> bool {
        self.kind == INTERRUPTED
    }
}

/// An error as it is saved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedError {
    pub kind: String,
    pub message: String,
}

const KINDS: [ErrorKind; 7] = [
    ErrorKind::NotFound, ErrorKind::Conflict, ErrorKind::PreconditionFailed, ErrorKind::Invalid, ErrorKind::LimitExceeded, ErrorKind::Unavailable,
    ErrorKind::Internal,
];

impl From<&Error> for SavedError {
    fn from(e: &Error) -> Self {
        SavedError { kind: format!("{:?}", e.kind()), message: e.message().chars().take(1000).collect()}
    }
}
impl From<&SavedError> for Error {
    fn from(e: &SavedError) -> Self {
        let kind = KINDS.into_iter().find(|k| format!("{k:?}") == e.kind).unwrap_or(ErrorKind::Internal);
        Error::new(kind, e.message.clone())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Step,
    Sleep,
    Event,
    Child,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    Ok(Value),
    Err(SavedError),
    TimedOut,
}

/// Something that is done, in the order it was done.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Record {
    pub key: String,
    pub kind: Kind,
    pub at: Timestamp,
    pub out: Outcome,
    /// The row of the event, to put it back there when the run is retried from before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// A step that must not run again unless someone names it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub once: bool,
}

/// Something that isn't done yet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Open {
    pub kind: Kind,
    /// Failed attempts of a step.
    #[serde(default)]
    pub failed: u32,
    /// When a sleep ends, an event times out, or a step is tried again.
    #[serde(default)]
    pub due: Option<Timestamp>,
    #[serde(default)]
    pub error: Option<SavedError>,
    /// The run a child has.
    #[serde(default)]
    pub child: Option<(String, String)>,
    /// A step that runs at most once.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub once: bool,
    /// Saved before such a step starts: whoever finds it can't know whether the step was done.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub begun: bool,
}

impl Open {
    pub fn new(kind: Kind, due: Option<Timestamp>) -> Self {
        Open { kind, failed: 0, due, error: None, child: None, once: false, begun: false }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Lease {
    pub token: String,
    pub until: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Parent {
    pub workflow: String,
    pub id: String,
    pub round: u64,
    pub key: String,
}

/// Where the answer for a parent waits.
pub(crate) fn answer_part(p: &Parent) -> String {
    format!("event/child/{:012}/{}", p.round, p.key)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Event {
    pub name: String,
    pub value: Value,
    /// For the result of a child: the round of the parent that started it.
    #[serde(default)]
    pub round: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Run {
    pub workflow: String,
    pub id: String,
    pub state: State,
    pub input: Value,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub error: Option<SavedError>,
    pub created: Timestamp,
    #[serde(default)]
    pub finished: Option<Timestamp>,
    /// Counts the times the workflow restarted itself.
    pub round: u64,
    pub round_started: Timestamp,
    /// When the schedule looks after it.
    pub check_at: Timestamp,
    /// There is something to do now.
    pub ready: bool,
    /// Finished, but the parent doesn't know yet or rows are left to delete.
    #[serde(default)]
    pub closing: bool,
    #[serde(default)]
    pub lease: Option<Lease>,
    /// Counts the writes of workers, to recognise an own write whose answer got lost.
    pub commits: u64,
    /// Times a worker disappeared since the last progress.
    #[serde(default)]
    pub crashes: u32,
    /// History pages of this round, and the records after them.
    #[serde(default)]
    pub pages: u32,
    #[serde(default)]
    pub tail: Vec<Record>,
    #[serde(default)]
    pub open: BTreeMap<String, Open>,
    #[serde(default)]
    pub marks: BTreeMap<String, bool>,
    #[serde(default)]
    pub parent: Option<Parent>,
    /// Results of steps that run at most once, from before the run was retried.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub kept: BTreeMap<String, Outcome>,
    /// What the code says about its progress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<Value>,
    // ---- written by others than the worker, see `merge`
    /// Events that wait, and the number of the next one.
    pub inbox: u32,
    pub next_event: u64,
    #[serde(default)]
    pub cancel: Option<String>,
    /// Asks the worker to pause the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause: Option<String>,
}

pub(crate) fn run_key(workflow: &str, id: &str) -> String {
    format!("{workflow}/{id}")
}

pub(crate) fn page_part(round: u64, page: u32) -> String {
    format!("page/{round:012}/{page:06}")
}

pub(crate) fn event_part(n: u64) -> String {
    format!("event/{n:016}")
}

pub(crate) fn header(workflow: &str, id: &str) -> Key<Row> {
    Key::from_parts(run_key(workflow, id), "run".into())
}

fn shard(key: &str) -> u32 {
    // FNV-1a
    (key.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)) % u64::from(SHARDS)) as u32
}

/// `group`: `open`, `paused` or `closed`.
pub(crate) fn index_partition(workflow: &str, group: &str, shard: u32) -> IndexPartition<Row> {
    IndexPartition::from_key(INDEX, format!("{workflow}/{group}/{shard}"))
}

impl Run {
    pub fn row(&self) -> Row {
        // the schedule must still find a run that is closing
        let expires = self.finished.filter(|_| !self.closing).map(|t| t + crate::KEEP_FINISHED);
        Row { run: run_key(&self.workflow, &self.id), part: "run".into(), body: Body::Run(Box::new(self.clone())), expires }
    }

    fn group(&self) -> (&'static str, Timestamp) {
        match self.state {
            State::Running => ("open", self.check_at),
            State::Paused => ("paused", self.check_at),
            _ if self.closing => ("open", self.check_at),
            _ => ("closed", self.finished.unwrap_or(self.check_at)),
        }
    }

    /// The next time something is due by itself.
    pub fn due(&self) -> Option<Timestamp> {
        self.open.values().filter_map(|o| o.due).min()
    }

    /// Takes over what others may have written since `self` was read.
    pub fn merge(&mut self, fresh: &Run) {
        self.inbox = fresh.inbox;
        self.next_event = fresh.next_event;
        self.cancel = fresh.cancel.clone();
        self.pause = fresh.pause.clone();
    }
}

impl Row {
    pub fn run(&self) -> Option<&Run> {
        match &self.body {
            Body::Run(r) => Some(r),
            _ => None,
        }
    }
}

impl Entity for Row {
    const TABLE: &'static str = TABLE;
    fn descriptor() -> TableDescriptor {
        TableDescriptor {
            name: TABLE,
            partition_key: "run",
            sort_key: Some("part"),
            indexes: vec![IndexDescriptor { name: INDEX, partition_key: "group", sort_key: Some("check_at") }],
            ttl: Some("expires"),
            // a run belongs to the region that started it
            replicate: Replicate::None,
            encrypted: &[],
        }
    }
    fn partition_key(&self) -> String {
        self.run.clone()
    }
    fn sort_key(&self) -> String {
        self.part.clone()
    }
    /// Only the state is in the index.
    fn index_keys(&self) -> Vec<IndexKey> {
        let Some(r) = self.run() else { return Vec::new() };
        let (group, at) = r.group();
        vec![IndexKey { index: INDEX.into(), pk: format!("{}/{group}/{}", r.workflow, shard(&self.run)), sk: at.key_part() }]
    }
    fn expires_at(&self) -> Option<Timestamp> {
        self.expires
    }
}
