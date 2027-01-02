//! What is stored about a run, and what the app and the container tell each other.
//!
//! A run is one partition of the table: its state, input, last checkpoint and result. The container never
//! sees the table. It has one link to a [`Sheet`], which the app keeps up to date, and answers with a
//! [`Report`]. Both are files in the bucket `jobs`.

use rondine::blob::{BlobRef, Bucket, BucketDescriptor, PresignedRequest};
use rondine::entity::{Entity, IndexDescriptor, IndexKey, Replicate, TableDescriptor};
use rondine::jobs::Size;
use rondine::key::{IndexPartition, KeyPart};
use rondine::{Encrypted, Error, ErrorKind, Key, Partition, Result, Timestamp, UploadRef};
use rondine_workflows::Caller;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

const TABLE: &str = "job-runs";
const INDEX: &str = "by_check";
/// Index partitions per job, so many runs don't share one.
pub(crate) const SHARDS: u32 = 4;

/// The bucket for the working files of jobs. Output without a place of its own is here too.
pub struct Files;
impl Bucket for Files {
    const NAME: &'static str = "jobs";
    fn descriptor() -> BucketDescriptor {
        BucketDescriptor { name: Self::NAME, replicate: false }
    }
}

/// Where containers put their reports. A new file here wakes the app up.
pub(crate) const REPORTS: &str = "report/";

pub(crate) fn report_key(run: &Run) -> String {
    format!("{REPORTS}{}/{}/{}.json", run.job, run.id, run.token)
}
/// The job and the ID in the key of a report.
pub(crate) fn run_of(report_key: &str) -> Option<(&str, &str)> {
    let mut parts = report_key.strip_prefix(REPORTS)?.split('/');
    Some((parts.next()?, parts.next()?))
}
pub(crate) fn sheet_key(run: &Run) -> String {
    format!("sheet/{}/{}/{}.json", run.job, run.id, run.token)
}
pub(crate) fn start_key(run: &Run) -> String {
    format!("start/{}/{}/{}.json", run.job, run.id, run.token)
}
/// Messages for a container, and its answers.
pub(crate) fn inbox_key(run: &Run) -> String {
    format!("inbox/{}/{}/{}.json", run.job, run.id, run.token)
}
pub(crate) fn outbox_key(run: &Run) -> String {
    format!("outbox/{}/{}/{}.json", run.job, run.id, run.token)
}
/// The files a run keeps in the bucket `jobs`.
pub(crate) fn files_prefix(job: &str, id: &str) -> String {
    format!("files/{job}/{id}/")
}

/// IDs and file names become parts of keys, and must be fine as they are on every cloud.
pub(crate) fn check_name(what: &str, name: &str, max: usize) -> Result<()> {
    let plain = name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b));
    if name.is_empty() || name.len() > max || !plain || name.starts_with('.') || name.ends_with('.') {
        return Err(Error::invalid(format!("the {what} `{name}` must have 1 to {max} characters of `a-z A-Z 0-9 - . _`, without a dot at the start or end")));
    }
    Ok(())
}

/// How a run is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// The container isn't there yet.
    Starting,
    Running,
    /// The function returned `Ok`.
    Completed,
    /// The function returned an error or panicked.
    Failed,
    /// The container disappeared, ran out of memory, was stopped by the cloud or couldn't be started. This
    /// says nothing about the job; trying again usually works.
    Interrupted,
    TimedOut,
    Cancelled,
}
impl State {
    pub fn is_ended(self) -> bool {
        !matches!(self, State::Starting | State::Running)
    }
}

/// An error as it is saved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedError {
    pub kind: String,
    pub message: String,
}
impl From<&Error> for SavedError {
    fn from(e: &Error) -> Self {
        SavedError { kind: e.kind().name(), message: e.message().chars().take(1000).collect() }
    }
}
impl From<&SavedError> for Error {
    fn from(e: &SavedError) -> Self {
        Error::new(ErrorKind::parse(&e.kind), e.message.clone())
    }
}

/// A file that a run has finished.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Done {
    pub file: BlobRef,
    pub size: u64,
    pub attempt: u32,
}

/// An output that is being written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Open {
    pub upload: UploadRef,
    pub sent: u32,
}

/// Which secrets a run has.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Secrets {
    /// Stored with the run until it is over.
    pub given: Vec<String>,
    /// The part of the run that has them. Every set has its own, so that a late end of the attempts before doesn't
    /// delete new ones.
    pub part: Option<String>,
    /// Secrets of the app.
    pub app: Vec<String>,
}
impl Secrets {
    pub fn is_empty(&self) -> bool {
        self.given.is_empty() && self.app.is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Run {
    pub job: String,
    pub id: String,
    pub state: State,
    pub attempt: u32,
    /// The container that counts. Another one of the same attempt is told nothing and ends by itself.
    #[serde(default)]
    pub token: String,
    /// Somebody has been starting the container since then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starting: Option<Timestamp>,
    /// The cloud's name for the container.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    pub size: Size,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub inputs: BTreeMap<String, BlobRef>,
    /// Outputs with a place of their own.
    #[serde(default)]
    pub outputs: BTreeMap<String, BlobRef>,
    #[serde(default)]
    pub done: BTreeMap<String, Done>,
    #[serde(default)]
    pub open: BTreeMap<String, Open>,
    /// Outputs that couldn't be finished in this attempt.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub broken: BTreeMap<String, SavedError>,
    #[serde(default, skip_serializing_if = "Secrets::is_empty")]
    pub secrets: Secrets,
    /// The public key of the container, for its secrets. The first one counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The last report that was taken over.
    #[serde(default)]
    pub answered: u64,
    /// The last checkpoint of this attempt that was saved.
    #[serde(default)]
    pub checkpoint: u64,
    /// So many messages were sent to this run, and the keys of those without an answer.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub messages: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub waiting: BTreeMap<u64, String>,
    /// How many attempts Rondine makes by itself, and the first of them.
    #[serde(default)]
    pub attempts: u32,
    #[serde(default)]
    pub first: u32,
    /// The workflow that waits for this run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<Caller>,
    pub started: Timestamp,
    /// When this attempt was asked for, and when its container was started.
    pub attempt_asked: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_started: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<String>,
    /// The container was asked to stop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopping: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<SavedError>,
    /// The end is saved, but not everything that follows from it is done.
    #[serde(default)]
    pub closing: bool,
    #[serde(default)]
    pub close_tries: u32,
    /// When the next message arrives that looks after this run. Only the message for this time counts.
    pub poll_at: Timestamp,
    /// When the container got its links.
    pub sheet_at: Timestamp,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl Run {
    /// This attempt has ended, and the next one starts as soon as everything is tidied up.
    pub fn goes_on(&self) -> bool {
        let temporary = match self.state {
            State::Interrupted => true,
            State::Failed => self.error.as_ref().is_some_and(|e| Error::from(e).kind().is_temporary()),
            _ => false,
        };
        self.closing && temporary && self.attempt + 1 < self.first + self.attempts
    }
    pub fn is_over(&self) -> bool {
        self.state.is_ended() && !self.goes_on()
    }
    /// The next attempt. It begins with the message for `poll_at`.
    pub fn next_attempt(&mut self, now: Timestamp) {
        self.attempt += 1;
        (self.state, self.error, self.finished, self.cancel) = (State::Starting, None, None, None);
        (self.handle, self.starting, self.stopping, self.attempt_started) = (None, None, None, None);
        (self.closing, self.close_tries, self.attempt_asked, self.poll_at) = (false, 0, now, now);
        self.token.clear();
        self.open.clear();
        // they were for the container before
        self.waiting.clear();
    }
    /// Why a run that is over did not complete, for a workflow.
    pub fn failure(&self) -> Error {
        let e = self.error.clone().unwrap_or(SavedError { kind: String::new(), message: String::new() });
        let kind = match self.state {
            State::Interrupted | State::TimedOut => ErrorKind::Unavailable,
            State::Cancelled => ErrorKind::Conflict,
            _ => return (&e).into(),
        };
        let how = if self.state == State::Cancelled { "was cancelled: " } else { "" };
        Error::new(kind, format!("the job {} {how}{}", self.name(), e.message))
    }
    pub fn name(&self) -> String {
        format!("{}/{}", self.job, self.id)
    }
    /// Where an output belongs.
    pub fn place(&self, name: &str) -> BlobRef {
        self.outputs.get(name).cloned().unwrap_or_else(|| BlobRef { bucket: Files::NAME.into(), key: format!("{}{name}", files_prefix(&self.job, &self.id)) })
    }
    pub fn row(&self) -> Row {
        // the schedule must still find a run that is closing
        let expires = self.finished.filter(|_| !self.closing).map(|t| t + crate::KEEP_ENDED);
        Row { run: self.name(), part: "run".into(), body: Body::Run(Box::new(self.clone())), secrets: None, expires }
    }
    /// The time limit of this attempt.
    pub fn time_is_up(&self, now: Timestamp) -> bool {
        self.limit().is_some_and(|t| t <= now)
    }
    pub fn limit(&self) -> Option<Timestamp> {
        Some(self.attempt_started? + std::time::Duration::from_secs(self.timeout_secs?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Row {
    /// `<job>/<id>`.
    pub run: String,
    /// `run`, `input`, `checkpoint`, `result`, `secrets-..` or `message-..`.
    pub part: String,
    pub body: Body,
    /// Only in the part `secrets-..`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secrets: Option<Encrypted<BTreeMap<String, String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires: Option<Timestamp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Body {
    Run(Box<Run>),
    Data(Value),
}

impl Row {
    pub fn data(run: &Run, part: &str, value: Value) -> Self {
        Row { run: run.name(), part: part.into(), body: Body::Data(value), secrets: None, expires: None }
    }
    pub fn secrets(job: &str, id: &str, part: &str, values: BTreeMap<String, String>) -> Self {
        Row { run: format!("{job}/{id}"), part: part.into(), body: Body::Data(Value::Null), secrets: Some(values.into()), expires: None }
    }
    /// The table of an app whose jobs get secrets. The CLI creates the key when it sees an encrypted field.
    pub fn with_secrets() -> TableDescriptor {
        TableDescriptor { encrypted: Self::ENCRYPTED, ..Self::descriptor() }
    }
    pub fn run(&self) -> Option<&Run> {
        match &self.body {
            Body::Run(r) => Some(r),
            Body::Data(_) => None,
        }
    }
    pub fn into_data(self) -> Option<Value> {
        match self.body {
            Body::Data(v) => Some(v),
            Body::Run(_) => None,
        }
    }
}

pub(crate) fn key(job: &str, id: &str, part: &str) -> Key<Row> {
    Key::from_parts(format!("{job}/{id}"), part.into())
}
pub(crate) fn partition(job: &str, id: &str) -> Partition<Row> {
    Partition::from_key(format!("{job}/{id}"))
}
fn shard(key: &str) -> u32 {
    // FNV-1a
    (key.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)) % u64::from(SHARDS)) as u32
}
/// `group`: `open` or `closed`.
pub(crate) fn index_partition(job: &str, group: &str, shard: u32) -> IndexPartition<Row> {
    IndexPartition::from_key(INDEX, format!("{job}/{group}/{shard}"))
}

impl Entity for Row {
    const TABLE: &'static str = TABLE;
    const ENCRYPTED: &'static [&'static str] = &["secrets"];
    fn descriptor() -> TableDescriptor {
        TableDescriptor {
            name: TABLE,
            partition_key: "run",
            sort_key: Some("part"),
            indexes: vec![IndexDescriptor { name: INDEX, partition_key: "group", sort_key: Some("poll_at") }],
            ttl: Some("expires"),
            // a run belongs to the region that started it
            replicate: Replicate::None,
            encrypted: &[],
            keys: rondine::entity::KeysFn::of::<Self>(),
        }
    }
    fn partition_key(&self) -> String {
        self.run.clone()
    }
    fn sort_key(&self) -> String {
        self.part.clone()
    }
    fn index_keys(&self) -> Vec<IndexKey> {
        let Some(r) = self.run() else { return Vec::new() };
        let (group, at) = if r.state.is_ended() && !r.closing { ("closed", r.finished.unwrap_or(r.poll_at)) } else { ("open", r.poll_at) };
        vec![IndexKey { index: INDEX.into(), pk: format!("{}/{group}/{}", r.job, shard(&self.run)), sk: at.key_part() }]
    }
    fn expires_at(&self) -> Option<Timestamp> {
        self.expires
    }
}

/// What a container needs once.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Start {
    pub id: String,
    pub attempt: u32,
    pub input: Value,
    pub checkpoint: Option<Value>,
}

/// What the app tells a container. If it is gone, the container isn't wanted any more.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Sheet {
    /// The last report that this sheet knows about.
    pub answered: u64,
    /// The link to the next version of this sheet.
    pub next: String,
    pub start: String,
    pub report: PresignedRequest,
    /// Where messages come from and answers go.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox: Option<PresignedRequest>,
    /// Files to read: the input, and what this run has finished.
    pub files: BTreeMap<String, String>,
    pub uploads: BTreeMap<String, Links>,
    /// Outputs that are finished in this attempt.
    pub done: Vec<String>,
    pub broken: BTreeMap<String, SavedError>,
    /// The names of the secrets that this run has.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<String>,
    /// Once the app knows the container's key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed: Option<Sealed>,
}

/// A message, as the table has it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Letter {
    pub no: u64,
    /// Only the container of this attempt gets it.
    pub attempt: u32,
    /// Shows that a key is used again for something else.
    pub hash: String,
    /// Until there is an answer.
    pub message: Option<Value>,
    pub answer: Option<End>,
}

/// What the app asks a container.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Inbox {
    /// The answers up to this message are saved.
    pub saved: u64,
    /// The messages without a saved answer.
    pub messages: BTreeMap<u64, Value>,
}

/// The answers that may not be saved yet.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Outbox {
    pub answers: BTreeMap<u64, End>,
}

/// The secrets, encrypted for one container; see [`crate::secrets`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Sealed {
    /// The public key they are encrypted for.
    pub key: String,
    pub values: BTreeMap<String, String>,
    /// Why others are missing.
    pub errors: BTreeMap<String, SavedError>,
}

/// Links for the next parts of an output.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Links {
    /// The number of the first one.
    pub from: u32,
    pub parts: Vec<PresignedRequest>,
}

/// What a container tells the app. Every report has everything that matters, so one can be lost.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Report {
    pub no: u64,
    pub files: BTreeMap<String, Progress>,
    /// Its number, and the checkpoint.
    pub checkpoint: Option<(u64, Value)>,
    /// The container's public key, if the run has secrets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub end: Option<End>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Progress {
    pub part_size: u64,
    /// So many parts have been uploaded.
    pub sent: u32,
    /// The size of the whole file, once it is complete.
    pub size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum End {
    Ok(Value),
    Err(SavedError),
}
