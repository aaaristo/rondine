//! What jobs need from an adapter. Apps use the crate `rondine-jobs`.
//!
//! A job runs in a container of its own until it is finished. The app starts it through [`JobRunner`], which
//! only starts, watches and stops containers. Everything else, such as files and results, goes through
//! presigned links to a bucket, so the container needs no permissions.

use crate::error::Result;
use crate::fetch::{FetchRequest, FetchResponse};
use crate::time::Timestamp;
use crate::BoxFuture;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// The environment variable with the name of the job that a container runs.
pub const JOB_VAR: &str = "RONDINE_JOB";
/// The environment variable with the link a container starts from.
pub const LINK_VAR: &str = "RONDINE_JOB_LINK";
/// The name of a header that every answer of the storage has, if the adapter sets this variable. An answer without
/// it comes from something in between, like a network that doesn't know a new app yet, so it says nothing about a file.
pub const MARK_VAR: &str = "RONDINE_JOB_MARK";

/// How large the container of a job is. All clouds offer these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Size {
    /// 1 processor, 2 GB of memory.
    #[default]
    Small,
    /// 2 processors, 4 GB.
    Medium,
    /// 4 processors, 8 GB.
    Large,
}

impl Size {
    pub const ALL: [Size; 3] = [Size::Small, Size::Medium, Size::Large];

    pub fn name(self) -> &'static str {
        match self {
            Size::Small => "small",
            Size::Medium => "medium",
            Size::Large => "large",
        }
    }
    pub fn cpus(self) -> u32 {
        match self {
            Size::Small => 1,
            Size::Medium => 2,
            Size::Large => 4,
        }
    }
    pub fn memory_mb(self) -> u32 {
        self.cpus() * 2048
    }
}

/// What provisioners need to know about a job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobDescriptor {
    pub name: &'static str,
    pub size: Size,
}

/// A job as the app registers it.
#[derive(Clone)]
pub struct JobDef {
    pub info: JobDescriptor,
    /// What the container does. It never fails: the job reports its own errors.
    pub run: Arc<dyn Fn(Arc<dyn JobHost>) -> BoxFuture<'static, ()> + Send + Sync>,
}

/// A container to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobStart {
    pub job: String,
    /// Different for every container, with up to 32 characters of `[a-z0-9]`. A cloud that recognises a
    /// repeated start uses it.
    pub token: String,
    pub size: Size,
    pub env: BTreeMap<String, String>,
}

/// How a container is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContainerState {
    Starting,
    Running,
    /// It ended by itself or was stopped; with the exit code, if the cloud tells it.
    Exited(Option<i32>),
    /// The cloud doesn't know it (any more).
    Gone,
}

/// Starts, watches and stops containers. Implemented by adapters.
#[async_trait]
pub trait JobRunner: Send + Sync {
    /// Starts a container and returns the cloud's name for it. `Unavailable` if it may work later.
    async fn start(&self, start: JobStart) -> Result<String>;
    async fn state(&self, handle: &str) -> Result<ContainerState>;
    /// Asks the container to stop, and stops it if it doesn't. Fine if it has already ended.
    async fn stop(&self, handle: &str) -> Result<()>;
}

/// The surroundings of a job inside its container.
pub trait JobHost: Send + Sync {
    fn env(&self, name: &str) -> Option<String>;
    /// Sends a request as it is, with bodies and answers of up to
    /// [`MAX_PART_BYTES`](crate::limits::MAX_PART_BYTES). Failing to get an answer is `Unavailable`.
    fn send(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>>;
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()>;
    fn now(&self) -> Timestamp;
    /// Is ready when the cloud asks the container to stop.
    fn stopping(&self) -> BoxFuture<'static, ()>;
    fn log(&self, line: &crate::log::Line);
}
