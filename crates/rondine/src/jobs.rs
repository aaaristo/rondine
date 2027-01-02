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
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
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
    /// The image that the app's program is added to, by digest: `docker.io/debian@sha256:...`. Without one, the
    /// container has nothing but the program.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<&'static str>,
}

/// A short name for a base image, for the resources that belong to it: 5 hexadecimal digits. It is the same for every
/// version of the image, so an update replaces nothing that runs.
pub fn base_key(base: &str) -> String {
    let name = base_name(base);
    let hash = name.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3));
    format!("{:05x}", (hash ^ (hash >> 32)) & 0xf_ffff)
}

/// The name of the place where jobs of this size and with this [`base_key`] run, for clouds that need one for each
/// combination: `medium`, or `m0a1b2` with a base image. At most 6 characters.
pub fn place(size: Size, base: Option<&str>) -> String {
    match base {
        None => size.name().to_owned(),
        Some(key) => format!("{}{key}", &size.name()[..1]),
    }
}

/// Whether `name` can come from [`place`].
pub fn is_place(name: &str) -> bool {
    let based = || name.len() == 6 && name.starts_with(['s', 'm', 'l']) && name[1..].bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    Size::ALL.iter().any(|s| s.name() == name) || based()
}

/// A job in a manifest, as provisioners read it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
pub struct JobSpec {
    pub size: Size,
    #[serde(default)]
    pub base: Option<String>,
}

impl JobSpec {
    /// Its [`place`].
    pub fn place(&self) -> String {
        place(self.size, self.base.as_deref().map(base_key).as_deref())
    }
    /// The base images of these jobs, each once; `None` for the image without one.
    pub fn bases(jobs: &[JobSpec]) -> Vec<Option<&str>> {
        jobs.iter().map(|j| j.base.as_deref()).collect::<std::collections::BTreeSet<_>>().into_iter().collect()
    }
    /// One job for every place.
    pub fn places(jobs: &[JobSpec]) -> Vec<JobSpec> {
        jobs.iter().cloned().collect::<std::collections::BTreeSet<_>>().into_iter().collect()
    }
}

/// The name of an image without its tag and digest, always with the registry.
pub fn base_name(base: &str) -> String {
    let name = base.split('@').next().unwrap_or_default();
    // a colon before a slash belongs to a port
    let name = match name.rsplit_once(':') {
        Some((n, tag)) if !tag.contains('/') => n,
        _ => name,
    };
    match name.split_once('/') {
        Some((host, _)) if host.contains(['.', ':']) || host == "localhost" => name.to_owned(),
        Some(_) => format!("docker.io/{name}"),
        None => format!("docker.io/library/{name}"),
    }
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
    /// The [`base_key`] of its image.
    pub base: Option<String>,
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
    /// The app's storage with links that work in a container, if those of [`Platform::blobs`](crate::Platform::blobs) don't.
    fn blobs(&self) -> Option<Arc<dyn crate::blob::BlobStore>> {
        None
    }
}

/// The surroundings of a job inside its container.
pub trait JobHost: Send + Sync {
    /// Unpredictable bytes from the operating system, for keys.
    fn random(&self) -> [u8; 32];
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_of_images() {
        let digest = format!("@sha256:{}", "a".repeat(64));
        for (image, name) in [
            ("debian", "docker.io/library/debian"),
            ("debian:13", "docker.io/library/debian"),
            ("me/tools:1", "docker.io/me/tools"),
            ("docker.io/me/tools", "docker.io/me/tools"),
            ("ghcr.io/me/a/b:x", "ghcr.io/me/a/b"),
            ("localhost:5000/x", "localhost:5000/x"),
        ] {
            assert_eq!(base_name(image), name);
            assert_eq!(base_name(&format!("{image}{digest}")), name);
        }
        let key = base_key("me/tools:1");
        assert!(is_place(&place(Size::Medium, Some(&key))) && is_place("large") && !is_place("m") && !is_place("logger"));
        assert_eq!((key.len(), &key), (5, &base_key(&format!("docker.io/me/tools{digest}"))));
        assert_ne!(key, base_key("me/tool"));
    }
}
