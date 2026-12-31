//! # rondine-jobs
//!
//! Work that runs in a container of its own until it is finished: for hours instead of minutes, and with more
//! memory and processors than a function has. While no job runs, there is no compute to pay for.
//!
//! ```ignore
//! use rondine_jobs::prelude::*;
//!
//! #[job(size = "large")]
//! async fn clean(job: Job, options: Options) -> Result<Summary> {
//!     let mut rows = job.open("export.csv").await?;
//!     let mut out = job.create("rows.jsonl").await?;
//!     let mut count = 0;
//!     while let Some(line) = rows.line().await? {
//!         out.write(convert(&line, &options)?).await?;
//!         count += 1;
//!     }
//!     out.finish().await?;
//!     Ok(Summary { count })
//! }
//!
//! async fn cleaned(ctx: Ctx, run: Info<Summary>) -> Result<()> { /* save the rows */ }
//!
//! pub fn app() -> App {
//!     App::new("shop").endpoints(endpoints![import]).jobs(jobs![clean.on_end(cleaned)])
//! }
//!
//! // in any handler
//! ctx.job(clean).start_plan("import-2026-12", clean.input(&options).file_in("export.csv", &upload)).await?;
//! ```
//!
//! **Files in, files out.** A job reads files, works, and writes files and a small result. It has no access to
//! tables, queues or buckets; the app prepares its input and uses its output. So half-finished work never
//! reaches the tables, and trying again gives the same work. A file appears when it is finished.
//!
//! **Ends.** A run ends as completed, failed, interrupted, timed out or cancelled. Rondine doesn't start it
//! again unless you say so, with [`Plan::attempts`] or [`Client::again`]. The next attempt gets the last checkpoint
//! ([`Job::save_checkpoint`]) and the files that the earlier ones have finished.
//!
//! **In a workflow** `wf.job("clean", clean.input(&options)).await?` runs a job and waits for it, see [`JobWf::job`].
//!
//! **Another program next to yours,** such as a browser or ffmpeg, comes from a public container image:
//! `#[job(size = "medium", base = "docker.io/chromedp/headless-shell@sha256:...")]`. Rondine adds your program to it and
//! copies it into your cloud's registry, without Docker. The job starts the other program with
//! `std::process::Command`. It runs as the user that the image names, which often is root. Images are fixed by digest,
//! so you have to move that for security updates; jobs of one app name the same digest of an image. The image needs
//! a version for arm64 on AWS and for amd64 on the other clouds; the digest of a tag stands for all of them.
//! `rondine start` and tests use the programs that are installed on your computer.
//!
//! **Secrets:** `job.secret("smtp").await?` returns a value that the app gave the run. It is encrypted for this one
//! container, so nobody finds it in a table, a file, the settings of the container or a log:
//!
//! - `clean.input(&options).app_secret("SMTP_PASSWORD")`: a secret of the app, declared with `App::secret`.
//! - `.secret("shop-login", login.expose())`: any other value, such as a customer's password. The job has to say
//!   `#[job(secrets)]`: such values are kept encrypted until the run is over, with a key that `rondine up` creates.
//! - `.secret_from("shop-login", |ctx| async move { .. })`: the same, read when the job starts. Use this in workflows:
//!   a workflow saves the results of its steps as they are, so a secret must never be one.
//!
//! The container shows its key to the app in the first seconds, and the app accepts only the first one. Whoever can read the
//! settings of a starting container in your cloud account, or write to the bucket `jobs`, could be faster. Then the
//! job gets no secrets, and the app logs an error. What the job itself logs or writes is not protected.
//!
//! **Messages to a running job:** `ctx.job(browse).ask(id, "step-3", &Command::Look).await?` asks a job that is running, and
//! `job.next_message::<Command>(idle)` gets the question there. So a job can be a session, such as a browser that an agent
//! controls: it keeps its state between the messages and ends when none has come for a while.
//! See [`Client::ask`] and [`Job::next_message`].
//!
//! **Two containers for one attempt** can exist for a moment, if the app was interrupted while it started
//! one. Only one of them can write files, checkpoints and the result; the other one stops. Requests of the job to
//! other services can happen twice.

mod client;
mod follow;
mod inside;
mod messages;
mod model;
mod operate;
mod secrets;

pub use client::{Client, Info, JobCtx, JobWf, Plan};
pub use inside::{Job, JobFile, JobWriter, Received};
pub use messages::{JobMessage, Question};
#[doc(hidden)]
pub use operate::{Ask, Details, File, Summary};
pub use model::{Files, SavedError, State};
pub use rondine::jobs::Size;
pub use rondine_macros::job;

use model::{Row, Run, REPORTS};
use rondine::entity::Entity;
use rondine::app::{MessageHandlerDef, ScheduleDef, UploadHandlerDef};
use rondine::jobs::{JobDef, JobDescriptor};
use rondine::schedule::RunPolicy;
use rondine::{App, BoxFuture, Ctx, Message, Result};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// How long ended runs are kept.
pub const KEEP_ENDED: Duration = Duration::from_secs(30 * 86_400);
/// Input, result and checkpoint are JSON of up to this size.
pub(crate) const MAX_DATA: usize = 350 * 1024;
/// How long the links of a container are valid. They are renewed much earlier.
pub(crate) const LINKS: Duration = Duration::from_secs(6 * 3600);
/// Links for so many parts of a file are given in advance.
pub(crate) const PARTS_AHEAD: u32 = 32;

/// The name of the schedule that finds runs whose message was lost. In tests with a manual clock:
/// `rt.tick(rondine_jobs::SCHEDULE)`.
pub const SCHEDULE: &str = "job-timers";

/// A job function. Made by `#[job]`.
pub trait JobFn: Copy + Send + Sync + 'static {
    /// Part of what is saved, so it must not change.
    const NAME: &'static str;
    const SIZE: Size;
    /// The image that the program is added to.
    const BASE: Option<&'static str> = None;
    /// Whether it can get secrets that the app passes with [`Plan::secret`].
    const SECRETS: bool = false;
    type Input: Serialize + DeserializeOwned + Send + Sync + 'static;
    type Output: Serialize + DeserializeOwned + Send + 'static;
    fn run(job: Job, input: Self::Input) -> BoxFuture<'static, Result<Self::Output>>;

    /// What a run works on, for [`Client::start_plan`].
    fn input(self, input: &Self::Input) -> Plan<Self> {
        Plan::new(input)
    }

    /// Runs `f` in the app when a run has ended, however it ended: `jobs![clean.on_end(cleaned)]`. At least once,
    /// and again if it fails, up to 10 times.
    fn on_end<F, Fut>(self, f: F) -> Def
    where
        F: Fn(Ctx, Info<Self::Output>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let f = Arc::new(f);
        let on_end: OnEnd = Arc::new(move |ctx, run| {
            let f = f.clone();
            Box::pin(async move {
                let info = client::info(&ctx, run).await?;
                f(ctx, info).await
            })
        });
        Def { on_end: Some(on_end), ..self.into_job() }
    }
}

type OnEnd = Arc<dyn Fn(Ctx, Run) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// A job as an app registers it.
#[derive(Clone)]
pub struct Def {
    pub(crate) job: JobDef,
    pub(crate) on_end: Option<OnEnd>,
    pub(crate) secrets: bool,
}

impl Def {
    /// Runs the job another way, for testing what surrounds it.
    #[doc(hidden)]
    pub fn run_by(mut self, run: impl Fn(Arc<dyn rondine::jobs::JobHost>) -> BoxFuture<'static, ()> + Send + Sync + 'static) -> Self {
        self.job.run = Arc::new(run);
        self
    }
}

pub trait IntoJob {
    fn into_job(self) -> Def;
}
impl<J: JobFn> IntoJob for J {
    fn into_job(self) -> Def {
        let info = JobDescriptor { name: J::NAME, size: J::SIZE, base: J::BASE };
        Def { job: JobDef { info, run: Arc::new(|host| Box::pin(inside::main::<J>(host))) }, on_end: None, secrets: J::SECRETS }
    }
}
impl IntoJob for Def {
    fn into_job(self) -> Def {
        self
    }
}

/// Lists jobs for [`AppJobs::jobs`]: `jobs![clean, convert.on_end(converted)]`.
#[macro_export]
macro_rules! jobs {
    ($($job:expr),* $(,)?) => {
        ::std::vec![$($crate::IntoJob::into_job($job)),*]
    };
}

/// Says that there may be something to do for a run.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Wake {
    pub job: String,
    pub id: String,
    /// The time this message was sent for, if it is the one that looks after the run.
    pub poll: Option<i64>,
}
impl Message for Wake {
    const QUEUE: &'static str = "job-wake";
    const MAX_ATTEMPTS: u32 = 10;
}

/// `App::new("shop").jobs(jobs![clean])`.
pub trait AppJobs {
    /// Registers all jobs of the app, in one call. Adds the table `job-runs`, the bucket `jobs`, the queue
    /// `job-wake` and the schedule `job-timers`.
    fn jobs(self, jobs: Vec<Def>) -> Self;
}
impl AppJobs for App {
    fn jobs(self, jobs: Vec<Def>) -> Self {
        for (i, d) in jobs.iter().enumerate() {
            let name = d.job.info.name;
            assert!(!jobs[..i].iter().any(|o| o.job.info.name == name), "two jobs are named `{name}`");
        }
        // only then the app needs an encryption key, which costs something on some clouds
        let table = if jobs.iter().any(|d| d.secrets) { Row::with_secrets() } else { Row::descriptor() };
        let app = jobs.iter().fold(self, |app, d| app.job(d.job.clone()));
        let defs: Arc<Vec<Def>> = Arc::new(jobs);
        let (reports, sweep, operate) = (defs.clone(), defs.clone(), defs.clone());
        app.on_operation("jobs", move |ctx, input| operate::run(operate.clone(), ctx, input))
            .tables(vec![table])
            .bucket::<Files>()
            .on_message(MessageHandlerDef::new::<Wake, _>("job-wake", move |ctx, m| {
                let defs = defs.clone();
                Box::pin(async move { follow::follow(&defs, &ctx, &m.job, &m.id, m.poll).await })
            }))
            .on_upload(UploadHandlerDef::new::<Files, _>("job-reports", REPORTS, move |ctx, file| {
                let defs = reports.clone();
                Box::pin(async move { follow::reported(&defs, &ctx, &file.key).await })
            }))
            // a run stays in the region that started it, so every region looks after its own
            .schedule(ScheduleDef::new(SCHEDULE, "*/10 * * * *", RunPolicy::EveryRegion, move |ctx, tick| {
                let defs = sweep.clone();
                Box::pin(async move { follow::sweep(&defs, &ctx, tick.deadline).await })
            }))
    }
}

/// What an app with jobs needs besides `rondine::prelude`.
pub mod prelude {
    pub use crate::{job, jobs, AppJobs, Info, Job, JobCtx, JobFn, JobMessage, JobWf};
    pub use rondine::prelude::*;
}
