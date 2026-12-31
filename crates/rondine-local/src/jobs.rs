//! Jobs on the developer's computer: each runs in this process, on a thread of its own, and uses the same links
//! as a container in a cloud.

use crate::blobs::SqliteBlobStore;
use crate::clock::Clock;
use crate::platform::{FetchHandler, LogHandler};
use async_trait::async_trait;
use futures::FutureExt;
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::RawRequest;
use rondine::jobs::{ContainerState, JobDef, JobHost, JobRunner, JobStart};
use rondine::{BoxFuture, Error, Result, Timestamp};
use std::collections::{BTreeMap, HashMap};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::watch;

/// How long a job may tidy up after it was asked to stop, as on Google Cloud.
const TIDY_UP: Duration = Duration::from_secs(10);

pub(crate) struct LocalJobs {
    pub defs: Vec<JobDef>,
    pub blobs: Arc<SqliteBlobStore>,
    pub clock: Clock,
    pub fetch_handler: Option<FetchHandler>,
    pub on_log: Option<LogHandler>,
    pub containers: Mutex<HashMap<String, Container>>,
}

pub(crate) struct Container {
    state: Arc<Mutex<ContainerState>>,
    stop: watch::Sender<bool>,
    kill: watch::Sender<bool>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

async fn raised(mut r: watch::Receiver<bool>) {
    // an error means that the runtime is gone, and then nobody asks
    if r.wait_for(|v| *v).await.is_err() {
        std::future::pending().await
    }
}

impl LocalJobs {
    /// Ends all containers at once, as if their machines had failed.
    pub fn kill_all(&self) -> usize {
        let running: Vec<_> = lock(&self.containers).values().filter(|c| *lock(&c.state) == ContainerState::Running).map(|c| (c.kill.clone(), c.state.clone())).collect();
        for (kill, state) in &running {
            // also if the job never lets go of its thread
            *lock(state) = ContainerState::Exited(Some(137));
            kill.send_replace(true);
        }
        running.len()
    }

    pub fn running(&self) -> usize {
        lock(&self.containers).values().filter(|c| *lock(&c.state) == ContainerState::Running).count()
    }
}

#[async_trait]
impl JobRunner for LocalJobs {
    async fn start(&self, start: JobStart) -> Result<String> {
        let def = self.defs.iter().find(|d| d.info.name == start.job).ok_or_else(|| Error::not_found(format!("there is no job `{}`", start.job)))?;
        let (stop, stopped) = watch::channel(false);
        let (kill, killed) = watch::channel(false);
        let state = Arc::new(Mutex::new(ContainerState::Running));
        let host = Host {
            env: start.env,
            blobs: self.blobs.clone(),
            clock: self.clock.clone(),
            fetch_handler: self.fetch_handler.clone(),
            on_log: self.on_log.clone(),
            stopped: stopped.clone(),
        };
        let (work, ended) = ((def.run)(Arc::new(host)), state.clone());
        let work = async move {
            let too_long = async {
                raised(stopped).await;
                tokio::time::sleep(TIDY_UP).await;
            };
            let code = tokio::select! {
                done = AssertUnwindSafe(work).catch_unwind() => if done.is_ok() { 0 } else { 101 },
                _ = raised(killed) => 137,
                _ = too_long => 137,
            };
            let mut state = lock(&ended);
            if *state == ContainerState::Running {
                *state = ContainerState::Exited(Some(code));
            }
        };
        // a job may compute for a long time without letting others go on
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || runtime.block_on(work));
        lock(&self.containers).insert(start.token.clone(), Container { state, stop, kill });
        Ok(start.token)
    }

    async fn state(&self, handle: &str) -> Result<ContainerState> {
        Ok(lock(&self.containers).get(handle).map_or(ContainerState::Gone, |c| *lock(&c.state)))
    }

    async fn stop(&self, handle: &str) -> Result<()> {
        if let Some(c) = lock(&self.containers).get(handle) {
            c.stop.send_replace(true);
        }
        Ok(())
    }
}

struct Host {
    env: BTreeMap<String, String>,
    blobs: Arc<SqliteBlobStore>,
    clock: Clock,
    fetch_handler: Option<FetchHandler>,
    on_log: Option<LogHandler>,
    stopped: watch::Receiver<bool>,
}

impl JobHost for Host {
    fn random(&self) -> [u8; 32] {
        let mut b = [0; 32];
        getrandom::getrandom(&mut b).expect("OS randomness");
        b
    }
    fn env(&self, name: &str) -> Option<String> {
        self.env.get(name).cloned()
    }
    fn send(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        // links to local files also work without a server, as in tests
        if let Some(path) = self.blobs.presigner.own_path(&req.url) {
            let (blobs, now) = (self.blobs.clone(), self.clock.now());
            return Box::pin(async move {
                let mut raw = RawRequest::new(req.method, &path).with_body(req.body);
                raw.headers = req.headers;
                let res = crate::serve::presigned(&blobs, now, raw).await;
                Ok(FetchResponse { status: res.status, headers: res.headers, body: res.body.collect().await? })
            });
        }
        match &self.fetch_handler {
            Some(h) => h(req),
            None => rondine_fetch::fetch(req),
        }
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn now(&self) -> Timestamp {
        self.clock.now()
    }
    fn stopping(&self) -> BoxFuture<'static, ()> {
        Box::pin(raised(self.stopped.clone()))
    }
    fn log(&self, line: &rondine::log::Line) {
        match &self.on_log {
            Some(f) => f(line),
            None => println!("{}", line.text()),
        }
    }
}
