//! The program in the container of a job. It is the same on every cloud: a Linux program that gets one link and
//! needs no permissions.

use crate::client;
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::jobs::{JobHost, JOB_VAR};
use rondine::log::{Level, Line};
use rondine::{App, BoxFuture, Error, Result, Timestamp};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

/// Runs the job named in `RONDINE_JOB` to its end. The `main` of the container.
pub fn run(app: App) {
    if let Err(e) = work(&app) {
        eprintln!("rondine: {e}");
        std::process::exit(1);
    }
}

fn work(app: &App) -> std::result::Result<(), String> {
    let name = std::env::var(JOB_VAR).map_err(|_| format!("{JOB_VAR} is not set; this program runs in the container of a job"))?;
    let job = app.job_defs().iter().find(|j| j.info.name == name).ok_or_else(|| format!("the app has no job `{name}`"))?;
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
    rt.block_on(async {
        let (ask, asked) = watch::channel(false);
        let signals = signals().map_err(|e| format!("cannot listen for signals: {e}"))?;
        tokio::spawn(async move {
            signals.await;
            ask.send_replace(true);
        });
        (job.run)(Arc::new(Container { asked })).await;
        Ok(())
    })
}

#[cfg(unix)]
fn signals() -> std::io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let (mut term, mut int) = (signal(SignalKind::terminate())?, signal(SignalKind::interrupt())?);
    Ok(async move {
        tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} }
    })
}
#[cfg(not(unix))]
fn signals() -> std::io::Result<impl Future<Output = ()>> {
    Ok(async { drop(tokio::signal::ctrl_c().await) })
}

struct Container {
    asked: watch::Receiver<bool>,
}

impl JobHost for Container {
    fn random(&self) -> [u8; 32] {
        let mut b = [0; 32];
        getrandom::getrandom(&mut b).expect("OS randomness");
        b
    }
    fn env(&self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }
    fn send(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        Box::pin(async move {
            // whoever has the whole link can use it, so it must not get into logs
            let place = req.url.split('?').next().unwrap_or_default().to_owned();
            let fail = |e: reqwest::Error| Error::unavailable(format!("request to {place} failed: {}", causes(&e.without_url())));
            let sent = client(req.follow_redirects).request(req.method, &req.url).headers(req.headers).body(req.body).timeout(req.timeout).send();
            let res = sent.await.map_err(fail)?;
            let (status, headers) = (res.status(), res.headers().clone());
            Ok(FetchResponse { status, headers, body: res.bytes().await.map_err(fail)? })
        })
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64))
    }
    fn stopping(&self) -> BoxFuture<'static, ()> {
        let mut asked = self.asked.clone();
        Box::pin(async move {
            if asked.wait_for(|a| *a).await.is_err() {
                std::future::pending().await
            }
        })
    }
    /// One line of JSON that `rondine logs` understands; `severity` and `time` are for Google Cloud.
    fn log(&self, line: &Line) {
        let severity = match line.level {
            Level::Warn => "WARNING".to_owned(),
            l => l.as_str().to_uppercase(),
        };
        let mut v = serde_json::to_value(line).unwrap_or_default();
        v["severity"] = severity.into();
        v["time"] = line.time.to_string().into();
        println!("{v}");
    }
}

fn causes(e: &dyn std::error::Error) -> String {
    let mut text = e.to_string();
    let mut next = e.source();
    while let Some(e) = next {
        text = format!("{text}: {e}");
        next = e.source();
    }
    text
}
