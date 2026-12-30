//! Jobs that a workflow waits for, and attempts that Rondine makes by itself.

use rondine_jobs::prelude::*;
use rondine_jobs::{Files, State, SCHEDULE};
use rondine_local::LocalRuntime;
use rondine_workflows::prelude::*;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Mutex;
use std::time::Duration;

static FIXED: AtomicBool = AtomicBool::new(false);
static ENDS: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[job]
async fn count(job: Job, mode: String) -> Result<u32> {
    let mut f = job.create("log.txt").await?;
    f.write(format!("{mode} {}", job.attempt())).await?;
    f.finish().await?;
    match mode.as_str() {
        "broken" if job.attempt() < 3 => Err(Error::unavailable("not yet")),
        "wrong" if !FIXED.load(SeqCst) => Err(Error::invalid("a wrong row")),
        "hang" if job.attempt() == 1 => std::future::pending().await,
        "wait" => {
            job.stopping().await;
            Ok(0)
        }
        _ => Ok(job.attempt()),
    }
}
async fn counted(_: Ctx, run: Info<u32>) -> Result<()> {
    ENDS.lock().unwrap().push(run.id);
    Ok(())
}

#[workflow]
async fn import(wf: Wf, mode: String) -> Result<String> {
    if mode == "round" && wf.round() == 0 {
        let wait = count.input(&"wait".to_owned());
        futures::future::select(wf.job("count", wait), wf.sleep("a moment", 60.seconds())).await;
        return wf.restart(&mode);
    }
    let done = wf.job("count", count.input(&mode).attempts(3)).await?;
    let (file, id) = (done.file("log.txt")?.clone(), done.id.clone());
    let text = wf.step("read", move |s| { let file = file.clone(); async move {
        Ok(String::from_utf8_lossy(&s.bucket::<Files>().get(&file).await?.bytes).into_owned())
    }}).await?;
    wf.step("clean up", move |s| { let id = id.clone(); async move { s.job(count).clean_up(&id).await } }).await?;
    Ok(format!("{text}, {:?}", done.output))
}

fn runtime() -> LocalRuntime {
    let app = App::new("jobs").jobs(jobs![count.on_end(counted)]).workflows(workflows![import]);
    LocalRuntime::builder(app).in_memory().manual_clock(Timestamp::from_millis(1_800_000_000_000)).on_log(|_| ()).build().unwrap()
}
/// Time passes until `done`.
async fn until(rt: &LocalRuntime, what: &str, done: impl AsyncFn() -> bool) {
    for _ in 0..500 {
        rt.drain().await.unwrap();
        if done().await {
            return;
        }
        rt.advance(5.seconds());
        rt.tick(rondine_workflows::SCHEDULE).await.unwrap();
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    panic!("{what} takes too long");
}
async fn state(rt: &LocalRuntime, id: &str) -> rondine_workflows::State {
    rt.ctx().workflow(import).get(id).await.unwrap().unwrap().state
}
async fn files(rt: &LocalRuntime) -> Vec<String> {
    rt.ctx().bucket::<Files>().list("", None).await.unwrap().items.into_iter().map(|f| f.key).collect()
}

#[tokio::test]
async fn a_workflow_waits_for_a_job() {
    let rt = runtime();
    let w = rt.ctx().workflow(import);
    for (mode, want) in [("simple", "simple 1, Some(1)"), ("broken", "broken 3, Some(3)"), ("hang", "hang 2, Some(2)")] {
        // characters that a job ID can't have
        let id = format!("{mode} ü/1");
        w.start(&id, &mode.to_owned()).await.unwrap();
        if mode == "hang" {
            until(&rt, mode, async || files(&rt).await.iter().any(|f| f.starts_with("files/"))).await;
            rt.kill_jobs();
        }
        until(&rt, mode, async || state(&rt, &id).await.is_finished()).await;
        assert_eq!(w.get(&id).await.unwrap().unwrap().output.as_deref(), Some(want));
    }
    assert_eq!(files(&rt).await, Vec::<String>::new());
    // once per run, not per attempt
    assert_eq!(ENDS.lock().unwrap().iter().filter(|id| id.contains("___1-")).count(), 3);
}

#[tokio::test]
async fn a_retried_workflow_retries_its_job() {
    let rt = runtime();
    let w = rt.ctx().workflow(import);
    w.start("w", &"wrong".to_owned()).await.unwrap();
    until(&rt, "failing", async || state(&rt, "w").await == rondine_workflows::State::Failed).await;
    assert_eq!(w.get("w").await.unwrap().unwrap().error.unwrap().message, "a wrong row");
    FIXED.store(true, SeqCst);
    w.retry("w").await.unwrap();
    until(&rt, "the retry", async || state(&rt, "w").await == rondine_workflows::State::Completed).await;
    // a permanent error isn't tried again by itself
    assert_eq!(w.get("w").await.unwrap().unwrap().output.as_deref(), Some("wrong 2, Some(2)"));
}

#[tokio::test]
async fn jobs_end_with_their_workflow() {
    let rt = runtime();
    let w = rt.ctx().workflow(import);
    w.start("c", &"wait".to_owned()).await.unwrap();
    until(&rt, "starting", async || rt.running_jobs() == 1).await;
    w.cancel("c", "enough").await.unwrap();
    until(&rt, "cancelling", async || rt.running_jobs() == 0).await;

    // the next round has its own job
    w.start("r", &"round".to_owned()).await.unwrap();
    until(&rt, "the second round", async || state(&rt, "r").await.is_finished()).await;
    assert_eq!(w.get("r").await.unwrap().unwrap().output.as_deref(), Some("round 1, Some(1)"));
    until(&rt, "ending the first job", async || rt.running_jobs() == 0).await;
}

#[tokio::test]
async fn attempts_without_a_workflow() {
    let rt = runtime();
    let client = rt.ctx().job(count);
    client.start_plan("two", count.input(&"broken".to_owned()).attempts(2)).await.unwrap();
    until(&rt, "failing", async || client.get("two").await.unwrap().unwrap().state.is_ended()).await;
    let i = client.get("two").await.unwrap().unwrap();
    assert_eq!((i.state, i.attempt), (State::Failed, 2));
    // it is asked for again, so it may take two more
    client.again("two").await.unwrap();
    until(&rt, "the third", async || client.get("two").await.unwrap().unwrap().state.is_ended()).await;
    assert_eq!(client.get("two").await.unwrap().unwrap().output, Some(3));
    rt.tick(SCHEDULE).await.unwrap();
}
