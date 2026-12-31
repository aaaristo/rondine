//! Messages to a running job, on the local adapter.

use rondine::ErrorKind;
use rondine_jobs::prelude::*;
use rondine_jobs::{Files, State};
use rondine_local::LocalRuntime;
use rondine_workflows::prelude::*;
use serde::{Deserialize, Serialize};
use std::future::IntoFuture;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Command {
    Add(u32),
    /// An answer that is an error.
    Refuse,
    Large,
    /// Gets no reply.
    Forget,
    Twice,
    Slow(u64),
    Crash,
    /// Ends the job right after the reply.
    Close,
}
impl JobMessage for Command {
    type Reply = String;
}
/// Something that `counter` doesn't understand.
#[derive(Serialize, Deserialize)]
struct Other {
    x: u32,
}
impl JobMessage for Other {
    type Reply = String;
}
/// Expects another answer.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Wrong {
    Add(u32),
}
impl JobMessage for Wrong {
    type Reply = Vec<u32>;
}

/// Adds numbers until nothing comes for `idle` milliseconds.
#[job]
async fn counter(job: Job, idle: u64) -> Result<u32> {
    let mut sum = 0;
    while let Some(m) = job.next_message::<Command>(Duration::from_millis(idle)).await? {
        match m.message() {
            Command::Add(n) => {
                sum += n;
                m.reply(Ok(format!("{sum} in attempt {}", job.attempt()))).await?;
            }
            Command::Refuse => m.reply(Err(Error::not_found("no such button"))).await?,
            Command::Large => m.reply(Ok("x".repeat(400_000))).await?,
            Command::Forget => {}
            Command::Twice => {
                m.reply(Ok("first".into())).await?;
                assert_eq!(m.reply(Ok("second".into())).await.unwrap_err().kind(), ErrorKind::Conflict);
            }
            Command::Slow(ms) => {
                job.sleep(Duration::from_millis(*ms)).await;
                m.reply(Ok("done".into())).await?;
            }
            Command::Crash => panic!("a mistake"),
            Command::Close => {
                m.reply(Ok("bye".into())).await?;
                break;
            }
        }
    }
    Ok(sum)
}

/// A session that a workflow controls, one step for each message.
#[workflow]
async fn agent(wf: Wf, _: ()) -> Result<String> {
    let id = format!("session-{}", wf.id());
    let start = id.clone();
    wf.step("open", move |s| { let id = start.clone(); async move { s.job(counter).start_once(&id, counter.input(&60_000)).await } }).await?;
    let mut last = String::new();
    for n in 1..=3u32 {
        let id = id.clone();
        last = wf.step(&format!("add {n}"), move |s| { let id = id.clone(); async move { s.job(counter).ask(&id, &format!("add-{n}"), &Command::Add(n)).await } }).await?;
    }
    wf.step("close", move |s| { let id = id.clone(); async move { s.job(counter).ask(&id, "close", &Command::Close).await } }).await?;
    Ok(last)
}

async fn runtime() -> LocalRuntime {
    let app = App::new("messages").jobs(jobs![counter]).workflows(workflows![agent]);
    let rt = LocalRuntime::builder(app).in_memory().on_log(|_| ()).build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    rt
}
async fn ended(rt: &LocalRuntime, id: &str) -> Info<u32> {
    for _ in 0..2000 {
        let i = rt.ctx().job(counter).get(id).await.unwrap().unwrap();
        if i.state.is_ended() {
            return i;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{id} does not end");
}
async fn left(rt: &LocalRuntime) -> Vec<String> {
    // the files are deleted just after the end
    let mut keys = Vec::new();
    for _ in 0..200 {
        keys = rt.ctx().bucket::<Files>().list("", None).await.unwrap().items.into_iter().map(|f| f.key).collect();
        if keys.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    keys
}

#[tokio::test]
async fn questions_and_answers() {
    let rt = runtime().await;
    let c = rt.ctx().job(counter);
    assert!(c.start_once("a", counter.input(&60_000)).await.unwrap());
    assert!(!c.start_once("a", counter.input(&60_000)).await.unwrap());
    // while it is still starting
    assert_eq!(c.ask("a", "1", &Command::Add(1)).await.unwrap(), "1 in attempt 1");
    assert_eq!(c.ask("a", "2", &Command::Add(2)).await.unwrap(), "3 in attempt 1");
    // the same key again: the same answer and no second effect, also after others
    assert_eq!(c.ask("a", "1", &Command::Add(1)).await.unwrap(), "1 in attempt 1");
    assert_eq!(c.ask("a", "1", &Command::Add(7)).await.unwrap_err().kind(), ErrorKind::Conflict);
    assert_eq!(c.ask("a", "3", &Command::Add(3)).await.unwrap(), "6 in attempt 1");

    for _ in 0..2 {
        let e = c.ask("a", "refuse", &Command::Refuse).await.unwrap_err();
        assert_eq!((e.kind(), e.message()), (ErrorKind::NotFound, "no such button"));
    }
    assert_eq!(c.ask("a", "large", &Command::Large).await.unwrap_err().kind(), ErrorKind::LimitExceeded);
    assert_eq!(c.ask("a", "twice", &Command::Twice).await.unwrap(), "first");
    assert_eq!(c.ask("a", "other", &Other { x: 1 }).await.unwrap_err().kind(), ErrorKind::Invalid);
    let e = c.ask("a", "wrong", &Wrong::Add(4)).await.unwrap_err();
    assert!(e.message().contains("does not fit its type"), "{e}");

    // its answer comes with the next call
    assert_eq!(c.ask("a", "forget", &Command::Forget).await.unwrap_err().message(), "the job did not answer this message");

    // not yet
    let slow = Command::Slow(1500);
    let e = c.ask("a", "slow", &slow).wait(Duration::from_millis(300)).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Unavailable, "{e}");
    assert_eq!(c.ask("a", "slow", &slow).await.unwrap(), "done");

    assert_eq!(c.ask("a", "bye", &Command::Close).await.unwrap(), "bye");
    let i = ended(&rt, "a").await;
    assert_eq!((i.state, i.output), (State::Completed, Some(10)), "{:?}", i.error);
    assert!(left(&rt).await.is_empty(), "{:?}", left(&rt).await);
    // old answers stay, new questions come too late
    assert_eq!(c.ask("a", "bye", &Command::Close).await.unwrap(), "bye");
    assert_eq!(c.ask("a", "late", &Command::Close).await.unwrap_err().kind(), ErrorKind::Conflict);
    assert_eq!(c.ask("nobody", "1", &Command::Close).await.unwrap_err().kind(), ErrorKind::NotFound);
    for key in ["", "a/b", ".", "ä"] {
        assert_eq!(c.ask("a", key, &Command::Close).await.unwrap_err().kind(), ErrorKind::Invalid);
    }
}

#[tokio::test]
async fn many_at_the_same_time() {
    let rt = runtime().await;
    let c = rt.ctx().job(counter);
    c.start("m", &60_000).await.unwrap();
    let keys: Vec<String> = (0..12).map(|n| format!("k{n}")).collect();
    // everything twice
    let add = Command::Add(1);
    let mut got = futures::future::try_join_all(keys.iter().chain(&keys).map(|k| c.ask("m", k, &add).into_future())).await.unwrap();
    assert_eq!(got[..12], got[12..]);
    got.truncate(12);
    got.sort_by_key(|a| a.split(' ').next().unwrap().parse::<u32>().unwrap());
    assert_eq!(got, (1..=12).map(|n| format!("{n} in attempt 1")).collect::<Vec<_>>());

    // no more than 16 wait
    let slow = c.ask("m", "slow", &Command::Slow(3000)).into_future();
    let others = (0..20).map(|n| { let (c, add) = (c.clone(), add.clone()); async move { c.ask("m", &format!("n{n}"), &add).wait(Duration::from_millis(500)).await } });
    let (slow, others) = futures::join!(slow, futures::future::join_all(others));
    assert_eq!(slow.unwrap(), "done");
    let full = others.iter().filter(|r| r.as_ref().is_err_and(|e| e.message().contains("already wait"))).count();
    assert!((4..=5).contains(&full), "{others:?}");
}

#[tokio::test]
async fn a_session_ends_when_nobody_asks() {
    let rt = runtime().await;
    let c = rt.ctx().job(counter);
    c.start("i", &3000).await.unwrap();
    c.ask("i", "1", &Command::Add(5)).await.unwrap();
    let i = ended(&rt, "i").await;
    assert_eq!((i.state, i.output), (State::Completed, Some(5)));
}

#[tokio::test]
async fn nothing_is_repeated_after_a_crash() {
    let rt = runtime().await;
    let c = rt.ctx().job(counter);
    c.start_plan("c", counter.input(&60_000).attempts(2)).await.unwrap();
    c.ask("c", "1", &Command::Add(5)).await.unwrap();
    let crash = async || c.ask("c", "crash", &Command::Crash).await.unwrap_err();
    let e = crash().await;
    assert_eq!(e.kind(), ErrorKind::Conflict, "{e}");
    // the next attempt starts from nothing and doesn't get the message again
    let mut next = c.ask("c", "2", &Command::Add(1)).await;
    while next.as_ref().is_err_and(|e| e.kind() == ErrorKind::Unavailable) {
        tokio::time::sleep(Duration::from_millis(20)).await;
        next = c.ask("c", "2", &Command::Add(1)).await;
    }
    assert_eq!(next.unwrap(), "1 in attempt 2");
    assert_eq!(crash().await.kind(), ErrorKind::Conflict);
    assert_eq!(c.ask("c", "1", &Command::Add(5)).await.unwrap(), "5 in attempt 1");
    c.cancel("c", "enough").await.unwrap();
    assert_eq!(c.ask("c", "3", &Command::Add(1)).await.unwrap_err().kind(), ErrorKind::Conflict);
    assert_eq!(ended(&rt, "c").await.state, State::Cancelled);
}

#[tokio::test]
async fn a_workflow_controls_a_session() {
    let rt = runtime().await;
    let w = rt.ctx().workflow(agent);
    w.start("w", &()).await.unwrap();
    for _ in 0..2000 {
        let i = w.get("w").await.unwrap().unwrap();
        if i.state.is_finished() {
            assert_eq!((i.output.as_deref(), i.error), (Some("6 in attempt 1"), None));
            assert_eq!(ended(&rt, "session-w").await.output, Some(6));
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the workflow does not end");
}
