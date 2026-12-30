//! Jobs from the start to every end, on the local adapter.

use rondine::log::Level;
use rondine::ErrorKind;
use rondine_jobs::prelude::*;
use rondine_jobs::{Files, State, SCHEDULE};
use rondine_local::LocalRuntime;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Mutex;
use std::time::Duration;

#[derive(Bucket)]
#[bucket(name = "exports")]
struct Exports;

static ENDED: Mutex<BTreeMap<String, Vec<(State, u32)>>> = Mutex::new(BTreeMap::new());

/// Doubles the numbers of a file.
#[job(size = "large")]
async fn double(job: Job, header: String) -> Result<u64> {
    let mut rows = job.open("in.txt").await?;
    let mut out = job.create("out.txt").await?;
    out.write(format!("{header}\n")).await?;
    let mut sum = 0;
    while let Some(line) = rows.line().await? {
        let n: u64 = line.parse().map_err(|_| Error::invalid(format!("`{line}` is not a number")))?;
        sum += 2 * n;
        out.write(format!("{}\n", 2 * n)).await?;
    }
    out.finish().await?;
    job.log(Level::Info, "done");
    Ok(sum)
}
async fn doubled(_: Ctx, run: Info<u64>) -> Result<()> {
    ENDED.lock().unwrap().entry(run.id).or_default().push((run.state, run.attempt));
    Ok(())
}

/// Writes one file per step and waits after some of them.
#[job]
async fn steps(job: Job, mode: String) -> Result<Vec<u32>> {
    let first: u32 = job.checkpoint()?.unwrap_or(0);
    let mut seen = Vec::new();
    for n in first..4 {
        let mut f = job.create(&format!("{n}.txt")).await?;
        f.write(format!("step {n} in attempt {}", job.attempt())).await?;
        f.finish().await?;
        job.save_checkpoint(&(n + 1)).await?;
        seen.push(n);
        if n == 1 && job.attempt() == 1 {
            match mode.as_str() {
                "error" => return Err(Error::invalid("no such option")),
                "panic" => panic!("a mistake"),
                "tidy" => {
                    job.stopping().await;
                    job.save_checkpoint(&3).await?;
                    return Ok(seen);
                }
                "hang" => std::future::pending().await,
                _ => {}
            }
        }
    }
    let mut old = job.open("0.txt").await?;
    assert_eq!(old.read_all().await?, b"step 0 in attempt 1");
    Ok(seen)
}

fn runtime() -> LocalRuntime {
    let app = App::new("jobs").bucket::<Exports>().jobs(jobs![double.on_end(doubled), steps]);
    LocalRuntime::builder(app).in_memory().manual_clock(Timestamp::from_millis(1_800_000_000_000)).on_log(|_| ()).build().unwrap()
}
async fn until(rt: &LocalRuntime, id: &str, what: impl Fn(&Info<Vec<u32>>) -> bool) -> Info<Vec<u32>> {
    for _ in 0..1000 {
        rt.drain().await.unwrap();
        let i = rt.ctx().job(steps).get(id).await.unwrap().unwrap();
        if what(&i) {
            return i;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("{id} takes too long");
}
/// Lets time pass until the run has ended.
async fn ended(rt: &LocalRuntime, id: &str) -> Info<Vec<u32>> {
    for _ in 0..200 {
        rt.drain().await.unwrap();
        let i = rt.ctx().job(steps).get(id).await.unwrap().unwrap();
        if i.state.is_ended() {
            return i;
        }
        rt.advance(5.seconds());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("{id} does not end");
}
async fn keys(rt: &LocalRuntime) -> Vec<String> {
    rt.ctx().bucket::<Files>().list("", None).await.unwrap().items.into_iter().map(|f| f.key).collect()
}

#[tokio::test]
async fn files_in_files_out() {
    let rt = runtime();
    let exports = rt.ctx().bucket::<Exports>();
    // more than one part, and lines that cross the pieces in which it is read
    let numbers: Vec<u64> = (0..3_000_000).collect();
    let text: String = numbers.iter().map(|n| format!("{n}\n")).collect();
    let input = exports.put("numbers.txt", text).await.unwrap();
    let to = BlobRef { bucket: "exports".into(), key: "doubled.txt".into() };
    let from = BlobRef { bucket: "exports".into(), key: input.key };
    let client = rt.ctx().job(double);
    let plan = || double.input(&"result".to_owned()).file_in("in.txt", &from);
    client.start_plan("a-1", plan().file_out("out.txt", &to)).await.unwrap();
    client.start_plan("a-2", plan()).await.unwrap();
    assert_eq!(client.start_plan("a-1", plan()).await.unwrap_err().kind(), ErrorKind::Conflict);
    rt.drain_jobs().await.unwrap();

    let want: String = std::iter::once("result\n".to_owned()).chain(numbers.iter().map(|n| format!("{}\n", 2 * n))).collect();
    let sum = numbers.iter().sum::<u64>() * 2;
    for id in ["a-1", "a-2"] {
        let i = client.get(id).await.unwrap().unwrap();
        assert_eq!((i.state, i.output, i.attempt, &i.error), (State::Completed, Some(sum), 1, &None));
        assert_eq!(ENDED.lock().unwrap()[id], [(State::Completed, 1)]);
        let file = i.file("out.txt").unwrap();
        assert_eq!(file.bucket, if id == "a-1" { "exports" } else { "jobs" });
        let stored = rt.ctx().platform().blobs().get(&file.bucket, &file.key).await.unwrap().unwrap();
        assert!(stored.bytes == want.as_bytes());
    }
    // nothing is left but the output
    assert_eq!(keys(&rt).await, ["files/double/a-2/out.txt"]);
    assert_eq!(client.again("a-1").await.unwrap_err().kind(), ErrorKind::Conflict);
    client.clean_up("a-1").await.unwrap();
    client.clean_up("a-2").await.unwrap();
    assert!(keys(&rt).await.is_empty());
    assert!(exports.head("doubled.txt").await.unwrap().is_some());
    assert!(client.get("a-2").await.unwrap().unwrap().file("out.txt").is_err());
    assert!(client.get("a-1").await.unwrap().unwrap().file("out.txt").is_ok());
}

#[tokio::test]
async fn errors() {
    let rt = runtime();
    let client = rt.ctx().job(double);
    rt.ctx().bucket::<Exports>().put("bad.txt", "1\ntwo\n").await.unwrap();
    rt.ctx().bucket::<Exports>().put("empty.txt", "").await.unwrap();
    let file = |key: &str| BlobRef { bucket: "exports".into(), key: key.into() };
    for (id, f) in [("e-bad", "bad.txt"), ("e-missing", "missing.txt"), ("e-empty", "empty.txt")] {
        client.start_plan(id, double.input(&"x".to_owned()).file_in("in.txt", &file(f))).await.unwrap();
    }
    client.start("e-none", &"x".to_owned()).await.unwrap();
    rt.drain_jobs().await.unwrap();
    for (id, kind, text) in [("e-bad", "Invalid", "`two` is not a number"), ("e-missing", "NotFound", "does not exist"), ("e-none", "NotFound", "has no file")] {
        let i = client.get(id).await.unwrap().unwrap();
        let e = i.error.unwrap();
        assert_eq!((i.state, e.kind.as_str()), (State::Failed, kind), "{id}: {e:?}");
        assert!(e.message.contains(text), "{e:?}");
        assert!(i.files.is_empty());
    }
    assert_eq!(client.get("e-empty").await.unwrap().unwrap().output, Some(0));

    for id in ["", ".", "a/b", "ä", &"x".repeat(201)] {
        assert_eq!(client.start(id, &String::new()).await.unwrap_err().kind(), ErrorKind::Invalid, "{id}");
    }
    let large = client.start("large", &"x".repeat(400_000)).await.unwrap_err();
    assert_eq!(large.kind(), ErrorKind::LimitExceeded);
    assert!(client.get("large").await.unwrap().is_none());
    assert_eq!(client.cancel("nobody", "").await.unwrap_err().kind(), ErrorKind::NotFound);
    client.clean_up("nobody").await.unwrap();
}

#[tokio::test]
async fn goes_on_from_the_checkpoint() {
    for (mode, state) in [("error", State::Failed), ("panic", State::Failed), ("hang", State::Interrupted)] {
        let rt = runtime();
        let client = rt.ctx().job(steps);
        client.start(mode, &mode.to_owned()).await.unwrap();
        if mode == "hang" {
            until(&rt, mode, |i| i.files.len() == 2).await;
            tokio::time::sleep(Duration::from_millis(100)).await; // the second checkpoint
            rt.drain().await.unwrap();
            assert_eq!(client.again(mode).await.unwrap_err().kind(), ErrorKind::Conflict);
            assert_eq!(rt.kill_jobs(), 1);
        }
        let i = ended(&rt, mode).await;
        assert_eq!((i.state, i.files.len(), i.output), (state, 2, None), "{mode}: {:?}", i.error);
        client.again(mode).await.unwrap();
        rt.drain_jobs().await.unwrap();
        let i = client.get(mode).await.unwrap().unwrap();
        assert_eq!((i.state, i.attempt, i.output, i.files.len(), i.error), (State::Completed, 2, Some(vec![2, 3]), 4, None), "{mode}");
    }
}

#[tokio::test]
async fn cancelled_and_timed_out() {
    let rt = runtime();
    let client = rt.ctx().job(steps);
    client.start("c", &"tidy".to_owned()).await.unwrap();
    client.start_plan("t", steps.input(&"tidy".to_owned()).timeout(10.minutes())).await.unwrap();
    client.start("early", &"tidy".to_owned()).await.unwrap();
    client.cancel("early", "a mistake").await.unwrap();
    until(&rt, "c", |i| i.files.len() == 2).await;
    until(&rt, "t", |i| i.files.len() == 2).await;
    client.cancel("c", "not needed").await.unwrap();
    client.cancel("c", "again").await.unwrap();
    let i = ended(&rt, "c").await;
    assert_eq!((i.state, i.error.unwrap().message, i.output), (State::Cancelled, "not needed".into(), None));
    assert_eq!(client.cancel("c", "").await.unwrap_err().kind(), ErrorKind::Conflict);
    assert_eq!(client.get("t").await.unwrap().unwrap().state, State::Running);
    let i = ended(&rt, "t").await;
    assert_eq!(i.state, State::TimedOut);
    let took = i.finished.unwrap().millis_since(i.started) / 1000;
    assert!((600..700).contains(&took), "{took}");
    assert_eq!(ended(&rt, "early").await.state, State::Cancelled);

    // what it saved while it was asked to stop counts
    client.again("c").await.unwrap();
    rt.drain_jobs().await.unwrap();
    assert_eq!(client.get("c").await.unwrap().unwrap().output, Some(vec![3]));
}

#[tokio::test]
async fn a_lost_message_is_replaced() {
    let rt = runtime();
    // the run is there, but its message never was
    let client = rt.ctx().job(steps);
    client.start("s", &"hang".to_owned()).await.unwrap();
    until(&rt, "s", |i| i.files.len() == 2).await;
    rt.kill_jobs();
    let wakes = rt.dead_letters().unwrap().len();
    rt.advance(20.minutes());
    rt.tick(SCHEDULE).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!((client.get("s").await.unwrap().unwrap().state, wakes), (State::Interrupted, 0));
}

static TRIES: AtomicU32 = AtomicU32::new(0);
#[job]
async fn quick(_: Job, n: u32) -> Result<u32> {
    Ok(n + 1)
}
async fn quick_ended(_: Ctx, run: Info<u32>) -> Result<()> {
    assert_eq!(run.output, Some(2));
    if TRIES.fetch_add(1, SeqCst) < 2 { Err(Error::unavailable("not yet")) } else { Ok(()) }
}

#[tokio::test]
async fn on_end_is_repeated() {
    let app = App::new("jobs").jobs(jobs![quick.on_end(quick_ended)]);
    let rt = LocalRuntime::builder(app).in_memory().manual_clock(Timestamp::from_millis(1_800_000_000_000)).on_log(|_| ()).build().unwrap();
    rt.ctx().job(quick).start("q", &1).await.unwrap();
    rt.drain_jobs().await.unwrap();
    for _ in 0..10 {
        rt.advance(10.minutes());
        rt.tick(SCHEDULE).await.unwrap();
        rt.drain().await.unwrap();
    }
    assert_eq!(TRIES.load(SeqCst), 3);
    assert!(rt.ctx().platform().jobs().unwrap().state("unknown").await.is_ok());
}

#[tokio::test]
async fn the_command_line_asks() {
    use rondine::operate::Operation;
    use rondine_jobs::{Ask, Details, Summary};
    let app = App::new("jobs").bucket::<Exports>().jobs(jobs![double.on_end(doubled), steps]);
    let rt = LocalRuntime::builder(app.clone()).in_memory().on_log(|_| ()).build().unwrap();
    let ask = async |a: Ask| app.handle_operation(rt.ctx(), Operation { name: "jobs".into(), input: serde_json::to_value(a).unwrap() }).await.into_result();
    let which = || ("steps".to_owned(), "x".to_owned());
    rt.ctx().job(steps).start("x", &"error".to_owned()).await.unwrap();
    rt.ctx().job(steps).start("y", &"tidy".to_owned()).await.unwrap();
    until(&rt, "x", |i| i.state == State::Failed).await;
    until(&rt, "y", |i| i.files.len() == 2).await;

    let list: Vec<Summary> = serde_json::from_value(ask(Ask::List { job: None, running: false, limit: 10 }).await.unwrap()).unwrap();
    let ids: Vec<_> = list.iter().map(|r| (r.id.as_str(), r.state)).collect();
    assert_eq!(ids, [("y", State::Running), ("x", State::Failed)]);
    let list: Vec<Summary> = serde_json::from_value(ask(Ask::List { job: Some("steps".into()), running: true, limit: 10 }).await.unwrap()).unwrap();
    assert_eq!(list.len(), 1);

    let (job, id) = which();
    let d: Details = serde_json::from_value(ask(Ask::Show { job, id, contents: true }).await.unwrap()).unwrap();
    assert_eq!((d.files.len(), d.input, d.checkpoint, d.output), (2, Some("error".into()), Some(2.into()), None));
    let (job, id) = which();
    let d: Details = serde_json::from_value(ask(Ask::Show { job, id, contents: false }).await.unwrap()).unwrap();
    assert_eq!((d.input, d.checkpoint), (None, None));

    ask(Ask::Cancel { job: "steps".into(), id: "y".into(), reason: "enough".into() }).await.unwrap();
    for _ in 0..100 {
        let (job, id) = which();
        match ask(Ask::Again { job, id }).await {
            Err(e) if e.kind() == ErrorKind::Unavailable => rt.drain().await.unwrap(),
            done => {
                done.unwrap();
                break;
            }
        };
    }
    rt.drain_jobs().await.unwrap();
    until(&rt, "x", |i| i.state == State::Completed).await;
    let (job, id) = which();
    ask(Ask::CleanUp { job, id }).await.unwrap();
    assert!(keys(&rt).await.iter().all(|k| !k.starts_with("files/steps/x/")));
    assert!(ask(Ask::Again { job: "other".into(), id: "x".into() }).await.unwrap_err().message().contains("double, steps"));
}
