//! What a crash, or an error, may cost: nothing that is promised "at least once".

use rondine::prelude::*;
use rondine_local::LocalRuntime;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

const START: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z
const MINUTE: Duration = Duration::from_secs(60);

/// How often the handlers ran, and what they are told to do. In a static of each test's own.
struct Script {
    runs: AtomicU32,
    /// The first so many runs never end; the "process" is killed meanwhile.
    hang: AtomicU32,
    /// So many runs after them fail.
    fail: AtomicU32,
}

impl Script {
    const fn new(hang: u32, fail: u32) -> Self {
        Script { runs: AtomicU32::new(0), hang: AtomicU32::new(hang), fail: AtomicU32::new(fail) }
    }
    async fn play(&self) -> Result<()> {
        let run = self.runs.fetch_add(1, SeqCst);
        let hang = self.hang.load(SeqCst);
        if run < hang {
            std::future::pending::<()>().await;
        }
        if run < hang + self.fail.load(SeqCst) {
            return Err(Error::internal("planned failure"));
        }
        Ok(())
    }
}

/// An own folder, deleted at the end.
struct Folder(std::path::PathBuf);

impl Folder {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!("rondine-crash-{}-{}", std::process::id(), N.fetch_add(1, SeqCst)));
        let _ = std::fs::remove_dir_all(&dir);
        Folder(dir)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn at(start: Duration) -> Timestamp {
    Timestamp::from_millis(START) + start
}

fn process(app: App, dir: &Path, start: Timestamp) -> LocalRuntime {
    LocalRuntime::builder(app).data_dir(dir).manual_clock(start).build().unwrap()
}

/// Runs `work` until the script has started once more, and kills it there.
async fn crash(script: &Script, work: impl std::future::Future) {
    let before = script.runs.load(SeqCst);
    let started = async {
        while script.runs.load(SeqCst) == before {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        biased;
        _ = work => panic!("the handler was to hang"),
        _ = started => {}
    }
}

static CRASHED: Script = Script::new(1, 0);
#[schedule(cron = "* * * * *")]
async fn crashed(_ctx: Ctx, _tick: Tick) -> Result<()> {
    CRASHED.play().await
}

#[tokio::test]
async fn a_schedule_cut_off_by_a_crash_runs_again() {
    let dir = Folder::new();
    let app = || App::new("crash").schedule(crashed);
    let rt = process(app(), &dir.0, at(Duration::ZERO));
    rt.process_schedules().await.unwrap();
    rt.advance(MINUTE);
    crash(&CRASHED, rt.process_schedules()).await;
    drop(rt);

    // back at once: the lost run is still reserved, and the next one not yet due
    let rt = process(app(), &dir.0, at(MINUTE + Duration::from_secs(59)));
    for _ in 0..5 {
        rt.process_schedules().await.unwrap();
        rt.advance(Duration::from_secs(1) / 10);
    }
    rt.advance(MINUTE * 2);
    rt.process_schedules().await.unwrap();
    // the lost one, and one for the two minutes since
    rt.process_schedules().await.unwrap();
    assert_eq!(CRASHED.runs.load(SeqCst), 3);
}

static FAILING: Script = Script::new(0, 1);
#[schedule(cron = "0 * * * *")]
async fn failing(_ctx: Ctx, _tick: Tick) -> Result<()> {
    FAILING.play().await
}

#[tokio::test]
async fn a_schedule_that_failed_runs_again() {
    let dir = Folder::new();
    let rt = process(App::new("crash").schedule(failing), &dir.0, at(Duration::ZERO));
    rt.process_schedules().await.unwrap();
    rt.advance(MINUTE * 60);
    rt.process_schedules().await.unwrap();
    rt.process_schedules().await.unwrap();
    assert_eq!(FAILING.runs.load(SeqCst), 1, "it waits before it tries again");
    rt.advance(MINUTE * 5);
    rt.process_schedules().await.unwrap();
    assert_eq!(FAILING.runs.load(SeqCst), 2);
    rt.advance(MINUTE * 5);
    rt.process_schedules().await.unwrap();
    assert_eq!(FAILING.runs.load(SeqCst), 2, "it worked, so that was the last time");
}

static HOPELESS: Script = Script::new(0, u32::MAX);
#[schedule(cron = "0 * * * *")]
async fn hopeless(_ctx: Ctx, _tick: Tick) -> Result<()> {
    HOPELESS.play().await
}

#[tokio::test]
async fn a_schedule_that_always_fails_is_given_up_until_its_next_time() {
    let dir = Folder::new();
    let rt = process(App::new("crash").schedule(hopeless), &dir.0, at(Duration::ZERO));
    rt.process_schedules().await.unwrap();
    rt.advance(MINUTE * 60);
    for _ in 0..50 {
        rt.process_schedules().await.unwrap();
        rt.advance(MINUTE);
    }
    let first = HOPELESS.runs.load(SeqCst);
    assert!((2..10).contains(&first), "{first} runs for one time");
    rt.advance(MINUTE * 10);
    rt.process_schedules().await.unwrap();
    assert_eq!(HOPELESS.runs.load(SeqCst), first + 1);
}

static POISON: Script = Script::new(u32::MAX, 0);
#[derive(Serialize, Deserialize, Message)]
#[message(queue = "poison", max_attempts = 3)]
struct Poison;
#[on_message]
async fn swallow(_ctx: Ctx, _m: Poison) -> Result<()> {
    POISON.play().await
}

#[tokio::test]
async fn a_message_that_crashes_the_process_is_set_aside() {
    let dir = Folder::new();
    let app = || App::new("crash").on_message(swallow);
    let mut now = Duration::ZERO;
    let rt = process(app(), &dir.0, at(now));
    rt.ctx().send(Poison).await.unwrap();
    drop(rt);
    for _ in 0..3 {
        now += MINUTE * 5;
        let rt = process(app(), &dir.0, at(now));
        crash(&POISON, rt.drain()).await;
    }
    let rt = process(app(), &dir.0, at(now + MINUTE * 5));
    tokio::time::timeout(Duration::from_secs(5), rt.drain()).await.expect("it was tried a fourth time").unwrap();
    assert_eq!(POISON.runs.load(SeqCst), 3);
    let dead = rt.dead_letters().unwrap();
    assert_eq!((dead.len(), dead[0].attempts), (1, 3));
}

#[derive(Clone, Serialize, Deserialize, Entity)]
#[entity(table = "notes", partition_key = id)]
struct Note {
    id: String,
}
static SLOW: Script = Script::new(u32::MAX, 0);
static NOTED: AtomicU32 = AtomicU32::new(0);
static QUICK: AtomicU32 = AtomicU32::new(0);
#[schedule(cron = "* * * * *")]
async fn slow(_ctx: Ctx, _tick: Tick) -> Result<()> {
    SLOW.play().await
}
#[schedule(cron = "* * * * *")]
async fn quick(_ctx: Ctx, _tick: Tick) -> Result<()> {
    QUICK.fetch_add(1, SeqCst);
    Ok(())
}
#[on_change]
async fn noted(_ctx: Ctx, _c: Change<Note>) -> Result<()> {
    NOTED.fetch_add(1, SeqCst);
    Ok(())
}

#[tokio::test]
async fn a_slow_schedule_holds_up_nothing_else() {
    let dir = Folder::new();
    let rt = Arc::new(process(App::new("crash").table::<Note>().on_change(noted).schedule(slow).schedule(quick), &dir.0, at(Duration::ZERO)));
    rt.process_schedules().await.unwrap();
    let background = tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_background().await }
    });
    rt.advance(MINUTE);
    let until = |what: &'static str, done: fn() -> bool| async move {
        for _ in 0..100 {
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{what}");
    };
    until("the slow schedule did not start", || SLOW.runs.load(SeqCst) == 1).await;
    rt.ctx().table::<Note>().insert(&Note { id: "a".into() }).await.unwrap();
    until("the change waits for the slow schedule", || NOTED.load(SeqCst) == 1).await;
    until("another schedule waits for the slow one", || QUICK.load(SeqCst) == 1).await;
    // the next minutes: the slow one still works, so it isn't started a second time
    rt.advance(MINUTE * 20);
    until("another schedule waits for the slow one", || QUICK.load(SeqCst) == 2).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(SLOW.runs.load(SeqCst), 1);
    background.abort();
}
