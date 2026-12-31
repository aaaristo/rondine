//! The patterns workflows are for, on the local target with a clock the test controls.

use futures::future::{select, Either};
use rondine_local::LocalRuntime;
use rondine_workflows::prelude::*;
use rondine_workflows::{testing, Client, History, State, Workflow, SCHEDULE};
use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What the steps did, by test. Steps have no other way to be observed from outside.
static DONE: Mutex<BTreeMap<String, Vec<String>>> = Mutex::new(BTreeMap::new());

fn did(s: &StepCtx, what: impl ToString) {
    let run = s.key().split('/').nth(1).unwrap().to_owned();
    DONE.lock().unwrap_or_else(|p| p.into_inner()).entry(run).or_default().push(what.to_string());
}
fn done(run: &str) -> Vec<String> {
    DONE.lock().unwrap_or_else(|p| p.into_inner()).get(run).cloned().unwrap_or_default()
}

fn runtime(app: App) -> LocalRuntime {
    LocalRuntime::builder(app).in_memory().manual_clock(Timestamp::from_millis(1_800_000_000_000)).build().unwrap()
}

/// Lets `d` pass like the cloud does: messages when they are due, and the schedule every 10 minutes.
async fn pass(rt: &LocalRuntime, d: Duration) {
    let mut left = d;
    rt.drain().await.unwrap();
    while !left.is_zero() {
        // long waits in larger jumps, but the last hour exactly
        let jump = if left > 2.hours() { left - 1.hours() } else { left.min(10.minutes()) };
        rt.advance(jump);
        left -= jump;
        rt.tick(SCHEDULE).await.unwrap();
        rt.drain().await.unwrap();
    }
}

async fn result<W: Workflow>(rt: &LocalRuntime, w: W, id: &str) -> (State, Option<W::Output>, String) {
    let i = client(rt, w).get(id).await.unwrap().unwrap();
    (i.state, i.output, i.error.map(|e| e.message).unwrap_or_default())
}
fn client<W: Workflow>(rt: &LocalRuntime, w: W) -> Client<W> {
    rt.ctx().workflow(w)
}

// ------------------------------------------------------------------ steps

#[workflow]
async fn chain(wf: Wf, fail: u32) -> Result<String> {
    let a = wf.step("first", |s| async move { did(&s, "first"); Ok(1) }).await?;
    let b = wf
        .step("flaky", move |s| async move {
            did(&s, format!("flaky {}", s.attempt()));
            if s.attempt() <= fail { Err(Error::unavailable("not yet")) } else { Ok(a + 1) }
        })
        .attempts(3)
        .backoff(10.minutes(), 1.hours())
        .await;
    match b {
        Ok(b) => Ok(format!("{b}")),
        Err(e) => {
            wf.step("undo", |s| async move { did(&s, "undo"); Ok(()) }).await?;
            Err(e)
        }
    }
}

#[tokio::test]
async fn steps_run_once_and_failures_are_tried_again() {
    let rt = runtime(App::new("flows").workflows(workflows![chain]));
    let c = client(&rt, chain);
    for (id, fail) in [("chain-0", 0), ("chain-2", 2), ("chain-9", 9)] {
        c.start(id, &fail).await.unwrap();
    }
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, chain, "chain-0").await, (State::Completed, Some("2".into()), String::new()));
    assert_eq!(done("chain-2"), ["first", "flaky 1"], "waits 10 minutes without running");
    assert_eq!(c.get("chain-2").await.unwrap().unwrap().open, ["flaky"]);
    pass(&rt, 1.hours()).await;
    assert_eq!(result(&rt, chain, "chain-2").await.1.unwrap(), "2");
    assert_eq!(done("chain-2"), ["first", "flaky 1", "flaky 2", "flaky 3"]);
    assert_eq!(result(&rt, chain, "chain-9").await, (State::Failed, None, "not yet".into()));
    assert_eq!(done("chain-9"), ["first", "flaky 1", "flaky 2", "flaky 3", "undo"]);
}

#[workflow]
async fn fan(wf: Wf, n: u32) -> Result<u32> {
    let steps = (0..n).map(|i| {
        wf.step("square", move |s| async move {
            tokio::time::sleep(Duration::from_millis(u64::from(n - i) % 7)).await;
            did(&s, i);
            Ok(i * i)
        })
    });
    Ok(wf.all(steps).await?.into_iter().sum())
}

#[tokio::test]
async fn parallel_steps() {
    let rt = runtime(App::new("flows").workflows(workflows![fan]));
    // more than 30 futures use another way of polling inside `try_join_all`
    for (id, n, sum) in [("fan-5", 5, 30), ("fan-60", 60, 70_210)] {
        client(&rt, fan).start(id, &n).await.unwrap();
        rt.drain().await.unwrap();
        assert_eq!(result(&rt, fan, id).await.1, Some(sum));
        assert_eq!(done(id).len(), n as usize);
    }
    let h = client(&rt, fan).history("fan-60").await.unwrap().unwrap();
    testing::replay(rt.ctx(), fan, &h).await.unwrap();
}

#[workflow]
async fn bulky(wf: Wf, n: usize) -> Result<usize> {
    let mut total = 0;
    for _ in 0..n {
        total += wf.step("load", |s| async move { did(&s, "load"); Ok("x".repeat(5000)) }).await?.len();
    }
    wf.sleep("pause", 1.days()).await;
    let big = wf.step("big", |_| async { Ok("x".repeat(400_000)) }).await;
    assert!(big.unwrap_err().message().contains("350 KB"));
    Ok(total + wf.step("large", |_| async { Ok("x".repeat(300_000)) }).await?.len())
}

#[tokio::test]
async fn long_histories_and_large_results() {
    let rt = runtime(App::new("flows").workflows(workflows![bulky]));
    client(&rt, bulky).start("bulky", &100).await.unwrap();
    pass(&rt, 2.days()).await;
    assert_eq!(result(&rt, bulky, "bulky").await, (State::Completed, Some(800_000), String::new()));
    assert_eq!(done("bulky").len(), 100);
    let h = client(&rt, bulky).history("bulky").await.unwrap().unwrap();
    testing::replay(rt.ctx(), bulky, &h).await.unwrap();
    client(&rt, bulky).remove("bulky").await.unwrap();
    assert!(client(&rt, bulky).get("bulky").await.unwrap().is_none());
}

/// The largest result after a history that is almost large enough to be moved.
#[workflow]
async fn limits(wf: Wf, what: String) -> Result<usize> {
    match what.as_str() {
        "result" => {
            wf.step("small", |_| async { Ok("x".repeat(32_000)) }).await?;
            Ok(wf.step("large", |_| async { Ok("x".repeat(350 * 1024 - 2)) }).await?.len())
        }
        "error" => wf.step("wordy", |_| async { Err(Error::invalid("é".repeat(500_000))) }).await,
        "restart" => wf.restart(&"x".repeat(200_000)),
        "output" => Err(Error::invalid("y".repeat(500_000))),
        _ => {
            let many = (0..3000).map(|i| wf.step("many", move |_| async move { Err::<(), _>(Error::unavailable("z".repeat(900) + &i.to_string())) }));
            Ok(wf.all(many).await?.len())
        }
    }
}

#[tokio::test]
async fn sizes() {
    let rt = runtime(App::new("flows").workflows(workflows![limits]));
    for what in ["result", "error", "restart", "output", "many"] {
        client(&rt, limits).start(what, &what.to_owned()).await.unwrap();
    }
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, limits, "result").await, (State::Completed, Some(350 * 1024 - 2), String::new()));
    for what in ["error", "restart", "output"] {
        let (state, _, why) = result(&rt, limits, what).await;
        assert_eq!(state, State::Failed, "{what}");
        assert!(why.len() < 5000, "{what}");
    }
    let (state, _, why) = result(&rt, limits, "many").await;
    assert_eq!(state, State::Paused);
    assert!(why.contains("can't be saved"), "{why}");
}

// ----------------------------------------------------------- times and events

#[workflow]
async fn reminder(wf: Wf, days: i64) -> Result<(i64, String)> {
    let (from, id) = (wf.now(), wf.ulid());
    wf.sleep("wait", days.days()).await;
    let again = wf.step("id", move |_| async move { Ok(id.to_string()) }).await?;
    assert_eq!(again, id.to_string(), "the same ID after a replay");
    Ok((wf.now().millis_since(from) / 1000, again))
}

#[tokio::test]
async fn long_and_short_waits() {
    let rt = runtime(App::new("flows").workflows(workflows![reminder]));
    let c = client(&rt, reminder);
    c.start("reminder", &90).await.unwrap();
    pass(&rt, 89.days()).await;
    assert_eq!(result(&rt, reminder, "reminder").await.0, State::Running);
    pass(&rt, 1.days()).await;
    let (state, out, _) = result(&rt, reminder, "reminder").await;
    assert_eq!(state, State::Completed);
    let late = out.unwrap().0 - 90 * 86_400;
    assert!((0..=600).contains(&late), "{late} s late");
}

#[workflow]
async fn approval(wf: Wf, _: ()) -> Result<String> {
    let mut said = Vec::new();
    for _ in 0..2 {
        match wf.event::<String>("answer").timeout(7.days()).await? {
            Some(a) => said.push(a),
            None => said.push("nothing".into()),
        }
    }
    Ok(said.join(","))
}

#[tokio::test]
async fn events_wait_in_order_or_time_out() {
    let rt = runtime(App::new("flows").workflows(workflows![approval]));
    let c = client(&rt, approval);
    c.start("early", &()).await.unwrap();
    c.send("early", "other", &1).await.unwrap();
    c.send("early", "answer", &"yes").await.unwrap();
    c.send("early", "answer", &"no").await.unwrap();
    c.start("late", &()).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, approval, "early").await.1.unwrap(), "yes,no");
    pass(&rt, 3.days()).await;
    c.send("late", "answer", &"ok").await.unwrap();
    pass(&rt, 6.days()).await;
    assert_eq!(result(&rt, approval, "late").await.0, State::Running, "the second wait began with the first answer");
    pass(&rt, 1.days()).await;
    assert_eq!(result(&rt, approval, "late").await.1.unwrap(), "ok,nothing");
    assert_eq!(c.send("late", "answer", &"x").await.unwrap_err().kind(), rondine::ErrorKind::Conflict);
    assert_eq!(c.send("nobody", "answer", &"x").await.unwrap_err().kind(), rondine::ErrorKind::NotFound);
}

/// The loser of a race must lose again in every replay, whatever arrives meanwhile.
#[workflow]
async fn race(wf: Wf, _: ()) -> Result<String> {
    let mut won = String::new();
    for i in 0..3 {
        let step = wf.step("slow", move |s| async move { did(&s, i); Ok(i) }).attempts(2);
        let first = select(wf.event::<u32>("a").into_future(), wf.event::<u32>("b").into_future()).await;
        won += &match first {
            Either::Left((a, _)) => format!("a{}", a?),
            Either::Right((b, _)) => format!("b{}", b?),
        };
        step.await?;
    }
    Ok(won)
}

#[tokio::test]
async fn a_race_is_decided_once() {
    let rt = runtime(App::new("flows").workflows(workflows![race]));
    let c = client(&rt, race);
    c.start("race", &()).await.unwrap();
    rt.drain().await.unwrap();
    c.send("race", "b", &1).await.unwrap();
    rt.drain().await.unwrap();
    // both at once: `a` comes first in the code
    c.send("race", "b", &2).await.unwrap();
    c.send("race", "a", &3).await.unwrap();
    rt.drain().await.unwrap();
    let r = c.get("race").await.unwrap().unwrap();
    assert_eq!(r.output.as_deref(), Some("b1a3b2"), "{r:?}");
    let h = c.history("race").await.unwrap().unwrap();
    testing::replay(rt.ctx(), race, &h).await.unwrap();
}

/// Futures the code keeps, but doesn't poll for a while.
#[workflow]
async fn keeps(wf: Wf, _: ()) -> Result<Vec<String>> {
    let mut out = Vec::new();
    // a step that loses and hangs must not keep the run from waiting
    let slow = wf.step("hangs", |s| async move { did(&s, "hangs"); std::future::pending::<Result<()>>().await }).into_future();
    let lost = select(slow, wf.event::<String>("go").into_future()).await;
    wf.sleep("quiet", 1.hours()).await;
    drop(lost);
    // one deadline for many events
    let from = wf.now();
    let mut deadline = wf.sleep("deadline", 10.hours());
    loop {
        match select(&mut deadline, wf.event::<String>("note").into_future()).await {
            Either::Left(_) => break,
            Either::Right((note, _)) => {
                let note = note?;
                out.push(wf.step("write", move |_| { let n = note.clone(); async move { Ok(n) } }).await?);
                wf.sleep("rest", 1.hours()).await;
            }
        }
    }
    out.push(format!("{} h", wf.now().millis_since(from) / 3_600_000));
    Ok(out)
}

#[tokio::test]
async fn futures_that_are_kept_aside() {
    let rt = runtime(App::new("flows").workflows(workflows![keeps]));
    let c = client(&rt, keeps);
    c.start("keeps", &()).await.unwrap();
    c.send("keeps", "go", &"!").await.unwrap();
    rt.drain().await.unwrap();
    assert!(c.get("keeps").await.unwrap().unwrap().open.contains(&"quiet".to_owned()));
    pass(&rt, 2.hours()).await;
    for note in ["one", "two"] {
        c.send("keeps", "note", &note).await.unwrap();
        pass(&rt, 3.hours()).await;
    }
    for _ in 0..6 {
        pass(&rt, 1.hours()).await;
    }
    let i = c.get("keeps").await.unwrap().unwrap();
    assert_eq!(i.output, Some(vec!["one".into(), "two".into(), "10 h".into()]), "{i:?}");
    assert_eq!(done("keeps"), ["hangs"]);
    let h = c.history("keeps").await.unwrap().unwrap();
    testing::replay(rt.ctx(), keeps, &h).await.unwrap();
}

// ---------------------------------------------------------------- children

#[workflow]
async fn parent(wf: Wf, days: i64) -> Result<String> {
    let id = wf.id();
    let (a, b) = futures::join!(wf.child(parcel, &format!("{id}-a"), &days), wf.child(parcel, &format!("{id}-b"), &-1));
    Ok(format!("{} / {}", a?, b.unwrap_err().message()))
}

#[workflow(name = "ship")]
async fn parcel(wf: Wf, days: i64) -> Result<String> {
    if days < 0 {
        return Err(Error::invalid("no address"));
    }
    wf.sleep("travel", days.days()).await;
    wf.step("deliver", |s| async move { did(&s, "delivered"); Ok(format!("{}", s.attempt())) }).await
}

#[tokio::test]
async fn children() {
    let rt = runtime(App::new("flows").workflows(workflows![parent, parcel]));
    let c = client(&rt, parent);
    c.start("family", &3).await.unwrap();
    pass(&rt, 4.days()).await;
    assert_eq!(result(&rt, parent, "family").await.1.unwrap(), "1 / no address");

    // a cancelled parent takes its children with it
    c.start("strict", &3).await.unwrap();
    rt.drain().await.unwrap();
    c.cancel("strict", "changed my mind").await.unwrap();
    pass(&rt, 4.days()).await;
    assert_eq!(result(&rt, parent, "strict").await, (State::Cancelled, None, "changed my mind".into()));
    assert_eq!(result(&rt, parcel, "strict-a").await.0, State::Cancelled);
    assert!(done("strict-a").is_empty());

    // a run that someone else started is not a child
    client(&rt, parcel).start("taken-a", &1).await.unwrap();
    c.start("taken", &3).await.unwrap();
    pass(&rt, 1.hours()).await;
    let (state, _, why) = result(&rt, parent, "taken").await;
    assert_eq!(state, State::Failed);
    assert!(why.contains("already exists"), "{why}");
}

#[tokio::test]
async fn ids_and_lists() {
    let rt = runtime(App::new("flows").workflows(workflows![chain, reminder]));
    let c = client(&rt, reminder);
    assert!(c.start_once("one", &1).await.unwrap() && !c.start_once("one", &1).await.unwrap());
    assert_eq!(c.start("one", &1).await.unwrap_err().kind(), rondine::ErrorKind::Conflict);
    for bad in ["", "a\nb", &"x".repeat(201)] {
        assert!(c.start(bad, &1).await.is_err());
    }
    c.start("two", &5).await.unwrap();
    rt.drain().await.unwrap();
    let ids = |l: Vec<rondine_workflows::Info<_>>| l.into_iter().map(|i| i.id).collect::<Vec<_>>();
    assert_eq!(ids(c.list(State::Running, 10).await.unwrap()), ["one", "two"], "the next one first");
    assert!(c.remove("one").await.is_err(), "it still runs");
    pass(&rt, 2.days()).await;
    assert_eq!(ids(c.list(State::Completed, 10).await.unwrap()), ["one"]);
    assert_eq!(ids(c.list(State::Running, 10).await.unwrap()), ["two"]);
    pass(&rt, 31.days()).await;
    assert!(c.get("one").await.unwrap().is_none(), "kept for 30 days");
}

// ----------------------------------------------------------------- forever

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Counter {
    total: i64,
}

#[workflow]
async fn counter(wf: Wf, mut c: Counter) -> Result<i64> {
    for _ in 0..3 {
        let add: i64 = wf.event("add").await?;
        if add == 0 {
            return Ok(c.total);
        }
        c.total = wf.step("add", move |_| async move { Ok(c.total + add) }).await?;
    }
    wf.restart(&c)
}

#[tokio::test]
async fn a_workflow_without_end() {
    let rt = runtime(App::new("flows").workflows(workflows![counter]));
    let c = client(&rt, counter);
    c.start("forever", &Counter { total: 0 }).await.unwrap();
    for i in 1..=50 {
        c.send("forever", "add", &i).await.unwrap();
        if i % 4 == 0 {
            rt.drain().await.unwrap();
        }
    }
    rt.drain().await.unwrap();
    assert_eq!(c.get("forever").await.unwrap().unwrap().round, 16);
    assert!(serde_json::to_string(&c.history("forever").await.unwrap()).unwrap().len() < 2000, "the history starts again");
    c.send("forever", "add", &0).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, counter, "forever").await.1, Some(1275), "no event is lost or counted twice");
}

// ----------------------------------------------------------------- crashes

/// Panics when it reaches zero.
static CRASH_IN: AtomicI64 = AtomicI64::new(i64::MAX);
fn crash_point() {
    if CRASH_IN.fetch_sub(1, SeqCst) == 1 {
        panic!("crash on purpose");
    }
}

#[workflow]
async fn fragile(wf: Wf, n: u32) -> Result<Vec<u32>> {
    let mut out = Vec::new();
    for i in 0..n {
        crash_point();
        let both = (0..2).map(|j| {
            wf.step("work", move |s| async move {
                crash_point();
                did(&s, s.key());
                crash_point();
                Ok(i * 10 + j)
            })
        });
        out.extend(wf.all(both).await?);
        crash_point();
        wf.sleep("rest", 1.hours()).await;
    }
    out.push(wf.event::<u32>("last").await?);
    out.push(wf.child(tiny, &format!("{}-child", wf.id()), &7).await?);
    crash_point();
    if wf.round() == 0 {
        return wf.restart(&1);
    }
    Ok(out)
}

#[workflow]
async fn tiny(wf: Wf, n: u32) -> Result<u32> {
    crash_point();
    wf.step("double", move |_| async move { crash_point(); Ok(n * 2) }).await
}

#[tokio::test]
async fn a_crash_at_any_moment_changes_nothing() {
    let quiet = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |p| {
        if !p.to_string().contains("crash on purpose") {
            quiet(p)
        }
    }));
    let mut crashed = 0;
    for at in 1.. {
        // a new runtime each time; `fragile` runs twice, the second time with one loop
        let id = format!("fragile-{at}");
        let rt = runtime(App::new("flows").workflows(workflows![fragile, tiny]));
        let c = client(&rt, fragile);
        c.start(&id, &2).await.unwrap();
        c.send(&id, "last", &98).await.unwrap();
        c.send(&id, "last", &99).await.unwrap();
        CRASH_IN.store(at, SeqCst);
        let mut finished = false;
        let mut lost = false;
        for _ in 0..60 {
            let (w, tick) = (rt.clone(), rt.clone());
            let died = tokio::spawn(async move { w.drain().await.map(drop) }).await.is_err();
            lost |= died;
            // after a crash the lease has to run out first
            rt.advance(if died { 65.seconds() } else { 10.minutes() });
            lost |= tokio::spawn(async move { tick.tick(SCHEDULE).await }).await.is_err();
            if c.get(&id).await.unwrap().unwrap().state != State::Running {
                finished = true;
                break;
            }
        }
        CRASH_IN.store(i64::MAX, SeqCst);
        assert!(finished, "crash {at}: {:?}", c.get(&id).await);
        // the child of the second round has the ID of the first round's, which is a clear error
        let (state, out, why) = result(&rt, fragile, &id).await;
        assert_eq!((state, out), (State::Failed, None), "crash {at}: {why}");
        assert!(why.contains("already exists"), "crash {at}: {why}");
        let mut seen: BTreeMap<String, u32> = BTreeMap::new();
        done(&id).into_iter().for_each(|k| *seen.entry(k).or_default() += 1);
        assert_eq!(seen.len(), 6, "crash {at}: every step ran: {seen:?}");
        let extra: u32 = seen.values().map(|n| n - 1).sum();
        assert!(extra <= 2, "crash {at}: only steps under way may run again: {seen:?}");
        if !lost {
            break;
        }
        crashed += 1;
    }
    assert!(crashed >= 20, "{crashed} different moments");
}

#[workflow]
async fn doomed(wf: Wf, _: ()) -> Result<()> {
    wf.step("explode", |s| async move { did(&s, "x"); panic!("crash on purpose") }).await
}

#[tokio::test]
async fn endless_crashes_pause_the_run() {
    let rt = runtime(App::new("flows").workflows(workflows![doomed]));
    client(&rt, doomed).start("doomed", &()).await.unwrap();
    for _ in 0..12 {
        let (a, b) = (rt.clone(), rt.clone());
        let _ = tokio::spawn(async move { a.drain().await.map(drop) }).await;
        rt.advance(6.minutes());
        let _ = tokio::spawn(async move { b.tick(SCHEDULE).await }).await;
    }
    let (state, _, why) = result(&rt, doomed, "doomed").await;
    assert_eq!((state, done("doomed").len()), (State::Paused, 5), "{why}");
}

// -------------------------------------------------------------- two workers

static GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
static ENTERED: AtomicU32 = AtomicU32::new(0);

#[workflow]
async fn contested(wf: Wf, _: ()) -> Result<u32> {
    let who = wf
        .step("slow", |s| async move {
            let me = ENTERED.fetch_add(1, SeqCst) + 1;
            did(&s, format!("start {me}"));
            if me == 1 {
                GATE.acquire().await.unwrap().forget();
            }
            Ok(me)
        })
        .await?;
    wf.step("after", move |s| async move { did(&s, format!("after {who}")); Ok(who) }).await
}

#[tokio::test]
async fn a_worker_that_lost_its_lease_saves_nothing() {
    let rt = runtime(App::new("flows").workflows(workflows![contested]));
    let c = client(&rt, contested);
    c.start("contested", &()).await.unwrap();
    let old = rt.clone();
    let old = tokio::spawn(async move { old.drain().await.map(drop) });
    while ENTERED.load(SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // the first worker hangs for longer than its lease
    rt.advance(10.minutes());
    rt.tick(SCHEDULE).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, contested, "contested").await.1, Some(2));
    GATE.add_permits(1);
    old.await.unwrap().unwrap();
    assert_eq!(result(&rt, contested, "contested").await.1, Some(2));
    assert_eq!(done("contested"), ["start 1", "start 2", "after 2"]);
}

// --------------------------------------------------------------- new code

mod v1 {
    use super::*;
    #[workflow]
    pub async fn order(wf: Wf, _: ()) -> Result<String> {
        let a: u32 = wf.step("reserve", |_| async { Ok(1) }).await?;
        wf.sleep("cool-off", 1.days()).await;
        let b: u32 = wf.step("charge", move |_| async move { Ok(a + 1) }).await?;
        Ok(format!("v1 {b}"))
    }
}
/// Renames the wait that runs are in.
mod broken {
    use super::*;
    #[workflow]
    pub async fn order(wf: Wf, _: ()) -> Result<String> {
        let a: u32 = wf.step("reserve", |_| async { Ok(1) }).await?;
        wf.sleep("wait-a-day", 1.days()).await;
        Ok(format!("broken {a}"))
    }
}
/// Another type for a saved result.
mod retyped {
    use super::*;
    #[workflow]
    pub async fn order(wf: Wf, _: ()) -> Result<String> {
        wf.step("reserve", |_| async { Ok(String::new()) }).await
    }
}
/// A new step in the middle, only for runs that weren't there yet.
mod v2 {
    use super::*;
    #[workflow]
    pub async fn order(wf: Wf, _: ()) -> Result<String> {
        let mut a: u32 = wf.step("reserve", |_| async { Ok(1) }).await?;
        if wf.since("discount") {
            a = wf.step("discount", move |_| async move { Ok(a + 100) }).await?;
        }
        wf.sleep("cool-off", 1.days()).await;
        let b: u32 = wf.step("charge", move |_| async move { Ok(a + 1) }).await?;
        Ok(format!("v2 {b} {}", wf.since("discount")))
    }
}

#[tokio::test]
async fn code_changes() {
    let dir = std::env::temp_dir().join(format!("rondine-workflows-{}", std::process::id()));
    let start = Timestamp::from_millis(1_800_000_000_000);
    let on = |app: App, at: Timestamp| LocalRuntime::builder(app).data_dir(&dir).manual_clock(at).build().unwrap();

    let rt = on(App::new("flows").workflows(workflows![v1::order]), start);
    client(&rt, v1::order).start("old", &()).await.unwrap();
    client(&rt, v1::order).start("fixed", &()).await.unwrap();
    rt.drain().await.unwrap();
    let history = client(&rt, v1::order).history("old").await.unwrap().unwrap();
    let kept: History = serde_json::from_str(&serde_json::to_string(&history).unwrap()).unwrap();
    testing::replay(rt.ctx(), v1::order, &kept).await.unwrap();
    testing::replay(rt.ctx(), v2::order, &kept).await.unwrap();
    let why = testing::replay(rt.ctx(), broken::order, &kept).await.unwrap_err();
    assert!(why.contains("cool-off"), "{why}");
    assert!(testing::replay(rt.ctx(), retyped::order, &kept).await.unwrap_err().contains("does not fit its type"));
    drop(rt);

    // the broken version pauses, and changes nothing
    let rt = on(App::new("flows").workflows(workflows![broken::order]), start + 1.days());
    rt.tick(SCHEDULE).await.unwrap();
    pass(&rt, 20.minutes()).await;
    let (state, _, why) = result(&rt, broken::order, "old").await;
    assert_eq!(state, State::Paused);
    assert!(why.contains("cool-off"), "{why}");
    assert_eq!(client(&rt, broken::order).list(State::Paused, 10).await.unwrap().len(), 2);
    let now = rt.now();
    drop(rt);

    let rt = on(App::new("flows").workflows(workflows![v2::order]), now);
    let c = client(&rt, v2::order);
    c.start("new", &()).await.unwrap();
    c.resume("old").await.unwrap();
    c.cancel("fixed", "paused runs can be cancelled").await.unwrap();
    pass(&rt, 2.days()).await;
    assert_eq!(result(&rt, v2::order, "old").await.1.unwrap(), "v2 2 false");
    assert_eq!(result(&rt, v2::order, "new").await.1.unwrap(), "v2 102 true");
    assert_eq!(result(&rt, v2::order, "fixed").await.0, State::Cancelled);
    drop(rt);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Everything here must also hold for the types an app would share between tasks.
#[test]
fn handles_are_send() {
    fn send<T: Send>() {}
    send::<Arc<Wf>>();
    send::<rondine_workflows::Step<String>>();
    send::<Client<chain>>();
}

#[workflow]
async fn first_of_two(wf: Wf, _: ()) -> Result<()> {
    select(wf.sleep("short", 1.hours()), wf.sleep("long", 2.hours())).await;
    wf.event::<()>("go").await
}

/// The worker stops right after the first one was saved: when it runs again, the second one is dropped without
/// having been polled.
#[tokio::test]
async fn the_loser_of_a_select_does_not_pause_a_run_after_a_crash() {
    let rt = runtime(App::new("flows").workflows(workflows![first_of_two]));
    let c = client(&rt, first_of_two);
    c.start("crash", &()).await.unwrap();
    pass(&rt, 30.minutes()).await;
    let waiting = serde_json::to_value(c.history("crash").await.unwrap().unwrap()).unwrap();
    pass(&rt, 1.hours()).await;
    let mut crashed = serde_json::to_value(c.history("crash").await.unwrap().unwrap()).unwrap();
    crashed["run"]["open"] = serde_json::json!({ "long": waiting["run"]["open"]["long"] });
    assert!(waiting["run"]["open"]["long"].is_object(), "{waiting}");
    testing::replay(rt.ctx(), first_of_two, &serde_json::from_value(crashed).unwrap()).await.unwrap();
}

// ------------------------------------------------------------------ limits, and work elsewhere

static AT_ONCE: AtomicU32 = AtomicU32::new(3);
static BUSY: AtomicU32 = AtomicU32::new(0);
static MOST: AtomicU32 = AtomicU32::new(0);

async fn busy(ms: u64) {
    MOST.fetch_max(BUSY.fetch_add(1, SeqCst) + 1, SeqCst);
    tokio::time::sleep(Duration::from_millis(ms)).await;
    BUSY.fetch_sub(1, SeqCst);
}

#[workflow]
async fn limited(wf: Wf, n: u64) -> Result<Vec<u64>> {
    let limit = AT_ONCE.load(SeqCst) as usize;
    // the first is the slowest and doesn't hold up the others; one of them fails first
    let steps = (0..n).map(|i| {
        wf.step("part", move |s| async move {
            busy(if i == 0 { 60 } else { 5 }).await;
            did(&s, i);
            if i == 1 && s.attempt() < 3 { Err(Error::unavailable("later")) } else { Ok(i) }
        })
        .backoff(1.minutes(), 1.minutes())
    });
    wf.all(steps).at_once(limit).await
}

#[tokio::test]
async fn only_so_many_run_at_once() {
    let rt = runtime(App::new("flows").workflows(workflows![limited]));
    let c = client(&rt, limited);
    c.start("many", &12).await.unwrap();
    rt.drain().await.unwrap();
    // one waits for its next attempt; the others are done
    let first = c.history("many").await.unwrap().unwrap();
    pass(&rt, 40.minutes()).await;
    assert_eq!(result(&rt, limited, "many").await.1.unwrap(), (0..12).collect::<Vec<_>>());
    assert_eq!(MOST.load(SeqCst), 3);
    assert_eq!(done("many").len(), 14, "{:?}", done("many"));
    // another limit agrees with runs that are under way, and with finished ones
    for limit in [1, 2, 100] {
        AT_ONCE.store(limit, SeqCst);
        testing::replay(rt.ctx(), limited, &first).await.unwrap();
        testing::replay(rt.ctx(), limited, &c.history("many").await.unwrap().unwrap()).await.unwrap();
    }
    // and a run goes on with it, also when more were open than it allows
    AT_ONCE.store(3, SeqCst);
    c.start("fewer", &12).await.unwrap();
    rt.drain().await.unwrap();
    AT_ONCE.store(1, SeqCst);
    pass(&rt, 40.minutes()).await;
    assert_eq!(result(&rt, limited, "fewer").await.1.unwrap().len(), 12);
}

#[workflow]
async fn each_result(wf: Wf, limit: usize) -> Result<Vec<String>> {
    let steps = (0..5u64).map(|i| {
        wf.step("part", move |s| async move {
            did(&s, i);
            match i {
                1 => Err(Error::invalid("never")),
                3 if s.attempt() < 3 => Err(Error::unavailable("later")),
                _ => Ok(i),
            }
        })
        .backoff(1.minutes(), 1.minutes())
    });
    let all = wf.all(steps).each().at_once(limit).await;
    Ok(all.into_iter().map(|r| r.map_or_else(|e| e.message().to_owned(), |v| v.to_string())).collect())
}

#[tokio::test]
async fn every_operation_has_a_result() {
    let rt = runtime(App::new("flows").workflows(workflows![each_result]));
    let c = client(&rt, each_result);
    for limit in [1usize, 100] {
        let id = format!("each-{limit}");
        c.start(&id, &limit).await.unwrap();
        pass(&rt, 40.minutes()).await;
        let out = result(&rt, each_result, &id).await.1.unwrap();
        assert_eq!(out[1], "never");
        assert_eq!([&out[0], &out[2], &out[3], &out[4]], ["0", "2", "3", "4"], "{out:?}");
        assert_eq!(done(&id).len(), 7, "{:?}", done(&id));
        testing::replay(rt.ctx(), each_result, &c.history(&id).await.unwrap().unwrap()).await.unwrap();
    }
}

#[workflow]
async fn small(wf: Wf, n: u64) -> Result<u64> {
    wf.sleep("a while", 10.minutes()).await;
    Ok(n * 2)
}

#[workflow]
async fn few_at_once(wf: Wf, n: u64) -> Result<u64> {
    let id = wf.id();
    let all = (0..n).map(|i| wf.child(small, &format!("{id}-{i}"), &i));
    Ok(wf.all(all).at_once(2).await?.iter().sum())
}

#[tokio::test]
async fn children_with_a_limit_start_one_after_the_other() {
    let rt = runtime(App::new("flows").workflows(workflows![few_at_once, small]));
    let c = client(&rt, few_at_once);
    c.start("p", &5).await.unwrap();
    let started = async || {
        let mut n = 0;
        for i in 0..5 {
            n += usize::from(client(&rt, small).get(&format!("p-{i}")).await.unwrap().is_some());
        }
        n
    };
    rt.drain().await.unwrap();
    assert_eq!(started().await, 2);
    pass(&rt, 15.minutes()).await;
    assert_eq!(started().await, 4);
    pass(&rt, 1.hours()).await;
    assert_eq!(result(&rt, few_at_once, "p").await.1, Some(20));
}

/// Work that takes long, in a handler of its own; the pattern from the README.
#[derive(serde::Serialize, serde::Deserialize, Message)]
#[message(queue = "render", max_attempts = 3)]
struct Render {
    report: String,
    /// Which run waits, and the event it waits for.
    run: String,
    done: String,
}

#[on_message]
async fn render(ctx: Ctx, job: Render) -> Result<()> {
    ctx.workflow(reports).send(&job.run, &job.done, &format!("{}.pdf", job.report)).await
}

#[workflow]
async fn reports(wf: Wf, names: Vec<String>) -> Result<Vec<Option<String>>> {
    let run = wf.id();
    let mut out = Vec::new();
    for report in names {
        let done = format!("rendered/{report}");
        let job = (report.clone(), run.clone(), done.clone());
        wf.step("render", move |s| {
            let (report, run, done) = job.clone();
            async move { s.send(Render { report, run, done }).await }
        })
        .await?;
        out.push(wf.event::<String>(&done).timeout(1.hours()).await?);
    }
    Ok(out)
}

#[tokio::test]
async fn work_in_a_handler_of_its_own_reports_back() {
    let rt = runtime(App::new("flows").workflows(workflows![reports]).on_message(render));
    client(&rt, reports).start("r", &vec!["may".into(), "june".into()]).await.unwrap();
    pass(&rt, 10.minutes()).await;
    assert_eq!(result(&rt, reports, "r").await.1.unwrap(), [Some("may.pdf".to_owned()), Some("june.pdf".to_owned())]);
}

#[workflow]
async fn long(wf: Wf, n: u64) -> Result<u64> {
    for _ in 0..n {
        wf.step("one", |_| async { Ok(()) }).await?;
    }
    Ok(n)
}

#[tokio::test]
async fn a_long_history_is_worth_a_warning() {
    let warnings = Arc::new(AtomicU32::new(0));
    let seen = warnings.clone();
    let rt = LocalRuntime::builder(App::new("flows").workflows(workflows![long]))
        .in_memory()
        .on_log(move |line| {
            seen.fetch_add(u32::from(format!("{line:?}").contains("long history")), SeqCst);
        })
        .build()
        .unwrap();
    client(&rt, long).start("short", &100).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(warnings.load(SeqCst), 0);
    client(&rt, long).start("long", &2100).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, long, "long").await.1, Some(2100));
    assert_eq!(warnings.load(SeqCst), 1);
}
