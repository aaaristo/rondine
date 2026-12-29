//! Retrying, pausing and the status of runs.

use rondine_local::LocalRuntime;
use rondine_workflows::prelude::*;
use rondine_workflows::{testing, Client, State, Workflow, SCHEDULE};
use rondine::ErrorKind;
use std::collections::{BTreeMap, BTreeSet};
use std::future::IntoFuture;
use std::sync::Mutex;
use std::time::Duration;

static DONE: Mutex<BTreeMap<String, Vec<String>>> = Mutex::new(BTreeMap::new());
/// Runs whose outside world works again.
static FIXED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

fn did(s: &StepCtx, what: impl ToString) {
    let run = s.key().split('/').nth(1).unwrap().to_owned();
    DONE.lock().unwrap_or_else(|p| p.into_inner()).entry(run).or_default().push(what.to_string());
}
fn done(run: &str) -> Vec<String> {
    DONE.lock().unwrap_or_else(|p| p.into_inner()).get(run).cloned().unwrap_or_default()
}
fn fix(run: &str) {
    FIXED.lock().unwrap_or_else(|p| p.into_inner()).insert(run.to_owned());
}
fn fixed(run: &str) -> bool {
    FIXED.lock().unwrap_or_else(|p| p.into_inner()).contains(run)
}
fn runtime(app: App) -> LocalRuntime {
    LocalRuntime::builder(app).in_memory().manual_clock(Timestamp::from_millis(1_800_000_000_000)).build().unwrap()
}
fn client<W: Workflow>(rt: &LocalRuntime, w: W) -> Client<W> {
    rt.ctx().workflow(w)
}
async fn result<W: Workflow>(rt: &LocalRuntime, w: W, id: &str) -> (State, Option<W::Output>, String) {
    let i = client(rt, w).get(id).await.unwrap().unwrap();
    (i.state, i.output, i.error.map(|e| e.message).unwrap_or_default())
}
async fn pass(rt: &LocalRuntime, d: Duration) {
    let mut left = d;
    rt.drain().await.unwrap();
    while !left.is_zero() {
        let jump = left.min(10.minutes());
        rt.advance(jump);
        left -= jump;
        rt.tick(SCHEDULE).await.unwrap();
        rt.drain().await.unwrap();
    }
}

// ------------------------------------------------------------------ retry

#[workflow]
async fn order(wf: Wf, mode: String) -> Result<String> {
    let id = wf.id();
    let paid = wf.step("charge", |s| async move { did(&s, "charge"); Ok(1) }).await?;
    let shipped = wf
        .step("ship", move |s| {
            let ok = fixed(&id);
            async move {
                did(&s, format!("ship {}", s.key()));
                if ok { Ok(paid + 1) } else { Err(Error::invalid("no address")) }
            }
        })
        .await;
    match shipped {
        Ok(n) => {
            let note = wf.event::<String>("note").timeout(1.hours()).await?;
            Ok(format!("{n} {}", note.unwrap_or_default()))
        }
        Err(e) => {
            let _ = wf.event::<String>("note").timeout(1.hours()).await?;
            wf.step("refund", |s| async move { did(&s, "refund"); Ok(()) }).await?;
            match mode.as_str() {
                "same" => Err(e),
                "other" => Err(Error::internal(format!("order: {}", e.message()))),
                _ => Err(Error::internal("lost")),
            }
        }
    }
}

#[tokio::test]
async fn a_failed_run_goes_on_from_the_step_that_failed() {
    let rt = runtime(App::new("flows").workflows(workflows![order]));
    let c = client(&rt, order);
    c.start("same", &"same".into()).await.unwrap();
    assert!(c.retry("same").await.unwrap_err().message().contains("has not failed"));
    c.send("same", "note", &"thanks").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, order, "same").await, (State::Failed, None, "no address".into()));

    // still broken: it fails the same way, and the event and the cleaning up happen again
    c.retry("same").await.unwrap();
    assert_eq!(result(&rt, order, "same").await, (State::Running, None, String::new()));
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, order, "same").await, (State::Failed, None, "no address".into()));
    assert_eq!(done("same"), ["charge", "ship order/same/0/ship", "refund", "ship order/same/0/ship", "refund"]);

    fix("same");
    c.retry("same").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, order, "same").await, (State::Completed, Some("2 thanks".into()), String::new()));
    assert_eq!(done("same").iter().filter(|s| *s == "charge").count(), 1, "what was done before is kept");
    let h = c.history("same").await.unwrap().unwrap();
    testing::replay(rt.ctx(), order, &h).await.unwrap();
    assert!(c.retry("same").await.is_err());
}

#[tokio::test]
async fn it_never_guesses_which_step_was_the_reason() {
    let rt = runtime(App::new("flows").workflows(workflows![order]));
    let c = client(&rt, order);
    c.start("other", &"other".into()).await.unwrap();
    pass(&rt, 2.hours()).await;
    let e = c.retry("other").await.unwrap_err();
    assert!(e.kind() == ErrorKind::Conflict && e.message().contains("[\"ship\"]"), "{e}");
    assert_eq!(result(&rt, order, "other").await.0, State::Failed);
    assert_eq!(c.retry_from("other", "nothing").await.unwrap_err().kind(), ErrorKind::NotFound);
    fix("other");
    c.retry_from("other", "ship").await.unwrap();
    pass(&rt, 2.hours()).await;
    assert_eq!(result(&rt, order, "other").await.1.unwrap(), "2 ");
}

#[workflow]
async fn picky(wf: Wf, _: ()) -> Result<u32> {
    let n = wf.step("count", |s| async move { did(&s, "count"); Ok(1) }).await?;
    if !fixed(&wf.id()) {
        return Err(Error::invalid("a bug outside of steps"));
    }
    wf.step("rest", move |s| async move { did(&s, "rest"); Ok(n + 1) }).await
}

#[tokio::test]
async fn new_code_after_an_error_outside_of_steps() {
    let rt = runtime(App::new("flows").workflows(workflows![picky]));
    let c = client(&rt, picky);
    c.start("picky", &()).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, picky, "picky").await.0, State::Failed);
    fix("picky");
    c.retry("picky").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, picky, "picky").await.1, Some(2));
    assert_eq!(done("picky"), ["count", "rest"]);
}

#[workflow]
async fn family(wf: Wf, _: ()) -> Result<String> {
    let id = wf.id();
    let good = wf.child(member, &format!("{id}-good"), &());
    let bad = wf.child(member, &format!("{id}-bad"), &());
    let (a, b) = futures::join!(good, bad);
    let last = wf.child(member, &format!("{id}-last"), &()).await;
    Ok(format!("{} {} {}", a?, b?, last?))
}

#[workflow]
async fn member(wf: Wf, _: ()) -> Result<String> {
    let id = wf.id();
    wf.step("work", move |s| {
        let ok = !id.ends_with("-bad") || fixed(&id);
        async move { did(&s, "work"); if ok { Ok("ok".to_owned()) } else { Err(Error::invalid("bad day")) } }
    })
    .await
}

#[tokio::test]
async fn a_failed_child_is_retried_with_its_parent() {
    let rt = runtime(App::new("flows").workflows(workflows![family, member]));
    let c = client(&rt, family);
    c.start("fam", &()).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, family, "fam").await, (State::Failed, None, "bad day".into()));
    fix("fam-bad");
    c.retry("fam").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, family, "fam").await, (State::Completed, Some("ok ok ok".into()), String::new()));
    // the others are not done again, also the one that came after the failure
    for (id, n) in [("fam-good", 1), ("fam-bad", 2), ("fam-last", 1)] {
        assert_eq!(done(id).len(), n, "{id}");
    }

    // the child was retried by itself, which its parent didn't notice
    c.start("fam2", &()).await.unwrap();
    rt.drain().await.unwrap();
    fix("fam2-bad");
    client(&rt, member).retry("fam2-bad").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, family, "fam2").await.0, State::Failed);
    c.retry("fam2").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, family, "fam2").await.1.unwrap(), "ok ok ok");
}

/// Fails at step `fail` until that is fixed, in a history of many pages and with one large result.
#[workflow]
async fn pages(wf: Wf, fail: Vec<u32>) -> Result<usize> {
    let mut total = 0;
    for i in 0..40u32 {
        let id = format!("{}-{i}", wf.id());
        let bad = fail.contains(&i);
        total += wf
            .step("load", move |s| {
                let ok = !bad || fixed(&id);
                async move {
                    did(&s, i);
                    if ok { Ok("x".repeat(if i == 20 { 300_000 } else { 5000 })) } else { Err(Error::invalid(format!("broken {i}"))) }
                }
            })
            .await
            .map_or(0, |s| s.len());
    }
    if fail.iter().any(|i| !fixed(&format!("{}-{i}", wf.id()))) {
        return Err(Error::invalid(format!("broken {}", fail.iter().find(|i| !fixed(&format!("{}-{i}", wf.id()))).unwrap())));
    }
    Ok(total)
}

#[tokio::test]
async fn retries_in_a_long_history() {
    let rt = runtime(App::new("flows").workflows(workflows![pages]));
    let c = client(&rt, pages);
    c.start("long", &vec![3, 21, 39]).await.unwrap();
    pass(&rt, 1.hours()).await;
    // from late to early, so that the pages after the place are left over
    for (i, ran) in [(39, 41), (21, 60), (3, 97)] {
        assert_eq!(result(&rt, pages, "long").await.0, State::Failed);
        fix(&format!("long-{i}"));
        c.retry_from("long", &if i == 0 { "load".into() } else { format!("load#{}", i + 1) }).await.unwrap();
        let h = c.history("long").await.unwrap().unwrap();
        testing::replay(rt.ctx(), pages, &h).await.unwrap();
        // no page may expire while the run goes on
        pass(&rt, 1.hours()).await;
        assert_eq!(done("long").len(), ran);
    }
    assert_eq!(result(&rt, pages, "long").await, (State::Completed, Some(39 * 5000 + 300_000), String::new()));
    let h = c.history("long").await.unwrap().unwrap();
    testing::replay(rt.ctx(), pages, &h).await.unwrap();
}

// ------------------------------------------------------------------ pause and status

static GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
static ENTERED: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);

#[workflow]
async fn gated(wf: Wf, _: ()) -> Result<u32> {
    let fast = wf.step("fast", |s| async move { did(&s, "fast"); Ok(1) });
    let slow = wf.step("slow", |s| async move {
        did(&s, "slow");
        ENTERED.add_permits(1);
        GATE.acquire().await.unwrap().forget();
        Ok(2)
    });
    let wf2 = wf.clone();
    let chain = async move {
        let a = fast.await?;
        // starts as soon as `fast` is done, unless the run is being paused
        let _ = wf2.sleep("blink", 1.seconds()).await;
        wf2.step("next", move |s| async move { did(&s, "next"); Ok(a) }).await
    };
    let (a, b) = futures::try_join!(chain, slow.into_future())?;
    wf.step("end", move |s| async move { did(&s, "end"); Ok(a + b) }).await
}

async fn enter(rt: &LocalRuntime) -> tokio::task::JoinHandle<()> {
    let w = rt.clone();
    let worker = tokio::spawn(async move { w.drain().await.map(drop).unwrap() });
    ENTERED.acquire().await.unwrap().forget();
    worker
}

#[tokio::test]
async fn a_pause_lets_running_steps_finish() {
    let rt = runtime(App::new("flows").workflows(workflows![gated]));
    let c = client(&rt, gated);
    c.start("gated", &()).await.unwrap();
    let worker = enter(&rt).await;
    c.pause("gated", "maintenance").await.unwrap();
    GATE.add_permits(1);
    worker.await.unwrap();
    assert_eq!(result(&rt, gated, "gated").await, (State::Paused, None, "maintenance".into()));
    assert_eq!(done("gated").iter().filter(|s| *s == "slow").count(), 1);
    assert!(!done("gated").contains(&"end".to_owned()));
    pass(&rt, 1.hours()).await;
    assert_eq!(result(&rt, gated, "gated").await.0, State::Paused);
    assert!(c.pause("gated", "again").await.unwrap_err().message().contains("already paused"));
    c.resume("gated").await.unwrap();
    rt.advance(2.seconds());
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, gated, "gated").await, (State::Completed, Some(3), String::new()));
    let mut all = done("gated");
    all.sort();
    assert_eq!(all, ["end", "fast", "next", "slow"], "nothing ran twice");

    // resumed before the worker noticed the pause
    c.start("gated2", &()).await.unwrap();
    let worker = enter(&rt).await;
    c.pause("gated2", "oops").await.unwrap();
    c.resume("gated2").await.unwrap();
    GATE.add_permits(1);
    worker.await.unwrap();
    pass(&rt, 10.minutes()).await;
    assert_eq!(result(&rt, gated, "gated2").await, (State::Completed, Some(3), String::new()));
}

#[workflow]
async fn talks(wf: Wf, n: u32) -> Result<u32> {
    wf.status("waiting for go")?;
    wf.event::<()>("go").await?;
    for i in 0..n {
        wf.step("part", |_| async { Ok(()) }).await?;
        wf.status(&BTreeMap::from([("done", i + 1), ("all", n)]))?;
        wf.sleep("rest", 1.hours()).await;
    }
    assert_eq!(wf.status(&"x".repeat(20_000)).unwrap_err().kind(), ErrorKind::LimitExceeded);
    Ok(n)
}

#[tokio::test]
async fn status_and_pausing_while_waiting() {
    let rt = runtime(App::new("flows").workflows(workflows![talks]));
    let c = client(&rt, talks);
    let status = || async { client(&rt, talks).get("talks").await.unwrap().unwrap().status.unwrap() };
    c.start("talks", &3).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(status().await, "waiting for go");
    // nobody works on it, so it is paused at once; events are kept
    c.pause("talks", "by hand").await.unwrap();
    assert_eq!(result(&rt, talks, "talks").await, (State::Paused, None, "by hand".into()));
    assert_eq!(c.list(State::Paused, 10).await.unwrap().len(), 1);
    c.send("talks", "go", &()).await.unwrap();
    pass(&rt, 1.hours()).await;
    assert_eq!((result(&rt, talks, "talks").await.0, status().await), (State::Paused, "waiting for go".into()));
    c.resume("talks").await.unwrap();
    assert!(c.resume("talks").await.is_err());
    rt.drain().await.unwrap();
    assert_eq!(status().await, serde_json::json!({ "all": 3, "done": 1 }));
    // a paused run can be cancelled, and what it said stays
    pass(&rt, 1.hours()).await;
    c.pause("talks", "").await.unwrap();
    c.cancel("talks", "enough").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!((result(&rt, talks, "talks").await.0, status().await), (State::Cancelled, serde_json::json!({ "all": 3, "done": 2 })));
    assert!(c.pause("talks", "").await.is_err());
}

#[workflow]
async fn letters(wf: Wf, _: ()) -> Result<String> {
    let id = wf.id();
    wf.event::<String>("letter").await?;
    let first = wf.step("work", move |_| {
        let ok = fixed(&id);
        async move { if ok { Ok(()) } else { Err(Error::invalid("not now")) } }
    });
    let failed = first.await;
    let mut all = String::new();
    for _ in 0..if failed.is_ok() { 3 } else { 1 } {
        all += &wf.event::<String>("letter").await?;
    }
    failed.map(|_| all)
}

#[tokio::test]
async fn events_survive_a_failure_in_order() {
    let rt = runtime(App::new("flows").workflows(workflows![letters]));
    let c = client(&rt, letters);
    c.start("letters", &()).await.unwrap();
    for l in ["-", "a", "b", "c"] {
        c.send("letters", "letter", &l).await.unwrap();
    }
    pass(&rt, 1.hours()).await;
    assert_eq!(result(&rt, letters, "letters").await.0, State::Failed);
    fix("letters");
    c.retry("letters").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, letters, "letters").await.1.unwrap(), "abc");

    // removing a failed run removes its events
    c.start("gone", &()).await.unwrap();
    for l in ["-", "a", "b"] {
        c.send("gone", "letter", &l).await.unwrap();
    }
    pass(&rt, 1.hours()).await;
    c.remove("gone").await.unwrap();
    c.start("gone", &()).await.unwrap();
    pass(&rt, 1.hours()).await;
    assert_eq!(c.get("gone").await.unwrap().unwrap().open, ["letter"]);
}

#[tokio::test]
async fn the_rondine_command() {
    use rondine::operate::Operation;
    use rondine_workflows::{Ask, Details, Summary};
    let app = || App::new("flows").workflows(workflows![order, talks]);
    let rt = runtime(app());
    let ask = |a: Ask| {
        let (app, ctx) = (app(), rt.ctx().clone());
        async move { app.handle_operation(&ctx, Operation { name: "workflows".into(), input: serde_json::to_value(a).unwrap() }).await.into_result() }
    };
    client(&rt, order).start("cmd", &"same".into()).await.unwrap();
    client(&rt, order).send("cmd", "note", &"secret note").await.unwrap();
    client(&rt, talks).start("cmd", &1).await.unwrap();
    rt.drain().await.unwrap();
    let (o, t, id) = ("order".to_owned(), "talks".to_owned(), "cmd".to_owned());

    let all = |state| Ask::List { workflow: None, state, limit: 10 };
    let list: Vec<Summary> = serde_json::from_value(ask(all(None)).await.unwrap()).unwrap();
    assert_eq!(list.len(), 2);
    let failed: Vec<Summary> = serde_json::from_value(ask(all(Some(State::Failed))).await.unwrap()).unwrap();
    assert_eq!((failed.len(), failed[0].workflow.as_str()), (1, "order"));

    let hidden = ask(Ask::Show { workflow: o.clone(), id: id.clone(), contents: false }).await.unwrap();
    assert!(!hidden.to_string().contains("secret note"), "contents only when asked for: {hidden}");
    let shown: Details = serde_json::from_value(ask(Ask::Show { workflow: o.clone(), id: id.clone(), contents: true }).await.unwrap()).unwrap();
    assert_eq!(shown.done.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), ["charge", "ship", "note", "refund"]);
    assert_eq!(shown.done[2].result, Some("secret note".into()));

    fix("cmd");
    ask(Ask::Retry { workflow: o.clone(), id: id.clone(), from: None }).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, order, "cmd").await.0, State::Completed);
    ask(Ask::Pause { workflow: t.clone(), id: id.clone(), reason: "why".into() }).await.unwrap();
    assert_eq!(result(&rt, talks, "cmd").await, (State::Paused, None, "why".into()));
    ask(Ask::Resume { workflow: t.clone(), id: id.clone() }).await.unwrap();
    ask(Ask::Cancel { workflow: t, id: id.clone(), reason: "enough".into() }).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, talks, "cmd").await.0, State::Cancelled);
    let e = ask(Ask::Retry { workflow: "ordr".into(), id, from: None }).await.unwrap_err();
    assert!(e.message().contains("it has order, talks"), "{e}");
}

// ------------------------------------------------------------------ at most once

#[workflow]
async fn invoice(wf: Wf, mode: String) -> Result<String> {
    let id = wf.id();
    let ok = fixed(&id);
    wf.step("prepare", move |s| async move { did(&s, "prepare"); Ok(()) }).await?;
    let m = mode.clone();
    let email = wf
        .step("email", move |s| {
            let m = m.clone();
            async move {
                did(&s, "email");
                match m.as_str() {
                    _ if ok => {}
                    "refused" => return Err(Error::unavailable("no answer")),
                    "slow" | "sibling" => std::future::pending().await,
                    _ => {}
                }
                Ok("sent".to_owned())
            }
        })
        .at_most_once()
        .timeout(5.seconds());
    let book = |m: String| wf.step("book", move |s| {
        let bad = !ok && m != "refused" && m != "slow";
        async move { did(&s, "book"); if bad { Err(Error::invalid("closed")) } else { Ok("booked".to_owned()) } }
    });
    if mode == "sibling" {
        let (a, b) = futures::try_join!(email.into_future(), book(mode).into_future())?;
        return Ok(format!("{a} {b}"));
    }
    let a = email.await?;
    Ok(format!("{a} {}", book(mode).await?))
}

fn count(run: &str, what: &str) -> usize {
    done(run).iter().filter(|d| *d == what).count()
}

#[tokio::test]
async fn only_naming_it_repeats_a_step_that_runs_at_most_once() {
    let rt = runtime(App::new("flows").workflows(workflows![invoice]));
    let c = client(&rt, invoice);
    for (mode, why) in [("refused", "no answer"), ("slow", "it isn't known whether it was done")] {
        c.start(mode, &mode.into()).await.unwrap();
        pass(&rt, 1.hours()).await;
        let (state, _, error) = result(&rt, invoice, mode).await;
        assert!(state == State::Failed && error.contains(why), "{mode}: {error}");
        assert_eq!(count(mode, "email"), 1, "not tried again");

        fix(mode);
        let e = c.retry(mode).await.unwrap_err();
        assert!(e.kind() == ErrorKind::Conflict && e.message().contains("`email`"), "{e}");
        // starting before it keeps what is known about it
        c.retry_from(mode, "prepare").await.unwrap();
        pass(&rt, 1.hours()).await;
        let (state, _, error) = result(&rt, invoice, mode).await;
        assert!(state == State::Failed && error.contains(why), "{mode}: {error}");
        assert_eq!((count(mode, "prepare"), count(mode, "email")), (2, 1));

        c.retry_from(mode, "email").await.unwrap();
        pass(&rt, 1.hours()).await;
        assert_eq!(result(&rt, invoice, mode).await.1.unwrap(), "sent booked");
        assert_eq!(count(mode, "email"), 2);
        testing::replay(rt.ctx(), invoice, &c.history(mode).await.unwrap().unwrap()).await.unwrap();
    }
}

#[tokio::test]
async fn trying_something_else_again_keeps_the_result() {
    let rt = runtime(App::new("flows").workflows(workflows![invoice]));
    let c = client(&rt, invoice);
    c.start("later", &"later".into()).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, invoice, "later").await.2, "closed");
    fix("later");
    c.retry_from("later", "prepare").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, invoice, "later").await.1.unwrap(), "sent booked");
    assert_eq!((count("later", "prepare"), count("later", "email"), count("later", "book")), (2, 1, 2));
}

#[tokio::test]
async fn a_step_given_up_while_it_ran_is_not_repeated_either() {
    let rt = runtime(App::new("flows").workflows(workflows![invoice]));
    let c = client(&rt, invoice);
    c.start("sibling", &"sibling".into()).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, invoice, "sibling").await.2, "closed");
    assert_eq!(count("sibling", "email"), 1);
    fix("sibling");
    c.retry("sibling").await.unwrap();
    rt.drain().await.unwrap();
    let error = result(&rt, invoice, "sibling").await.2;
    assert!(error.contains("given up while it ran"), "{error}");
    assert_eq!(count("sibling", "email"), 1);
    c.retry_from("sibling", "email").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(result(&rt, invoice, "sibling").await.1.unwrap(), "sent booked");
    assert_eq!(count("sibling", "email"), 2);
}
