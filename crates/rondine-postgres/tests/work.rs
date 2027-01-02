//! What several processes, crashes and lost connections must not break; see `common` for the servers.

mod common;

use common::Database;
use rondine::field;
use rondine::blob::{BlobStore, PresignMethod};
use rondine::prelude::*;
use rondine::store::{Condition, DocStore, QueryRequest, WriteKind, WriteOp};
use rondine::{BlobRef, ErrorKind, SortKey};
use rondine_fetch::server::Stop;
use rondine_local::LocalRuntime;
use rondine_postgres::{Db, Due, Kind, PgDocs, PgQueue, Uploads, Waiting, Watched, Worker, UPKEEP};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "counters", partition_key = place, sort_key = id, index(name = by_note, partition_key = note, sort_key = id))]
struct Counter {
    place: String,
    id: String,
    note: String,
    n: i64,
}

/// What the handlers of all tests saw, each test under names of its own.
static SEEN: Mutex<BTreeMap<String, Vec<i64>>> = Mutex::new(BTreeMap::new());
/// What runs at the moment.
static RUNNING: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

fn see(name: &str, n: i64) {
    SEEN.lock().unwrap().entry(name.to_owned()).or_default().push(n);
}

fn seen(name: &str) -> Vec<i64> {
    SEEN.lock().unwrap().get(name).cloned().unwrap_or_default()
}

/// Two at the same time would be a mistake.
struct Alone(String);

impl Alone {
    fn new(name: &str) -> Self {
        let n = { *RUNNING.lock().unwrap().entry(name.to_owned()).and_modify(|n| *n += 1).or_insert(1) };
        if n > 1 {
            see(&format!("{name} overlaps"), n as i64);
        }
        Alone(name.to_owned())
    }
}

impl Drop for Alone {
    fn drop(&mut self) {
        *RUNNING.lock().unwrap().get_mut(&self.0).unwrap() -= 1;
    }
}

#[on_change]
async fn counted(ctx: Ctx, change: Change<Counter>) -> Result<()> {
    let Change::Upsert(c) = change else { return Ok(()) };
    if c.note == "other" {
        return Ok(());
    }
    let _alone = Alone::new(&c.place);
    see(&c.place, c.n);
    match c.note.as_str() {
        "slow" => ctx.sleep(Duration::from_millis(2)).await,
        "hangs" if seen(&c.place).len() == 1 => std::future::pending().await,
        "broken" => return Err(Error::internal("planned\0")),
        _ => {}
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "tasks", max_attempts = 2)]
struct Task {
    name: String,
    /// How many of its first attempts never end.
    hang: usize,
    /// For how long it computes without giving its thread back.
    #[serde(default)]
    block_ms: u64,
}

#[on_message]
async fn task(ctx: Ctx, t: Task) -> Result<()> {
    let _alone = Alone::new(&t.name);
    see(&t.name, 0);
    std::thread::sleep(Duration::from_millis(t.block_ms));
    if seen(&t.name).len() <= t.hang {
        std::future::pending::<()>().await;
    }
    ctx.sleep(Duration::from_millis(5)).await;
    Ok(())
}

/// Only for `schedules_run_once`: the real time can pass a full hour during any test.
static TICKS_FAIL: AtomicBool = AtomicBool::new(false);

#[schedule(cron = "0 * * * *", run = once_globally)]
async fn hourly(ctx: Ctx, tick: Tick) -> Result<()> {
    see("hourly", tick.scheduled_at.as_millis());
    ctx.sleep(Duration::from_millis(50)).await;
    if TICKS_FAIL.load(SeqCst) { Err(Error::unavailable("planned")) } else { Ok(()) }
}

#[schedule(cron = "0 * * * *", run = once_globally)]
async fn quiet(_: Ctx, _: Tick) -> Result<()> {
    Ok(())
}

fn app() -> App {
    App::new("work").tables(tables![Counter]).on_change(counted).on_message(task)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "others", partition_key = id)]
struct Other {
    id: String,
}

#[on_change]
async fn other_changed(_: Ctx, _: Change<Other>) -> Result<()> {
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "others")]
struct OtherTask {}

#[on_message]
async fn other_task(_: Ctx, _: OtherTask) -> Result<()> {
    Ok(())
}

#[on_change]
async fn also_counted(_: Ctx, change: Change<Counter>) -> Result<()> {
    if let Change::Upsert(c) = change {
        see(&format!("{} also", c.place), c.n);
    }
    Ok(())
}

#[derive(Bucket)]
#[bucket(name = "pictures")]
struct Pictures;

#[derive(Bucket)]
#[bucket(name = "papers")]
struct Papers;

#[on_upload(Pictures)]
async fn picture(_: Ctx, file: BlobRef) -> Result<()> {
    see(&file.key, 1);
    Ok(())
}

#[on_upload(Papers)]
async fn paper(_: Ctx, file: BlobRef) -> Result<()> {
    see(&file.key, 2);
    Ok(())
}

/// The version before, which has other handlers.
fn old_app() -> App {
    App::new("work").tables(tables![Counter, Other]).on_change(other_changed).on_message(other_task)
}

/// One process of the app.
struct Process {
    db: Db,
    ctx: Ctx,
    docs: Arc<PgDocs>,
    worker: Arc<Worker>,
}

impl Process {
    async fn start(database: &Database) -> Self {
        Self::with(database, app(), None).await
    }

    fn worker_with(&self, app: App, change: impl FnOnce(Worker) -> Worker) -> Worker {
        change(Worker::new(Arc::new(app), self.ctx.clone(), self.db.clone(), true))
    }

    /// With another limit for the handlers than that of Rondine.
    async fn with(database: &Database, app: App, max: Option<Duration>) -> Self {
        let (db, app) = (database.open().await, Arc::new(app));
        let local = LocalRuntime::in_memory(self::app()).unwrap();
        let (ctx, docs) = common::platform(&db, &app, local.ctx());
        let worker = Worker::new(app, ctx.clone(), db.clone(), true);
        let worker = Arc::new(match max {
            Some(max) => worker.with_max_duration(max),
            None => worker,
        });
        worker.announce().await.unwrap();
        Process { db, ctx, docs, worker }
    }

    async fn drain(&self) -> usize {
        self.worker.drain(&Stop::never()).await.unwrap()
    }
}

async fn processes(database: &Database, n: usize) -> Vec<Process> {
    futures::future::join_all((0..n).map(|_| Process::start(database))).await
}

fn counter(place: &str, id: &str, note: &str) -> Counter {
    Counter { place: place.into(), id: id.into(), note: note.into(), n: 0 }
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let started = Instant::now();
    while !done().await {
        assert!(started.elapsed() < Duration::from_secs(30), "{what} didn't happen");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Four processes add to one counter per partition, and to other documents of it. Whoever reads the changes meanwhile never
/// finds one that was inserted before what was there already, and four processes that deliver them see every partition count without a gap.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writers_see_changes_in_order() {
    const PLACES: [&str; 3] = ["order-a", "order-b", "order-c"];
    const EACH: i64 = 40;
    let Some(database) = common::database().await else { return };
    let all = processes(&database, 4).await;
    for p in PLACES {
        all[0].ctx.table::<Counter>().insert(&counter(p, "n", "slow")).await.unwrap();
    }
    let writing = Arc::new(AtomicBool::new(true));
    let reader = {
        let (client, writing) = (database.direct().await, writing.clone());
        tokio::spawn(async move {
            let (mut known, mut last, mut looks) = (HashSet::new(), HashMap::<String, i64>::new(), 0);
            while writing.load(SeqCst) {
                let rows = client.query("SELECT pk, seq FROM changes ORDER BY seq", &[]).await.unwrap();
                for r in rows {
                    let (pk, seq): (String, i64) = (r.get(0), r.get(1));
                    if known.insert(seq) {
                        let before = last.insert(pk.clone(), seq).unwrap_or(0);
                        assert!(before < seq, "change {seq} of {pk} appeared after {before}");
                    }
                }
                looks += 1;
            }
            (known.len(), looks)
        })
    };
    let writers = all.iter().flat_map(|p| PLACES.iter().flat_map(move |place| [(p, place), (p, place)])).map(|(p, place)| {
        let ctx = p.ctx.clone();
        tokio::spawn(async move {
            for _ in 0..EACH {
                let id = format!("{:x}", ctx.platform().random_u128());
                ctx.table::<Counter>().insert(&counter(place, &id, "other")).await.unwrap();
                ctx.table::<Counter>().patch(&Counter::key(&place.to_string(), &"n".to_owned())).add(field!(Counter::n), 1).await.unwrap();
            }
        })
    });
    for w in writers.collect::<Vec<_>>() {
        w.await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    writing.store(false, SeqCst);
    let (found, looks) = reader.await.unwrap();
    let total = EACH * 8;
    assert_eq!(found as i64, (2 * total + 1) * 3);
    assert!(looks > 20, "the reader looked only {looks} times");

    futures::future::join_all(all.iter().map(Process::drain)).await;
    for p in PLACES {
        assert_eq!(seen(p), (0..=total).collect::<Vec<_>>(), "{p}");
        assert_eq!(seen(&format!("{p} overlaps")), [0; 0], "{p} was delivered by two at once");
    }
}

/// While the changes are delivered: a partition that looked empty just now gets its next change too.
#[tokio::test(flavor = "multi_thread")]
async fn no_change_is_forgotten() {
    const PLACE: &str = "forgotten";
    let Some(database) = common::database().await else { return };
    let all = processes(&database, 3).await;
    all[0].ctx.table::<Counter>().insert(&counter(PLACE, "n", "")).await.unwrap();
    let writing = Arc::new(AtomicBool::new(true));
    let workers: Vec<_> = all.iter().map(|p| (p.worker.clone(), writing.clone())).collect();
    let workers: Vec<_> = workers.into_iter().map(|(w, writing)| tokio::spawn(async move {
        while writing.load(SeqCst) {
            w.drain(&Stop::never()).await.unwrap();
        }
    })).collect();
    for i in 1..=300 {
        all[i % 3].ctx.table::<Counter>().patch(&Counter::key(&PLACE.to_owned(), &"n".to_owned())).add(field!(Counter::n), 1).await.unwrap();
    }
    // nobody looks for it again: if it isn't marked as due, it stays
    until("the last change", async || seen(PLACE).last() == Some(&300)).await;
    writing.store(false, SeqCst);
    for w in workers {
        w.await.unwrap();
    }
    assert_eq!(seen(PLACE), (0..=300).collect::<Vec<_>>());
    let rows = database.direct().await.query("SELECT 1 FROM feeds UNION ALL SELECT 1 FROM changes", &[]).await.unwrap();
    assert!(rows.is_empty(), "{} rows are left", rows.len());
}

/// The moment that matters, held open: a change that isn't committed yet, while a worker finds nothing more to do.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_waits_for_a_write_that_is_under_way() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    p.ctx.table::<Counter>().insert(&counter("under-way", "n", "")).await.unwrap();
    let mut client = database.direct().await;
    // what a write does, with the lock as in `lock_id`
    let tx = client.transaction().await.unwrap();
    let lock = "SELECT pg_advisory_xact_lock(('x' || encode(substr(part, 1, 8), 'hex'))::bit(64)::bigint) FROM feeds";
    tx.query(lock, &[]).await.unwrap();
    let change = "INSERT INTO changes (part, tbl, pk, sk, body, meta) SELECT part, tbl, pk, sk, replace(body, ':0', ':1'), meta FROM changes";
    assert_eq!(tx.execute(change, &[]).await.unwrap(), 1);
    assert_eq!(tx.execute("INSERT INTO feeds (part, tbl, free_at) SELECT part, tbl, 0 FROM feeds ON CONFLICT DO NOTHING", &[]).await.unwrap(), 0);
    let worker = p.worker.clone();
    let run = tokio::spawn(async move { worker.drain(&Stop::never()).await.unwrap() });
    until("the first change", async || seen("under-way") == [0]).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    tx.commit().await.unwrap();
    run.await.unwrap();
    p.drain().await;
    assert_eq!(seen("under-way"), [0, 1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_run_once_among_many() {
    let Some(database) = common::database().await else { return };
    let all = processes(&database, 4).await;
    let names: Vec<String> = (0..100).map(|i| format!("once-{i}")).collect();
    for name in &names {
        all[0].ctx.send(Task { name: name.clone(), hang: 0, block_ms: 0 }).await.unwrap();
    }
    let ran = futures::future::join_all(all.iter().map(Process::drain)).await;
    assert_eq!(ran.iter().sum::<usize>(), 100);
    assert!(ran.iter().all(|n| *n > 5), "the work wasn't shared: {ran:?}");
    for name in &names {
        assert_eq!(seen(name).len(), 1, "{name}");
    }
}

/// Starts the work of `p` and ends it like a crash as soon as `name` was seen `times` times.
async fn crash(p: &Process, name: &str, times: usize) {
    let worker = p.worker.clone();
    let run = tokio::spawn(async move { worker.drain(&Stop::never()).await });
    until(name, async || seen(name).len() >= times).await;
    run.abort();
    let _ = run.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn work_of_a_dead_process_is_taken_over() {
    let Some(database) = common::database().await else { return };
    let all = processes(&database, 2).await;
    // the clock of one is all that counts here
    let (dead, alive) = (&all[0], &all[1]);

    alive.ctx.table::<Counter>().insert(&counter("crash-change", "n", "hangs")).await.unwrap();
    crash(dead, "crash-change", 1).await;
    assert_eq!(alive.drain().await, 0, "the lease has not ended");
    alive.db.advance(Duration::from_secs(61));
    alive.drain().await;
    assert_eq!(seen("crash-change"), [0, 0]);

    let p = processes(&database, 1).await.remove(0);
    p.ctx.send(Task { name: "crash-once".into(), hang: 1, block_ms: 0 }).await.unwrap();
    crash(&p, "crash-once", 1).await;
    p.db.advance(Duration::from_secs(61));
    p.drain().await;
    assert_eq!(seen("crash-once").len(), 2);

    // it takes down every process that tries: after the last attempt nobody does
    p.ctx.send(Task { name: "crash-always".into(), hang: 9, block_ms: 0 }).await.unwrap();
    for n in 1..=2 {
        crash(&p, "crash-always", n).await;
        p.db.advance(Duration::from_secs(61));
    }
    p.drain().await;
    assert_eq!(seen("crash-always").len(), 2);
    let dead = PgQueue::new(p.db.clone()).dead_letters(10).await.unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert!(dead[0].attempts == 2 && dead[0].error.contains("the process ended"), "{dead:?}");
}

/// Long handlers keep their work: the lease is renewed every 20 s. This takes real time.
#[tokio::test(flavor = "multi_thread")]
async fn leases_are_renewed() {
    let Some(database) = common::database().await else { return };
    let all = processes(&database, 2).await;
    all[0].ctx.send(Task { name: "long".into(), hang: 1, block_ms: 0 }).await.unwrap();
    let worker = all[0].worker.clone();
    let run = tokio::spawn(async move { worker.drain(&Stop::never()).await });
    until("the start", async || seen("long").len() == 1).await;
    let client = database.direct().await;
    let free_at = async || client.query_one("SELECT free_at FROM messages", &[]).await.unwrap().get::<_, i64>(0);
    let first = free_at().await;
    until("a renewal", async || free_at().await > first + 15_000).await;
    // somebody else took it, as after a long loss of the connection: ours ends, and records nothing
    client.batch_execute("UPDATE messages SET holder = 'other'").await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("it goes on without a lease").unwrap().unwrap();
    assert_eq!(client.query_one("SELECT holder FROM messages", &[]).await.unwrap().get::<_, String>(0), "other");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broken_change_is_set_aside() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    let t = p.ctx.table::<Counter>();
    t.insert(&counter("broken", "a", "broken")).await.unwrap();
    t.insert(&Counter { n: 7, ..counter("broken", "b", "") }).await.unwrap();
    for n in 1..=5 {
        p.drain().await;
        let want = if n < 5 { vec![0; n] } else { vec![0, 0, 0, 0, 0, 7] };
        assert_eq!(seen("broken"), want, "after {n} attempts");
        p.db.advance(Duration::from_secs(61));
    }
    let rows = database.direct().await.query("SELECT sk, error FROM failed_changes", &[]).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].get::<_, &str>(0), rows[0].get::<_, &str>(1)), ("a", "Internal: counted: planned"));
}

/// A server that stops cuts off what takes too long, and that attempt doesn't count.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_costs_no_attempt() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    p.ctx.send(Task { name: "deploy".into(), hang: 3, block_ms: 0 }).await.unwrap();
    // it may be tried twice, and is stopped three times
    for n in 1..=3 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let worker = p.worker.clone();
        let work = |stop: Stop| async move { assert!(worker.drain(&stop).await.unwrap() > 0) };
        let stop = until("the handler", async || seen("deploy").len() == n);
        rondine_fetch::server::serve("test", listener, stop, Duration::from_millis(50), |_| async { unreachable!() }, work, async {}).await;
    }
    p.drain().await;
    assert_eq!(seen("deploy").len(), 4);
    assert!(PgQueue::new(p.db.clone()).dead_letters(1).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn schedules_run_once() {
    const HOUR: Duration = Duration::from_secs(3600);
    let Some(database) = common::database().await else { return };
    let p = Process::with(&database, app(), None).await;
    // not close to a full hour
    let into = p.db.now().as_millis() as u64 % 3_600_000;
    p.db.advance(Duration::from_millis(3_600_000 + 600_000 - into));
    let worker = Arc::new(p.worker_with(app().schedule(hourly), |w| w));
    let workers: Vec<_> = (0..4).map(|_| worker.clone()).collect();
    let run = async || {
        futures::future::join_all(workers.iter().map(|w| async { w.drain(&Stop::never()).await.unwrap() })).await;
        seen("hourly")
    };
    let hour = |n: i64| (p.db.now().as_millis() / 3_600_000 - n) * 3_600_000;
    worker.announce().await.unwrap();
    assert_eq!(run().await, [0; 0], "a new schedule counts from now on");
    p.db.advance(HOUR);
    let mut want = vec![hour(0)];
    assert_eq!(run().await, want);
    // another start changes nothing
    worker.announce().await.unwrap();
    assert_eq!(run().await, want);
    // missed times become one run
    p.db.advance(5 * HOUR);
    want.push(hour(0));
    assert_eq!(run().await, want);
    // a run that fails is tried four times, in 10, 20 and 40 s
    TICKS_FAIL.store(true, SeqCst);
    p.db.advance(HOUR);
    let due = hour(0);
    for _ in 0..6 {
        run().await;
        p.db.advance(Duration::from_secs(41));
    }
    want.extend([due; 4]);
    assert_eq!(run().await, want);
    TICKS_FAIL.store(false, SeqCst);
    p.db.advance(HOUR);
    want.push(hour(0));
    assert_eq!(run().await, want);
}

/// Every connection of the server is cut again and again, as in a failover.
#[tokio::test(flavor = "multi_thread")]
async fn lost_connections_lose_no_write() {
    const PLACE: &str = "cut";
    let Some(database) = common::database().await else { return };
    let all = processes(&database, 2).await;
    let writing = Arc::new(AtomicBool::new(true));
    let workers: Vec<_> = all.iter().map(|p| {
        let (w, writing) = (p.worker.clone(), writing.clone());
        tokio::spawn(async move {
            while writing.load(SeqCst) {
                if let Err(e) = w.drain(&Stop::never()).await {
                    assert_eq!(e.kind(), ErrorKind::Unavailable, "{e}");
                }
            }
        })
    }).collect();
    let writers: Vec<_> = (0..8).map(|w| {
        let (ctx, writing) = (all[w % 2].ctx.clone(), writing.clone());
        tokio::spawn(async move {
            let (mut stored, mut failed, mut i) = (Vec::new(), 0, 0);
            while writing.load(SeqCst) {
                let id = format!("{w}-{i}");
                i += 1;
                match ctx.table::<Counter>().insert(&counter(PLACE, &id, "")).await {
                    Ok(_) => stored.push(id),
                    Err(e) => {
                        assert_eq!(e.kind(), ErrorKind::Unavailable, "{e}");
                        failed += 1;
                    }
                }
            }
            (stored, failed)
        })
    }).collect();
    let client = database.direct().await;
    let cut = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()";
    let mut cuts = 0;
    for _ in 0..12 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        cuts += client.query(cut, &[]).await.unwrap().len();
    }
    writing.store(false, SeqCst);
    let (mut stored, mut failed) = (Vec::new(), 0);
    for w in writers {
        let (s, f) = w.await.unwrap();
        stored.extend(s);
        failed += f;
    }
    for w in workers {
        w.await.unwrap();
    }
    eprintln!("{} writes, {failed} errors, {cuts} connections cut", stored.len());
    assert!(cuts > 12 && failed > 0 && stored.len() > 50, "{} writes, {failed} errors, {cuts} cuts", stored.len());
    let keys: Vec<_> = stored.iter().map(|id| (PLACE.to_owned(), id.clone())).collect();
    for k in keys.chunks(100) {
        assert!(all[0].docs.get_many("counters", k).await.unwrap().iter().all(Option::is_some), "a write is lost");
    }
    // what was taken when the connection was lost is free after a minute
    for p in &all {
        p.db.advance(Duration::from_secs(61));
        p.drain().await;
    }
    let left = client.query("SELECT 1 FROM changes UNION ALL SELECT 1 FROM failed_changes", &[]).await.unwrap();
    assert!(left.is_empty(), "{} changes are left", left.len());
    assert!(seen(PLACE).len() >= stored.len(), "{} changes of {} arrived", seen(PLACE).len(), stored.len());
}

/// A request that ends early, in the middle of a write, leaves no lock behind.
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_write_locks_nothing() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    for i in 0..200u64 {
        let (ctx, id) = (p.ctx.clone(), i.to_string());
        let write = tokio::spawn(async move { ctx.table::<Counter>().insert(&counter("abandoned", &id, "")).await.map(drop) });
        tokio::time::sleep(Duration::from_micros(i * 20)).await;
        write.abort();
    }
    let last = counter("abandoned", "last", "");
    tokio::time::timeout(Duration::from_secs(5), p.ctx.table::<Counter>().insert(&last)).await.expect("the partition is locked").unwrap();
}

/// As long as keys may be, and impossible to compress.
#[tokio::test(flavor = "multi_thread")]
async fn the_longest_keys_fit() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    let long = || {
        let mut b = [0u8; 1023];
        getrandom::getrandom(&mut b).unwrap();
        b.iter().map(|x| char::from(b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"[usize::from(x % 64)])).collect::<String>()
    };
    let (pk, sk, ipk, isk) = (long(), long(), long(), long());
    let write = |sk: &str, body: &str| WriteOp {
        table: "counters".into(),
        pk: pk.clone(),
        sk: sk.to_owned(),
        kind: WriteKind::Put(serde_json::json!({ "text": body })),
        condition: Condition::None,
        indexes: vec![rondine::entity::IndexKey { index: "by_note".into(), pk: ipk.clone(), sk: isk.clone() }],
        expires_at: None,
        trace: None,
    };
    // `jsonb` would refuse this character
    p.docs.write(write(&sk, "a\0b")).await.unwrap();
    let got = p.docs.get("counters", &pk, &sk).await.unwrap().unwrap();
    assert_eq!(got.body.unwrap()["text"], "a\0b");
    // equal sort keys in an index, one page each
    for more in ["x", "y", "z"] {
        p.docs.write(write(more, "")).await.unwrap();
    }
    let (mut cursor, mut found) = (None, HashSet::new());
    loop {
        let q = QueryRequest { table: "counters".into(), index: Some("by_note".into()), pk: ipk.clone(), sort: None, descending: false, limit: 1, cursor };
        let got = p.docs.query(q).await.unwrap();
        found.extend(got.items.into_iter().map(|d| d.sk));
        cursor = got.cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(found, [sk.as_str(), "x", "y", "z"].map(str::to_owned).into());
}

/// By their bytes, although the database has the sort order of a language.
#[tokio::test(flavor = "multi_thread")]
async fn keys_sort_by_their_bytes() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    let order = ["A-b", "Z", "a", "a b", "a-b", "ab", "b", "\u{d7ff}", "\u{e000}", "\u{10ffff}", "\u{10ffff}a"];
    for id in order {
        p.ctx.table::<Counter>().insert(&counter("sorted", id, "same")).await.unwrap();
    }
    let ids = async |index: Option<&str>, pk: &str, sort, descending| {
        let q = QueryRequest { table: "counters".into(), index: index.map(str::to_owned), pk: pk.into(), sort, descending, limit: 100, cursor: None };
        p.docs.query(q).await.unwrap().items.into_iter().map(|d| d.sk).collect::<Vec<_>>()
    };
    assert_eq!(ids(None, "sorted", None, false).await, order);
    assert_eq!(ids(Some("by_note"), "same", None, true).await, order.iter().rev().copied().collect::<Vec<_>>());
    assert_eq!(ids(None, "sorted", Some(SortKey::BeginsWith("a".into())), false).await, ["a", "a b", "a-b", "ab"]);
    assert_eq!(ids(None, "sorted", Some(SortKey::BeginsWith("\u{d7ff}".into())), false).await, ["\u{d7ff}"]);
    assert_eq!(ids(None, "sorted", Some(SortKey::BeginsWith("\u{10ffff}".into())), false).await, ["\u{10ffff}", "\u{10ffff}a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn processes_start_together() {
    let Some(database) = common::database().await else { return };
    // each one creates the tables, or finds them
    let all = processes(&database, 10).await;
    all[3].ctx.table::<Counter>().insert(&counter("start", "n", "")).await.unwrap();
    let again = Process::start(&database).await;
    assert!(again.ctx.table::<Counter>().get(&Counter::key(&"start".to_owned(), &"n".to_owned())).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn expired_documents_are_removed() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    let t = p.ctx.table::<Counter>();
    for i in 0..5 {
        t.insert(&counter("expired", &i.to_string(), "")).await.unwrap();
        t.delete(&Counter::key(&"expired".to_owned(), &i.to_string())).await.unwrap();
    }
    assert_eq!(p.docs.purge_expired(3).await.unwrap(), 0);
    p.db.advance(rondine::limits::TOMBSTONE_TTL + Duration::from_secs(1));
    assert_eq!(p.docs.purge_expired(3).await.unwrap(), 3);
    assert_eq!(p.docs.purge_expired(3).await.unwrap(), 2);
}

/// During a deploy, the old version writes and works too. It must neither lose nor use up what only the new one handles.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_version_leaves_the_work_of_the_new_one() {
    let Some(database) = common::database().await else { return };
    let new = Process::with(&database, app().schedule(quiet), None).await;
    let old = Process::with(&database, old_app(), None).await;
    let client = database.direct().await;
    let count = async |table: &str| client.query(&format!("SELECT 1 FROM {table}"), &[]).await.unwrap().len();

    old.ctx.table::<Counter>().insert(&counter("rolling", "n", "")).await.unwrap();
    new.ctx.send(Task { name: "rolling-task".into(), hang: 0, block_ms: 0 }).await.unwrap();
    // also when a schedule is due
    old.db.advance(Duration::from_secs(3600));
    assert_eq!(old.drain().await, 0, "the old version took something");
    assert_eq!(count("schedules WHERE attempts = 0").await, 1);
    new.drain().await;
    assert_eq!(seen("rolling"), [0]);
    assert_eq!(seen("rolling-task").len(), 1);

    // now a deploy that removes the handlers: changes go at once, messages become dead letters after a week
    new.ctx.table::<Counter>().insert(&counter("removed", "n", "")).await.unwrap();
    new.ctx.send(Task { name: "removed-task".into(), hang: 0, block_ms: 0 }).await.unwrap();
    old.worker.settle().await.unwrap();
    assert_eq!((count("schedules").await, count("handlers").await), (0, 2));
    assert_eq!((count("changes").await, count("feeds").await), (0, 0), "nobody wants them any more");
    old.ctx.table::<Counter>().insert(&counter("removed", "later", "")).await.unwrap();
    assert_eq!(count("changes").await, 0);
    old.db.advance(Duration::from_secs(6 * 24 * 3600));
    assert_eq!(old.drain().await, 0);
    old.db.advance(Duration::from_secs(24 * 3600));
    assert_eq!(old.drain().await, 1);
    assert_eq!(count("messages").await, 0);
    let dead = PgQueue::new(old.db.clone()).dead_letters(10).await.unwrap();
    assert!(dead.len() == 1 && dead[0].attempts == 0 && dead[0].error.contains("no version"), "{dead:?}");
}

/// The old version has a handler for the same table, and for the same queue of new files, but the new one has another one too.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_version_leaves_what_a_second_handler_wants() {
    let Some(database) = common::database().await else { return };
    let base = || App::new("work").tables(tables![Counter]).on_change(counted).on_upload(picture);
    let old = Process::with(&database, base(), None).await;
    let file = async |bucket: &str, key: &str| {
        let message = rondine::arrivals::message(&[BlobRef { bucket: bucket.into(), key: key.into() }]);
        old.ctx.platform().queues().send(rondine::arrivals::QUEUE, message, Duration::ZERO).await.unwrap();
    };
    let t = old.ctx.table::<Counter>();
    t.insert(&counter("second", "a", "")).await.unwrap();
    file("pictures", "second-before").await;
    assert_eq!(old.drain().await, 2, "alone, it does everything");

    let new = Process::with(&database, base().on_change(also_counted).on_upload(paper), None).await;
    t.insert(&Counter { n: 1, ..counter("second", "b", "") }).await.unwrap();
    file("papers", "second-paper").await;
    file("pictures", "second-picture").await;
    // another start of the old one changes nothing
    old.worker.announce().await.unwrap();
    assert_eq!(old.drain().await, 0);
    assert_eq!(new.drain().await, 3);
    assert_eq!((seen("second"), seen("second also")), (vec![0, 1], vec![1]));
    assert_eq!((seen("second-paper"), seen("second-picture")), (vec![2], vec![1]));

    // the deploy failed: the old version stays, and says so
    t.insert(&Counter { n: 2, ..counter("second", "c", "") }).await.unwrap();
    assert_eq!(old.drain().await, 0);
    old.worker.settle().await.unwrap();
    assert_eq!(old.drain().await, 1);
    assert_eq!(seen("second"), [0, 1, 2]);
}

/// A way to the database that can be closed, or lose the answer to a statement.
struct Way {
    url: String,
    open: tokio::sync::watch::Sender<bool>,
    /// The connection ends before the answer to the next statement that has this in it.
    lose: Arc<Mutex<Option<&'static str>>>,
}

impl Way {
    async fn to(database: &Database) -> Self {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (to, name) = database.address();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("{}@{}/{name}", to.0, listener.local_addr().unwrap());
        let (open, lose) = (tokio::sync::watch::Sender::new(true), Arc::new(Mutex::new(None::<&'static str>)));
        let (opened, losing) = (open.subscribe(), lose.clone());
        tokio::spawn(async move {
            while let Ok((mut here, _)) = listener.accept().await {
                let (mut opened, losing, to) = (opened.clone(), losing.clone(), to.1.clone());
                tokio::spawn(async move {
                    if !*opened.borrow() {
                        return;
                    }
                    let mut there = tokio::net::TcpStream::connect(to).await.unwrap();
                    let (mut a, mut b, mut lost) = (vec![0; 65536], vec![0; 65536], false);
                    loop {
                        tokio::select! {
                            n = here.read(&mut a) => {
                                let Ok(n @ 1..) = n else { return };
                                lost |= losing.lock().unwrap().take_if(|what| String::from_utf8_lossy(&a[..n]).contains(*what)).is_some();
                                if there.write_all(&a[..n]).await.is_err() { return }
                            }
                            n = there.read(&mut b) => {
                                let Ok(n @ 1..) = n else { return };
                                if lost || here.write_all(&b[..n]).await.is_err() { return }
                            }
                            _ = async { drop(opened.wait_for(|open| !open).await) } => return,
                        }
                    }
                });
            }
        });
        Way { url, open, lose }
    }
}

/// A process that took a message and never heard of it: the message isn't left to wait, and no attempt is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer_costs_no_attempt() {
    let Some(database) = common::database().await else { return };
    let way = Way::to(&database).await;
    let p = Process::start(&database.by(&way.url)).await;
    p.ctx.send(Task { name: "lost-answer".into(), hang: 0, block_ms: 0 }).await.unwrap();
    *way.lose.lock().unwrap() = Some("UPDATE messages SET attempts");
    assert_eq!(p.drain().await, 1);
    assert!(way.lose.lock().unwrap().is_none(), "no answer was lost");
    assert_eq!(seen("lost-answer").len(), 1);
}

/// Without the database, a handler ends before others can take its work. A short loss changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_handler_ends_with_its_lease() {
    const LEASE: Duration = Duration::from_secs(6);
    let Some(database) = common::database().await else { return };
    let way = Way::to(&database).await;
    let p = Process::start(&database.by(&way.url)).await;
    p.ctx.send(Task { name: "cut-off".into(), hang: 9, block_ms: 0 }).await.unwrap();
    let worker = p.worker_with(app(), |w| w.with_lease(LEASE));
    let run = tokio::spawn(async move { worker.run_one(Kind::Message, &Stop::never()).await });
    until("the start", async || seen("cut-off").len() == 1).await;
    // no renewal at the first try, after 2 s
    tokio::time::sleep(Duration::from_millis(1500)).await;
    way.open.send_replace(false);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    way.open.send_replace(true);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!run.is_finished(), "a short loss ended the handler");
    way.open.send_replace(false);
    let started = Instant::now();
    let _ = tokio::time::timeout(LEASE, run).await.expect("it goes on without a lease").unwrap();
    assert!(started.elapsed() < LEASE);
    assert_eq!(RUNNING.lock().unwrap()["cut-off"], 0);
}

/// A schedule whose time changed gets the new one when the deploy is over, whoever started last.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_time_of_a_schedule_counts_after_the_deploy() {
    let Some(database) = common::database().await else { return };
    let p = Process::with(&database, app().schedule(quiet), None).await;
    let client = database.direct().await;
    client.batch_execute("UPDATE schedules SET cron = '0 0 1 1 *', free_at = 9000000000000").await.unwrap();
    let cron = async || client.query_one("SELECT cron, free_at < 9000000000000 FROM schedules", &[]).await.map(|r| (r.get::<_, String>(0), r.get::<_, bool>(1))).unwrap();
    p.worker.announce().await.unwrap();
    assert_eq!(cron().await, ("0 0 1 1 *".to_owned(), false));
    p.worker.settle().await.unwrap();
    assert_eq!(cron().await, ("0 * * * *".to_owned(), true));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handler_that_hangs_is_ended() {
    let Some(database) = common::database().await else { return };
    let p = Process::with(&database, app(), Some(Duration::from_millis(300))).await;
    p.ctx.send(Task { name: "hanging-task".into(), hang: 9, block_ms: 0 }).await.unwrap();
    let t = p.ctx.table::<Counter>();
    t.insert(&counter("hanging", "a", "hangs")).await.unwrap();
    t.insert(&Counter { n: 7, ..counter("hanging", "b", "") }).await.unwrap();
    for _ in 0..3 {
        tokio::time::timeout(Duration::from_secs(10), p.drain()).await.expect("the worker is blocked");
        p.db.advance(Duration::from_secs(61));
    }
    assert_eq!(seen("hanging"), [0, 0, 7]);
    let dead = PgQueue::new(p.db.clone()).dead_letters(10).await.unwrap();
    assert!(dead.len() == 1 && dead[0].attempts == 2 && dead[0].error.contains("took longer"), "{dead:?}");
}

/// A handler that computes doesn't let its thread go; the lease is renewed all the same. This takes real time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_that_computes_keeps_its_lease() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    p.ctx.send(Task { name: "computing".into(), hang: 0, block_ms: 26_000 }).await.unwrap();
    let worker = p.worker.clone();
    let run = tokio::spawn(async move { worker.drain(&Stop::never()).await.unwrap() });
    until("the start", async || seen("computing").len() == 1).await;
    let client = database.direct().await;
    let free_at = async || client.query_one("SELECT free_at FROM messages", &[]).await.unwrap().get::<_, i64>(0);
    let first = free_at().await;
    tokio::time::sleep(Duration::from_secs(23)).await;
    assert!(free_at().await > first + 15_000, "the lease wasn't renewed");
    assert_eq!(run.await.unwrap(), 1);
}

/// Deploys don't give a broken change more attempts.
#[tokio::test(flavor = "multi_thread")]
async fn stopping_keeps_the_count_of_attempts() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    p.ctx.table::<Counter>().insert(&counter("counted", "a", "broken")).await.unwrap();
    p.drain().await;
    p.db.advance(Duration::from_secs(61));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let worker = p.worker.clone();
    let work = |stop: Stop| async move {
        stop.stopping().await;
        assert!(worker.run_one(Kind::Changes, &stop).await.unwrap());
    };
    rondine_fetch::server::serve("test", listener, async {}, Duration::from_secs(5), |_| async { unreachable!() }, work, async {}).await;
    assert_eq!(seen("counted").len(), 1);
    let row = database.direct().await.query_one("SELECT attempts FROM feeds", &[]).await.unwrap();
    assert_eq!(row.get::<_, i32>(0), 1);
}

/// However much waits for later or for another version of the app.
#[tokio::test(flavor = "multi_thread")]
async fn looking_for_work_is_cheap() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    let client = database.direct().await;
    client
        .batch_execute(
            "INSERT INTO messages (id, queue, body, free_at) SELECT 'later' || n, 'tasks', '', 9000000000000 + n FROM generate_series(1, 20000) n;
             INSERT INTO messages (id, queue, body, free_at)
             SELECT 'other' || n, 'new', '', extract(epoch FROM now()) * 1000 - n FROM generate_series(1, 20000) n;
             ANALYZE messages",
        )
        .await
        .unwrap();
    let stats = "SELECT seq_tup_read, idx_scan, idx_tup_fetch FROM pg_stat_user_tables WHERE relname = 'messages'";
    let before = client.query_one(stats, &[]).await.unwrap();
    // the server adds to its statistics once per second, or later if it is busy
    let looks = std::sync::atomic::AtomicI64::new(0);
    until("the statistics", async || {
        looks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert!(!p.worker.run_one(Kind::Message, &Stop::never()).await.unwrap());
        client.query_one(stats, &[]).await.unwrap().get::<_, i64>(1) > before.get::<_, i64>(1) + 4
    })
    .await;
    let after = client.query_one(stats, &[]).await.unwrap();
    for column in [0, 2] {
        let read = after.get::<_, i64>(column) - before.get::<_, i64>(column);
        let looks = looks.load(std::sync::atomic::Ordering::SeqCst);
        assert!(read < 10 * looks, "{read} rows were read to find nothing {looks} times");
    }
}

/// For a storage that doesn't say when a file arrives.
#[tokio::test(flavor = "multi_thread")]
async fn new_files_are_found_once() {
    let Some(database) = common::database().await else { return };
    let app = || App::new("work").tables(tables![Counter]).on_upload(picture);
    let p = Process::with(&database, app(), None).await;
    let blobs = p.ctx.platform().blobs();
    let uploads = Arc::new(Uploads::new(&app(), p.db.clone(), blobs.clone()));
    let put = async |key: &str, text: &'static str| drop(blobs.put("pictures", key, text.into(), None).await.unwrap());
    let times = |key: &str| seen(key).len();

    // what was there before the first version with a handler isn't new
    put("found-before", "a").await;
    uploads.start().await.unwrap();
    assert_eq!(uploads.look().await.unwrap(), 0);
    // more than a page, with several who look at the same time
    let many: Vec<String> = (0..1100).map(|n| format!("found-{n}/ü b%.txt")).collect();
    futures::future::join_all(many.iter().map(|k| put(k, "a"))).await;
    blobs.put("papers", "found-paper", "a".into(), None).await.unwrap();
    let looks = futures::future::join_all((0..4).map(|_| uploads.look())).await;
    assert_eq!(looks.into_iter().map(Result::unwrap).sum::<usize>(), 1100);
    // a start of another process, such as after a crash
    uploads.start().await.unwrap();
    p.drain().await;
    assert!(many.iter().all(|k| times(k) == 1));
    assert_eq!((times("found-before"), times("found-paper")), (0, 0));

    // replaced, deleted, and back again
    put(&many[0], "b").await;
    blobs.delete("pictures", &many[1]).await.unwrap();
    blobs.delete("pictures", &many[1099]).await.unwrap();
    assert_eq!(uploads.look().await.unwrap(), 1);
    put(&many[1], "a").await;
    assert_eq!(uploads.look().await.unwrap(), 1);
    p.drain().await;
    assert_eq!([0, 1, 2].map(|n| times(&many[n])), [2, 2, 1]);

    // a version without the handler forgets them, and one that has it again starts anew
    p.worker_with(App::new("work").tables(tables![Counter]), |w| w).settle().await.unwrap();
    put("found-without", "a").await;
    uploads.start().await.unwrap();
    assert_eq!(uploads.look().await.unwrap(), 0);
}

/// As whoever wakes the app asks: how much of each kind is due, and the seconds until the next.
async fn due(db: &Db) -> BTreeMap<&'static str, (u32, Option<u64>)> {
    let all = Due::new(db.clone()).ask(3).await.unwrap();
    all.into_iter().map(|Waiting { kind, now, next }| (kind, (now, next.map(|n| n.as_secs_f64().round() as u64)))).collect()
}

/// Whoever wakes the app sees that there is something to do, and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_due_and_who_may_know() {
    let Some(database) = common::database().await else { return };
    let p = Process::with(&database, app().schedule(quiet), None).await;
    let told = p.db.work();
    let is_told = async || tokio::time::timeout(Duration::from_millis(50), told.notified()).await.is_ok();
    let of = async |kind: &str| due(&p.db).await[kind];
    assert_eq!((of("message").await, of("change").await, of(UPKEEP).await), ((0, None), (0, None), (0, None)));
    assert!(of("schedule").await.0 == 0 && of("schedule").await.1.is_some_and(|s| s <= 3600));

    let name = format!("rn_ask_{:x}", p.ctx.platform().random_u128());
    database.direct().await.batch_execute(&format!("CREATE ROLE {name} LOGIN PASSWORD 'ask'; REVOKE CONNECT ON DATABASE {} FROM PUBLIC", database.address().1)).await.unwrap();
    p.db.let_ask("rn_there_is_no_such_role").await.unwrap();
    futures::future::try_join_all((0..5).map(|_| p.db.let_ask(&name))).await.unwrap();
    let url = std::env::var("RONDINE_TEST_POSTGRES").unwrap().replace("postgres:rondine", &format!("{name}:ask"));
    let asks = Db::new(&format!("{url}/{}", database.address().1), 1).unwrap();
    assert_eq!(due(&asks).await, due(&p.db).await);
    let (client, connection) = tokio_postgres::connect(&format!("{url}/{}", database.address().1), tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(connection);
    for table in ["messages", "changes", "docs", "feeds", "schedules", "handlers", "dead_letters"] {
        let e = client.query(&format!("SELECT * FROM {table}"), &[]).await.unwrap_err();
        assert!(e.as_db_error().unwrap().message().contains("permission denied"), "{table}: {e}");
    }

    // only what leaves work tells somebody, such as the schedules of a new version
    assert!(is_told().await && !is_told().await);
    for i in 0..5 {
        p.ctx.send(Task { name: format!("due-{i}"), hang: 0, block_ms: 0 }).await.unwrap();
    }
    assert!(is_told().await && !is_told().await);
    p.ctx.send_delayed(Task { name: "due-later".into(), hang: 0, block_ms: 0 }, Duration::from_secs(600)).await.unwrap();
    assert_eq!(of("message").await, (3, Some(600)), "it counts no further than asked for");
    p.ctx.table::<Counter>().insert(&counter("due", "n", "")).await.unwrap();
    assert!(is_told().await);
    assert_eq!(of("change").await, (1, None));
    p.drain().await;
    assert_eq!((of("message").await, of("change").await), ((0, Some(600)), (0, None)));
    p.ctx.table::<Counter>().get(&Counter::key(&"due".to_owned(), &"n".to_owned())).await.unwrap();
    while is_told().await {}

    // what nobody has a handler for only counts after a week
    p.ctx.platform().queues().send("nobody", "{}".into(), Duration::ZERO).await.unwrap();
    assert_eq!(of("message").await, (0, Some(600)));
    p.db.advance(Duration::from_secs(7 * 24 * 3600 + 1));
    assert_eq!(of("message").await.0, 2);
    p.drain().await;
    assert_eq!(of("message").await, (0, None));

    // an expired document can wait for a day
    p.ctx.table::<Counter>().delete(&Counter::key(&"due".to_owned(), &"n".to_owned())).await.unwrap();
    p.drain().await;
    p.db.advance(rondine::limits::TOMBSTONE_TTL + Duration::from_secs(60));
    assert_eq!(of(UPKEEP).await, (0, None));
    p.db.advance(Duration::from_secs(24 * 3600));
    assert_eq!(of(UPKEEP).await, (1, None));
    p.docs.purge_expired(10).await.unwrap();
    assert_eq!(of(UPKEEP).await, (0, None));
}

/// Looking for new files would keep an app awake, so it happens when there can be some.
#[tokio::test(flavor = "multi_thread")]
async fn when_to_look_for_files() {
    let Some(database) = common::database().await else { return };
    let app = || App::new("work").tables(tables![Counter]).on_upload(picture);
    let p = Process::with(&database, app(), None).await;
    let blobs = Watched::new(&app(), p.db.clone(), p.ctx.platform().blobs());
    let uploads = Uploads::new(&app(), p.db.clone(), p.ctx.platform().blobs());
    uploads.start().await.unwrap();
    let next = async || due(&p.db).await[UPKEEP];
    let told = p.db.work();
    assert_eq!(next().await, (1, None));
    assert_eq!(uploads.look_if_due().await.unwrap(), Some(0));
    assert_eq!(next().await, (0, Some(3600)));
    assert_eq!(uploads.look_if_due().await.unwrap(), None);
    blobs.put("papers", "looked-paper", "a".into(), None).await.unwrap();
    blobs.presign("pictures", "looked-link", PresignMethod::Get, Duration::from_secs(3600)).await.unwrap();
    assert_eq!(next().await, (0, Some(3600)), "no handler, and no upload");

    // the app stores one itself
    blobs.put("pictures", "looked-own", "a".into(), None).await.unwrap();
    told.notified().await;
    assert_eq!(next().await.0, 1);
    assert_eq!(uploads.look_if_due().await.unwrap(), Some(1));
    assert_eq!(next().await, (0, Some(10)), "a look that began before the file could have missed it");
    assert_eq!(uploads.look_if_due().await.unwrap(), None);
    p.db.advance(Duration::from_secs(11));
    assert_eq!(uploads.look_if_due().await.unwrap(), Some(0));
    p.db.advance(Duration::from_secs(31));
    uploads.look_if_due().await.unwrap();
    assert_eq!(next().await, (0, Some(3600)));

    // somebody has a link that is valid for an hour: less and less often, and once more at the end
    blobs.presign("pictures", "looked-later", PresignMethod::Put, Duration::from_secs(3600)).await.unwrap();
    assert_eq!(next().await, (0, Some(10)));
    let (mut looks, mut passed) = (0, 0);
    while passed < 3600 + 300 {
        let seconds = next().await.1.unwrap().max(1);
        assert!(seconds <= 301, "{seconds}");
        p.db.advance(Duration::from_secs(seconds + 1));
        uploads.look_if_due().await.unwrap();
        (looks, passed) = (looks + 1, passed + seconds + 1);
    }
    assert!((15..45).contains(&looks), "{looks}");
    assert_eq!(next().await, (0, Some(3600)));
}

/// Asking stays cheap with a lot of work and many documents, or one app would slow down the others.
#[tokio::test(flavor = "multi_thread")]
async fn asking_is_cheap() {
    let Some(database) = common::database().await else { return };
    let p = Process::start(&database).await;
    let client = database.direct().await;
    client
        .batch_execute(
            "INSERT INTO messages (id, queue, body, free_at) SELECT 'm' || n, CASE WHEN n % 2 = 0 THEN 'tasks' ELSE 'nobody' END, '', (extract(epoch FROM now()) * 1000)::bigint + (n - 150000) * 100 FROM generate_series(1, 300000) n;
             INSERT INTO docs SELECT sha256(('d' || n)::bytea), 's', 't', 'd' || n, '{}', 'e', 0, 0, 'x', 0, false, (extract(epoch FROM now()) * 1000)::bigint + n * 1000 FROM generate_series(1, 300000) n;
             ANALYZE",
        )
        .await
        .unwrap();
    due(&p.db).await;
    let started = Instant::now();
    for _ in 0..20 {
        let all = due(&p.db).await;
        assert_eq!(all["message"].0, 3);
    }
    let each = started.elapsed() / 20;
    eprintln!("asking with 300 000 messages and as many documents: {each:?}");
    assert!(each < Duration::from_millis(50), "{each:?}");
}
