//! Runs the handlers of changes, messages and schedules.
//!
//! No transaction is open while a handler runs. A worker first takes the work: in one short transaction it counts an attempt and
//! makes sure that nobody else gets it for [`LEASE`], which it renews as long as the handler runs. If the process dies, the lease ends,
//! and another worker starts again. A worker that lost its lease, for instance because it couldn't reach the database, can't
//! record anything any more.
//!
//! During a deploy, two versions of an app work side by side. Each takes only the work it has handlers for, and leaves the rest
//! alone.

use crate::db::{lock_id, random, Db};
use rondine::change::RawChange;
use rondine::limits::{MAX_DELIVERY_DURATION, MAX_TICK_DURATION};
use rondine::queue::RawMessage;
use rondine::schedule::{RunPolicy, Tick};
use rondine::store::StoredDoc;
use rondine::{App, Ctx, Error, Result, Timestamp};
use rondine_fetch::server::Stop;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tokio_postgres::types::{ToSql, Type};

/// How long work stays with a worker that isn't heard of any more.
const LEASE: Duration = Duration::from_secs(60);
/// How long one run may deliver the changes of a partition before others get their turn.
const BUDGET: Duration = Duration::from_secs(120);
const PAGE: usize = 50;
/// Then a change is set aside, so that the later ones of its partition arrive.
const CHANGE_ATTEMPTS: u32 = 5;
const TICK_ATTEMPTS: u32 = 4;
/// How long messages wait for a version of the app that has a handler for them.
pub(crate) const ABANDONED: Duration = Duration::from_secs(7 * 24 * 3600);
const CRASHED: &str = "the process ended during the last attempt";

/// What a worker does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The changes of one partition, in order.
    Changes,
    /// One message.
    Message,
    /// One run of a schedule.
    Schedule,
}

impl Kind {
    pub const ALL: [Kind; 3] = [Kind::Changes, Kind::Message, Kind::Schedule];

    /// The one with this [name](Self::name).
    pub fn named(name: &str) -> Option<Kind> {
        Kind::ALL.into_iter().find(|k| k.name() == name)
    }

    /// The table with the leases, its key, and the type of that.
    fn table(self) -> (&'static str, &'static str, Type) {
        match self {
            Kind::Changes => ("feeds", "part", Type::BYTEA),
            Kind::Message => ("messages", "id", Type::TEXT),
            Kind::Schedule => ("schedules", "name", Type::TEXT),
        }
    }

    /// In the table `handlers`, and for [`Due`](crate::Due).
    pub fn name(self) -> &'static str {
        match self {
            Kind::Changes => "change",
            Kind::Message => "message",
            Kind::Schedule => "schedule",
        }
    }

    /// The column that says which handler it is for.
    fn target(self) -> &'static str {
        match self {
            Kind::Changes => "tbl",
            Kind::Message => "queue",
            Kind::Schedule => "name",
        }
    }
}

/// Runs what is due in the database of one app.
pub struct Worker {
    app: Arc<App>,
    ctx: Ctx,
    db: Db,
    leader: bool,
    /// What this version of the app has handlers for.
    tables: Vec<String>,
    queues: Vec<String>,
    /// Those that may not be the only one: kind, table or queue, and what tells one from the others. Also the queues, as `queue`.
    handlers: Vec<(&'static str, String, String)>,
    lease: Duration,
    /// Instead of the limits of Rondine (tests).
    max: Option<Duration>,
}

/// Until when a lease is renewed. A handler that never gives its thread back can't be ended, but others get its work.
#[derive(Clone)]
struct Busy(Arc<Mutex<Instant>>);

impl Busy {
    fn new(max: Duration) -> Self {
        Busy(Arc::new(Mutex::new(Instant::now() + max)))
    }

    /// The next handler starts.
    fn again(&self, max: Duration) {
        *self.0.lock().unwrap_or_else(|p| p.into_inner()) = Instant::now() + max;
    }

    fn over(&self) -> bool {
        Instant::now() > *self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// Work that this worker has taken.
#[derive(Clone)]
struct Claim {
    kind: Kind,
    key: Key,
    holder: String,
    /// From 1, this one included.
    attempt: u32,
}

#[derive(Clone)]
enum Key {
    Part(Vec<u8>),
    Name(String),
}

impl Key {
    fn sql(&self) -> &(dyn ToSql + Sync) {
        match self {
            Key::Part(p) => p,
            Key::Name(n) => n,
        }
    }
}

/// Why a handler didn't come to its end.
enum Cut {
    /// The process has to end.
    Stopped,
    /// Somebody else has the work.
    Lost,
}

fn token() -> String {
    format!("{:032x}", random())
}

/// 1 s, 2 s, 4 s, ... up to a minute.
fn backoff(attempt: u32) -> Duration {
    Duration::from_secs((1 << (attempt.max(1) - 1).min(6)).min(60))
}

fn millis(d: Duration) -> i64 {
    d.as_millis() as i64
}

impl Worker {
    /// `ctx` must use the same database. `leader` says whether schedules that run once globally run here.
    pub fn new(app: Arc<App>, ctx: Ctx, db: Db, leader: bool) -> Self {
        let m = app.manifest();
        let tables: BTreeSet<_> = m.change_handlers.iter().map(|h| h.table.to_owned()).collect();
        let queues = m.message_handlers.iter().map(|h| h.queue.to_owned()).chain([rondine::arrivals::QUEUE.to_owned()]);
        let queues: BTreeSet<_> = queues.filter(|q| app.has_consumer(q)).collect();
        let changes = m.change_handlers.iter().map(|h| (Kind::Changes.name(), h.table.to_owned(), format!("{} {} {:?}", h.table, h.name, h.origin)));
        let files = m.upload_handlers.iter();
        let files = files.map(|h| (Kind::Message.name(), rondine::arrivals::QUEUE.to_owned(), format!("{} {}/{}", h.name, h.bucket, h.prefix)));
        let all = queues.iter().map(|q| ("queue", q.clone(), String::new()));
        let handlers = changes.chain(files).chain(all).collect();
        Worker { tables: tables.into_iter().collect(), queues: queues.into_iter().collect(), handlers, app, ctx, db, leader, lease: LEASE, max: None }
    }

    /// Ends every handler after `max` (tests).
    #[doc(hidden)]
    pub fn with_max_duration(mut self, max: Duration) -> Self {
        self.max = Some(max);
        self
    }

    /// Instead of a minute (tests).
    #[doc(hidden)]
    pub fn with_lease(mut self, lease: Duration) -> Self {
        self.lease = lease;
        self
    }

    /// Tells the database which changes and schedules the app has handlers for. Call it when a process starts, after
    /// [`Db::migrate`] and before the first write. New schedules count from now on. What only other versions of the app have stays.
    ///
    /// From now on, no version takes changes of a table, or new files, if it lacks one of the handlers that any version has for
    /// them. So they may have to wait for [`Worker::settle`].
    pub async fn announce(&self) -> Result<()> {
        self.each_handler("INSERT INTO handlers SELECT * FROM mine ON CONFLICT DO NOTHING").await?;
        self.store_schedules("DO NOTHING").await
    }

    /// Makes this version of the app the only one that counts: what it has no handler for is forgotten, and its schedules get their
    /// new times. It has to be called at the end of every deploy, when no process of another version runs any more; after one
    /// that failed, by the version that stays.
    pub async fn settle(&self) -> Result<()> {
        self.announce().await?;
        self.each_handler("DELETE FROM handlers WHERE (kind, target, name) NOT IN (SELECT * FROM mine)").await?;
        for table in ["changes", "feeds"] {
            self.db.query(&format!("DELETE FROM {table} WHERE tbl <> ALL($1)"), &[(&self.tables, Type::TEXT_ARRAY)]).await?;
        }
        let names: Vec<&str> = self.schedules().map(|s| s.0).collect();
        self.db.query("DELETE FROM schedules WHERE name <> ALL($1)", &[(&names, Type::TEXT_ARRAY)]).await?;
        // nobody looks there any more, so a later handler starts anew
        let buckets: Vec<&str> = self.app.upload_handlers().iter().map(|h| h.bucket).collect();
        for table in ["watched", "files"] {
            self.db.query(&format!("DELETE FROM {table} WHERE bucket <> ALL($1)"), &[(&buckets, Type::TEXT_ARRAY)]).await?;
        }
        // one whose time has changed counts from now on too, unless it is at work
        self.store_schedules(
            "(name) DO UPDATE SET cron = excluded.cron, last_due = excluded.last_due, free_at = excluded.free_at
             WHERE schedules.cron <> excluded.cron AND schedules.due IS NULL",
        )
        .await
    }

    /// Runs `sql`, in which `mine` are the handlers of this version.
    async fn each_handler(&self, sql: &str) -> Result<()> {
        let kinds: Vec<&str> = self.handlers.iter().map(|h| h.0).collect();
        let targets: Vec<&str> = self.handlers.iter().map(|h| h.1.as_str()).collect();
        let names: Vec<&str> = self.handlers.iter().map(|h| h.2.as_str()).collect();
        let sql = format!("WITH mine AS (SELECT * FROM unnest($1::text[], $2::text[], $3::text[])) {sql}");
        self.db.query(&sql, &[(&kinds, Type::TEXT_ARRAY), (&targets, Type::TEXT_ARRAY), (&names, Type::TEXT_ARRAY)]).await?;
        Ok(())
    }

    async fn store_schedules(&self, on_conflict: &str) -> Result<()> {
        let now = self.db_now().await?;
        let mine: Vec<(&str, String, i64)> = self.schedules().map(|(name, cron)| (name, cron.to_string(), next(cron, now))).collect();
        let names: Vec<&str> = mine.iter().map(|m| m.0).collect();
        let crons: Vec<&str> = mine.iter().map(|m| m.1.as_str()).collect();
        let nexts: Vec<i64> = mine.iter().map(|m| m.2).collect();
        let sql = format!(
            "INSERT INTO schedules (name, cron, last_due, free_at) SELECT v.name, v.cron, $4, v.next
             FROM unnest($1::text[], $2::text[], $3::bigint[]) AS v (name, cron, next) ON CONFLICT {on_conflict}"
        );
        // other handlers or times change what is due
        self.db.work().notify_one();
        let now = now.as_millis();
        self.db.query(&sql, &[(&names, Type::TEXT_ARRAY), (&crons, Type::TEXT_ARRAY), (&nexts, Type::INT8_ARRAY), (&now, Type::INT8)]).await?;
        Ok(())
    }

    fn schedules(&self) -> impl Iterator<Item = (&'static str, &rondine::schedule::Cron)> {
        self.app.schedules().iter().filter(|s| self.leader || s.run != RunPolicy::OnceGlobally).filter_map(|s| Some((s.name, s.cron.as_ref().ok()?)))
    }

    async fn db_now(&self) -> Result<Timestamp> {
        let rows = self.db.query(&format!("SELECT {}", self.db.sql_now()), &[]).await?;
        Ok(Timestamp::from_millis(rows.first().map_or(0, |r| r.get(0))))
    }

    /// Takes one piece of work that is due and runs it. `false` if there was none. An error means that the
    /// database didn't answer, not that a handler failed: that is recorded, and tried again later.
    ///
    /// When `stop` says so, a handler goes on until the limit, and is then cut off; that attempt doesn't count.
    pub async fn run_one(&self, kind: Kind, stop: &Stop) -> Result<bool> {
        self.run_one_and(kind, stop, || ()).await
    }

    /// The same. `taken` is called as soon as there is a piece of work that nobody else gets now.
    pub async fn run_one_and(&self, kind: Kind, stop: &Stop, taken: impl FnOnce() + Send) -> Result<bool> {
        match kind {
            Kind::Changes => self.changes(stop, taken).await,
            Kind::Message => self.message(stop, taken).await,
            Kind::Schedule => self.schedule(stop, taken).await,
        }
    }

    /// Runs what is due, one after the other, until nothing is left. Returns how much that was.
    pub async fn drain(&self, stop: &Stop) -> Result<usize> {
        let mut total = 0;
        loop {
            let before = total;
            for kind in Kind::ALL {
                while !stop.is_stopping() && self.run_one(kind, stop).await? {
                    total += 1;
                }
            }
            if total == before {
                return Ok(total);
            }
        }
    }

    /// Takes the first work that is free and that this version has a handler for, and returns the rest of its row, which is `cols`.
    async fn claim(&self, kind: Kind, cols: &str) -> Result<Option<(Claim, tokio_postgres::Row)>> {
        let known: Vec<&str> = match kind {
            Kind::Changes => self.tables.iter().map(String::as_str).collect(),
            Kind::Message => self.queues.iter().map(String::as_str).collect(),
            Kind::Schedule => self.schedules().map(|s| s.0).collect(),
        };
        if known.is_empty() {
            return Ok(None);
        }
        // not what needs a handler that only another version has: it would be gone before that one sees it
        let which = format!(
            "free_at <= {} AND {} = ANY(ARRAY(
               SELECT t FROM unnest($2::text[]) t
               WHERE NOT EXISTS (SELECT 1 FROM handlers h WHERE h.kind = '{}' AND h.target = t AND h.name <> ALL($3))))",
            self.db.sql_now(),
            kind.target(),
            kind.name()
        );
        self.take(kind, cols, &which, &known).await
    }

    /// Takes a message that no version of the app has wanted for a long time.
    async fn claim_abandoned(&self, cols: &str) -> Result<Option<(Claim, tokio_postgres::Row)>> {
        let known: Vec<&str> = self.queues.iter().map(String::as_str).collect();
        // `$3` has to be there
        let which = format!("free_at <= {} - {} AND queue <> ALL($2) AND $3 IS NOT NULL", self.db.sql_now(), millis(ABANDONED));
        self.take(Kind::Message, cols, &which, &known).await
    }

    async fn take(&self, kind: Kind, cols: &str, which: &str, known: &Vec<&str>) -> Result<Option<(Claim, tokio_postgres::Row)>> {
        let (table, key, _) = kind.table();
        let holder = token();
        let handlers: Vec<&str> = self.handlers.iter().filter(|h| h.0 == kind.name()).map(|h| h.2.as_str()).collect();
        let sql = format!(
            "UPDATE {table} SET attempts = attempts + 1, free_at = {} + {}, holder = $1
             WHERE {key} = (SELECT {key} FROM {table} WHERE {which} ORDER BY free_at LIMIT 1 FOR UPDATE SKIP LOCKED)
             RETURNING {key}, attempts, {cols}",
            self.db.sql_now(),
            millis(self.lease)
        );
        let params = [(&holder as _, Type::TEXT), (known as _, Type::TEXT_ARRAY), (&handlers as _, Type::TEXT_ARRAY)];
        let mut tries = self.db.stale() + 1;
        let found = loop {
            match self.db.query_once(&sql, &params).await {
                Ok(rows) => break rows,
                Err(Some(e)) => return Err(e),
                Err(None) => {}
            }
            // the answer was lost: what it took would wait for the end of its lease, with an attempt used up
            let mine = format!("SELECT {key}, attempts, {cols} FROM {table} WHERE holder = $1");
            let mine = self.db.query(&mine, &[(&holder, Type::TEXT)]).await?;
            tries -= 1;
            if !mine.is_empty() {
                break mine;
            } else if tries == 0 {
                return Err(Error::unavailable("PostgreSQL: the connection was lost"));
            }
        };
        let Some(row) = found.into_iter().next() else { return Ok(None) };
        let key = if kind == Kind::Changes { Key::Part(row.get(0)) } else { Key::Name(row.get(0)) };
        Ok(Some((Claim { kind, key, holder, attempt: row.get::<_, i32>(1) as u32 }, row)))
    }

    /// How long one handler may take.
    fn max(&self, kind: Kind) -> Duration {
        self.max.unwrap_or(if kind == Kind::Schedule { MAX_TICK_DURATION } else { MAX_DELIVERY_DURATION })
    }

    /// Ends a handler that takes too long; that is a failed attempt.
    async fn limited(&self, kind: Kind, handler: impl Future<Output = Result<()>>) -> Result<()> {
        let max = self.max(kind);
        tokio::time::timeout(max, handler).await.unwrap_or_else(|_| Err(Error::internal(format!("the handler took longer than {} s", max.as_secs_f32()))))
    }

    /// Runs `work` as long as `claim` is ours.
    async fn hold<T>(&self, claim: &Claim, stop: &Stop, busy: &Busy, work: impl Future<Output = T>) -> std::result::Result<T, Cut> {
        // a task of its own, because a handler that computes keeps this one from running; it ends with `renew`
        let mut renew = JoinSet::new();
        let (db, mine, busy, lease) = (self.db.clone(), claim.clone(), busy.clone(), self.lease);
        // others may have it after the lease, so stop a little before
        let safe = lease - lease / 12;
        let mut ours = tokio::time::Instant::now() + safe;
        renew.spawn(async move {
            let mut pause = lease / 3;
            loop {
                tokio::time::sleep(pause).await;
                let started = tokio::time::Instant::now();
                if started >= ours {
                    return;
                }
                if busy.over() {
                    continue;
                }
                pause = match tokio::time::timeout_at(ours, set(&db, &mine, lease, None)).await {
                    Ok(Ok(true)) => {
                        ours = started + safe;
                        lease / 3
                    }
                    Ok(Ok(false)) | Err(_) => return,
                    // it may come back before the lease ends
                    Ok(Err(e)) => {
                        eprintln!("rondine-postgres: renewing a lease: {e}");
                        lease / 30
                    }
                };
            }
        });
        // other threads can't take over a task that was spawned here and never ran
        tokio::task::yield_now().await;
        tokio::select! {
            biased;
            done = work => Ok(done),
            _ = stop.over() => Err(Cut::Stopped),
            _ = renew.join_next() => Err(Cut::Lost),
        }
    }

    async fn set(&self, claim: &Claim, after: Duration, attempts: Option<&str>) -> Result<bool> {
        set(&self.db, claim, after, attempts).await
    }

    /// The attempt was cut off, which is not the fault of the work.
    async fn cut(&self, claim: &Claim, why: Cut) -> Result<bool> {
        if let Cut::Stopped = why {
            self.set(claim, Duration::ZERO, Some("attempts - 1")).await?;
        }
        Ok(true)
    }

    async fn message(&self, stop: &Stop, taken: impl FnOnce() + Send) -> Result<bool> {
        const COLS: &str = "queue, body";
        let Some((claim, row)) = self.claim(Kind::Message, COLS).await? else {
            let Some((claim, row)) = self.claim_abandoned(COLS).await? else { return Ok(false) };
            taken();
            self.bury(&claim, row.get(2), claim.attempt - 1, "no version of the app has a handler for this queue").await?;
            return Ok(true);
        };
        taken();
        let Key::Name(id) = &claim.key else { return Ok(false) };
        let (queue, body): (String, Vec<u8>) = (row.get(2), row.get(3));
        let max = self.app.max_attempts(&queue);
        if claim.attempt > max {
            self.bury(&claim, &queue, max, CRASHED).await?;
            return Ok(true);
        }
        let message = RawMessage { queue: queue.clone(), id: id.clone(), body: body.into(), attempt: claim.attempt };
        let handler = self.limited(Kind::Message, self.app.handle_message(&self.ctx, message));
        let done = match self.hold(&claim, stop, &Busy::new(self.max(Kind::Message)), handler).await {
            Ok(done) => done,
            Err(why) => return self.cut(&claim, why).await,
        };
        match done {
            Ok(()) => {
                self.db.query("DELETE FROM messages WHERE id = $1 AND holder = $2", &[(id, Type::TEXT), (&claim.holder, Type::TEXT)]).await?;
            }
            Err(e) if claim.attempt >= max => self.bury(&claim, &queue, claim.attempt, &e.to_string()).await?,
            Err(_) => drop(self.set(&claim, backoff(claim.attempt), Some("attempts")).await?),
        }
        Ok(true)
    }

    /// Moves a message to the dead letters.
    async fn bury(&self, claim: &Claim, queue: &str, attempts: u32, error: &str) -> Result<()> {
        let Key::Name(id) = &claim.key else { return Ok(()) };
        eprintln!("rondine-postgres: message {id} on `{queue}` moved to dead letters after {attempts} attempt(s): {error}");
        let sql = format!(
            "WITH gone AS (DELETE FROM messages WHERE id = $1 AND holder = $2 RETURNING id, queue, body)
             INSERT INTO dead_letters SELECT id, queue, body, $3, $4, {} FROM gone ON CONFLICT DO NOTHING",
            self.db.sql_now()
        );
        let (attempts, error) = (attempts as i32, text(error));
        self.db.query(&sql, &[(id, Type::TEXT), (&claim.holder, Type::TEXT), (&attempts, Type::INT4), (&error, Type::TEXT)]).await?;
        Ok(())
    }

    async fn changes(&self, stop: &Stop, taken: impl FnOnce() + Send) -> Result<bool> {
        let Some((claim, _)) = self.claim(Kind::Changes, "0").await? else { return Ok(false) };
        taken();
        let busy = Busy::new(self.max(Kind::Changes));
        match self.hold(&claim, stop, &busy, self.partition(&claim, stop, &busy)).await {
            Ok(done) => done.map(|()| true),
            Err(why) => self.cut(&claim, why).await,
        }
    }

    /// Delivers the changes of a partition until none is left, one fails, or others should get their turn.
    async fn partition(&self, claim: &Claim, stop: &Stop, busy: &Busy) -> Result<()> {
        let Key::Part(part) = &claim.key else { return Ok(()) };
        let started = Instant::now();
        // of the first change; the next ones have none behind them
        let mut attempt = claim.attempt;
        loop {
            let sql = format!("SELECT seq, tbl, pk, sk, body, meta FROM changes WHERE part = $1 ORDER BY seq LIMIT {PAGE}");
            let rows = self.db.query(&sql, &[(part, Type::BYTEA)]).await?;
            if rows.is_empty() {
                if self.finish(claim, part).await? {
                    return Ok(());
                }
                continue;
            }
            for r in rows {
                if stop.is_stopping() || started.elapsed() > BUDGET {
                    // the attempts of a change that wasn't tried now stay
                    self.set(claim, Duration::ZERO, Some("attempts - 1")).await?;
                    return Ok(());
                }
                let seq: i64 = r.get(0);
                busy.again(self.max(Kind::Changes));
                let done = if attempt > CHANGE_ATTEMPTS { Err(Error::internal(CRASHED)) } else { self.limited(Kind::Changes, self.change(&r)).await };
                let ours = match done {
                    Ok(()) => self.delivered(claim, part, seq, None).await?,
                    Err(e) if attempt >= CHANGE_ATTEMPTS => {
                        eprintln!("rondine-postgres: change {seq} of `{}` failed {CHANGE_ATTEMPTS} times, setting it aside: {e}", r.get::<_, &str>(1));
                        self.delivered(claim, part, seq, Some(&e.to_string())).await?
                    }
                    // the later ones have to wait for it
                    Err(_) => {
                        self.set(claim, backoff(attempt), Some("attempts")).await?;
                        return Ok(());
                    }
                };
                if !ours {
                    return Ok(());
                }
                attempt = 1;
            }
        }
    }

    async fn change(&self, r: &tokio_postgres::Row) -> Result<()> {
        let body = r.get::<_, Option<&str>>(4).map(serde_json::from_str).transpose()?;
        let doc = StoredDoc { pk: r.get(2), sk: r.get(3), body, meta: serde_json::from_str(r.get(5))? };
        self.app.handle_change(&self.ctx, RawChange { table: r.get(1), doc }).await
    }

    /// Removes a change, and sets it aside if it has an `error`. `false` if the partition isn't ours.
    async fn delivered(&self, claim: &Claim, part: &Vec<u8>, seq: i64, error: Option<&str>) -> Result<bool> {
        let sql = format!(
            "WITH held AS (UPDATE feeds SET attempts = 1 WHERE part = $1 AND holder = $2 RETURNING 1),
               gone AS (DELETE FROM changes WHERE seq = $3 AND EXISTS (SELECT 1 FROM held) RETURNING seq, tbl, pk, sk, body, meta),
               aside AS (INSERT INTO failed_changes SELECT seq, tbl, pk, sk, body, meta, $4, {} FROM gone WHERE $4 IS NOT NULL)
             SELECT 1 FROM held",
            self.db.sql_now()
        );
        let error = error.map(text);
        let params: [(&(dyn ToSql + Sync), Type); 4] = [(part, Type::BYTEA), (&claim.holder, Type::TEXT), (&seq, Type::INT8), (&error, Type::TEXT)];
        Ok(!self.db.query(&sql, &params).await?.is_empty())
    }

    /// Ends the work on a partition. `false` if it got a new change just now.
    async fn finish(&self, claim: &Claim, part: &Vec<u8>) -> Result<bool> {
        let id = lock_id(part);
        let tx = self.db.begin().await?;
        let done = async {
            // whoever writes a change has seen our row in `feeds`, or will not see it
            tx.query("SELECT pg_advisory_xact_lock($1)", &[(&id, Type::INT8)]).await?;
            let sql = "DELETE FROM feeds WHERE part = $1 AND holder = $2 AND NOT EXISTS (SELECT 1 FROM changes WHERE part = $1)";
            tx.query(sql, &[(part, Type::BYTEA), (&claim.holder, Type::TEXT)]).await?;
            let left = tx.query("SELECT 1 FROM feeds WHERE part = $1 AND holder = $2", &[(part, Type::BYTEA), (&claim.holder, Type::TEXT)]).await?;
            Ok(left.is_empty())
        };
        let done = done.await;
        tx.end(done).await
    }

    async fn schedule(&self, stop: &Stop, taken: impl FnOnce() + Send) -> Result<bool> {
        let Some((claim, row)) = self.claim(Kind::Schedule, "last_due, due").await? else { return Ok(false) };
        taken();
        let Key::Name(name) = &claim.key else { return Ok(false) };
        let (last, pending): (i64, Option<i64>) = (row.get(2), row.get(3));
        let crons: HashMap<_, _> = self.schedules().collect();
        let Some(cron) = crons.get(name.as_str()) else { return Ok(false) };
        let now = self.db_now().await?;
        let (due, attempt) = match pending {
            Some(due) if claim.attempt > TICK_ATTEMPTS => {
                eprintln!("rondine-postgres: schedule `{name}`: {CRASHED}; waiting for its next time");
                self.ran(&claim, due, next(cron, now)).await?;
                return Ok(true);
            }
            Some(due) => (due, claim.attempt),
            None => {
                // the latest time at or before now: missed ones become one run
                let (mut due, mut t) = (None, Timestamp::from_millis(last));
                while let Some(at) = cron.next_after(t).filter(|at| *at <= now) {
                    (due, t) = (Some(at), at);
                }
                let Some(due) = due else {
                    self.ran(&claim, last, next(cron, now)).await?;
                    return Ok(true);
                };
                let due = due.as_millis();
                let sql = "UPDATE schedules SET due = $3, attempts = 1 WHERE name = $1 AND holder = $2 RETURNING 1";
                let ours = self.db.query(sql, &[(name, Type::TEXT), (&claim.holder, Type::TEXT), (&due, Type::INT8)]).await?;
                if ours.is_empty() {
                    return Ok(true);
                }
                (due, 1)
            }
        };
        let claim = Claim { attempt, kind: claim.kind, key: Key::Name(name.clone()), holder: claim.holder.clone() };
        let tick = Tick::new(name.clone(), Timestamp::from_millis(due));
        let handler = self.limited(Kind::Schedule, self.app.handle_tick(&self.ctx, tick));
        match self.hold(&claim, stop, &Busy::new(self.max(Kind::Schedule)), handler).await {
            Err(why) => return self.cut(&claim, why).await,
            Ok(Err(e)) if attempt < TICK_ATTEMPTS => {
                let pause = Duration::from_secs(10 << (attempt - 1));
                eprintln!("rondine-postgres: schedule `{name}` failed, trying again in {} s: {e}", pause.as_secs());
                self.set(&claim, pause, Some("attempts")).await?;
                return Ok(true);
            }
            Ok(Err(e)) => eprintln!("rondine-postgres: schedule `{name}` failed {attempt} times; waiting for its next time: {e}"),
            Ok(Ok(())) => {}
        }
        // a time that came while this one ran is due at once
        self.ran(&claim, due, next(cron, Timestamp::from_millis(due))).await?;
        Ok(true)
    }

    /// The run of `due` is over. The schedule is free for the next one from `next` on.
    async fn ran(&self, claim: &Claim, due: i64, next: i64) -> Result<()> {
        let sql = "UPDATE schedules SET last_due = $3, due = NULL, attempts = 0, free_at = $4, holder = NULL WHERE name = $1 AND holder = $2";
        self.db.query(sql, &[(claim.key.sql(), Type::TEXT), (&claim.holder, Type::TEXT), (&due, Type::INT8), (&next, Type::INT8)]).await?;
        Ok(())
    }
}

/// Nobody else may take the work before `after` has passed. With `attempts`, we give it back; that is SQL. `false` if it isn't ours.
async fn set(db: &Db, claim: &Claim, after: Duration, attempts: Option<&str>) -> Result<bool> {
    let (table, key, ty) = claim.kind.table();
    let back = attempts.map_or(String::new(), |n| format!(", attempts = {n}, holder = NULL"));
    let sql = format!("UPDATE {table} SET free_at = {} + {}{back} WHERE {key} = $1 AND holder = $2 RETURNING 1", db.sql_now(), millis(after));
    Ok(!db.query(&sql, &[(claim.key.sql(), ty), (&claim.holder, Type::TEXT)]).await?.is_empty())
}

/// The next time of `cron`, or never.
fn next(cron: &rondine::schedule::Cron, after: Timestamp) -> i64 {
    cron.next_after(after).map_or(i64::MAX, Timestamp::as_millis)
}

/// What a column can hold.
fn text(s: &str) -> String {
    s.replace('\0', "")
}
