//! The partition Durable Object: one object per (namespace, table, partition key), with
//! SQLite storage.
//!
//! ## Layout (per object)
//!
//! - `docs`: one row per document (sort key), the current version only: JSON body (`NULL`
//!   for a tombstone), etag, HLC, origin, update time, deleted flag, expiry (`exp`, ms) and
//!   the index entries of the live version (`idx`, JSON). `ix` remembers whether the
//!   document ever had index entries, so its D1 rows are cleaned up when it goes away.
//! - `outbox`: the change feed. Every write appends the new image in the same SQLite
//!   transaction as the document (only for tables that feed changes).
//! - `index_sync`: pending D1 index updates, also written in the same transaction, then
//!   applied to D1 right after the commit (before the write returns) and retried by the
//!   alarm until D1 accepts them. D1 rows carry the document version and only newer versions
//!   replace them, so retries and races converge.
//! - `marks`: for rollbacks, the bookmark from just before the first write of a minute, for every
//!   minute with writes. Cloudflare's own search by time is approximate, and wrong for young objects.
//! - `kv`: the object's identity (for the alarm), when it was made, its HLC, the change-feed lease and the
//!   wake-up backoff.
//!
//! ## Guarantees
//!
//! A Durable Object is single-threaded and its SQLite transactions are synchronous, so each
//! write or batch reads the current rows, checks every condition and commits atomically
//! (`transactionSync`); a failed condition rolls the whole batch back. Reads filter
//! tombstones and expired documents (`exp <= now`), so TTL is exact at read time; the alarm
//! purges expired rows and tombstones (kept [`TOMBSTONE_TTL`]) later.
//!
//! ## Change feed delivery
//!
//! After a write appends to the outbox, the object sends a wake-up `{ns, t, pk}` to the
//! internal changes queue, and keeps an alarm that re-sends it with backoff while the outbox
//! is not empty (so a lost wake-up or a dropped queue message only delays delivery). The
//! queue consumer (in the Worker, see [`super::changes`]) takes the object's lease, reads the
//! oldest entries in commit order, runs the change handlers and acknowledges each entry after
//! its handlers succeeded. The lease keeps one deliverer per partition, which gives ordered,
//! at-least-once delivery per partition.

use super::d1;
use super::platform::now;
use super::worker_err;
use crate::bindings::{Bindings, BINDINGS_VAR};
use crate::wire::{
    index_statements, sort_sql, version_key, IndexUpdate, OutboxEntry, Param, PartitionId, PartitionRequest, PartitionResponse,
    ScanAnswer, ScanStep, WireChange, WireCondition, WireDoc, WireOp, WirePatch, Stmt,
};
use crate::rollback::{Job, ObjectAnswer, ObjectStep, Plan, HISTORY_DAYS, PAUSED};
use rondine::entity::{Hlc, IndexKey, Meta};
use rondine::limits::{MAX_BATCH_OPS, MAX_DOC_BYTES, TOMBSTONE_TTL};
use rondine::store::{BatchSize, ReplicatedWrite};
use rondine::{Error, Result, Timestamp};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::cell::RefCell;
use wasm_bindgen::{JsCast, JsValue};
use worker::{Env, Request, Response, SqlStorage, SqlStorageValue, State};

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS docs (sk TEXT PRIMARY KEY, body TEXT, etag TEXT NOT NULL, hlc_ms INTEGER NOT NULL, \
     hlc_c INTEGER NOT NULL, origin TEXT NOT NULL, updated INTEGER NOT NULL, deleted INTEGER NOT NULL, exp INTEGER, \
     idx TEXT NOT NULL, ix INTEGER NOT NULL)",
    "CREATE INDEX IF NOT EXISTS docs_exp ON docs (exp) WHERE exp IS NOT NULL",
    "CREATE TABLE IF NOT EXISTS outbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, doc TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS index_sync (sk TEXT PRIMARY KEY, ver TEXT NOT NULL, upd TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS marks (minute INTEGER PRIMARY KEY, bookmark TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)",
];

/// How long a change-feed lease lasts without an acknowledgement.
const LEASE_MS: i64 = 5 * 60 * 1000;
/// First and longest wait before the alarm re-sends a change-feed wake-up.
const WAKE_RETRY_MS: i64 = 30_000;
const WAKE_RETRY_MAX_MS: i64 = 10 * 60 * 1000;
/// Wait before retrying index updates D1 refused.
const INDEX_RETRY_MS: i64 = 10_000;

/// In Cloudflare's error for a moment before the object was made.
const NOT_YET_THERE: &str = "before this database existed";

const DOC_COLUMNS: &str = "sk, body, etag, hlc_ms, hlc_c, origin, updated, deleted, exp, idx, ix";

#[derive(Debug, Deserialize)]
struct DocRow {
    sk: String,
    body: Option<String>,
    etag: String,
    hlc_ms: i64,
    hlc_c: i64,
    origin: String,
    updated: i64,
    deleted: i64,
    exp: Option<i64>,
    /// Index entries of the live version (JSON).
    idx: String,
    ix: i64,
}

impl DocRow {
    fn meta(&self) -> Meta {
        Meta {
            etag: self.etag.clone(),
            version: Hlc { millis: self.hlc_ms, counter: self.hlc_c as u32 },
            origin: self.origin.clone(),
            updated_at: Timestamp::from_millis(self.updated),
            deleted: self.deleted != 0,
            trace: None,
        }
    }
    fn live(&self, now: i64) -> bool {
        self.deleted == 0 && self.exp.is_none_or(|e| e > now)
    }
    fn to_wire(&self, pk: &str) -> Result<WireDoc> {
        let body = match (&self.body, self.deleted != 0) {
            (Some(b), false) => Some(serde_json::from_str(b).map_err(|e| Error::internal(format!("stored body is not JSON: {e}")))?),
            _ => None,
        };
        Ok(WireDoc { pk: pk.to_owned(), sk: self.sk.clone(), body, meta: self.meta() })
    }
}

fn sql_value(p: Param) -> SqlStorageValue {
    match p {
        Param::Text(s) => SqlStorageValue::String(s),
        Param::Int(i) => SqlStorageValue::Integer(i),
        Param::Null => SqlStorageValue::Null,
    }
}

fn condition_error(c: &WireCondition, id: &PartitionId, sk: &str) -> Error {
    let what = format!("{} {}/{sk}", id.table, id.pk);
    match c {
        WireCondition::NotExists => Error::conflict(format!("{what} already exists")),
        WireCondition::Exists => Error::not_found(format!("{what} not found")),
        _ => Error::precondition_failed(format!("{what} changed since it was read")),
    }
}

fn holds(c: &WireCondition, current: Option<&DocRow>, now: i64) -> bool {
    let live = current.filter(|r| r.live(now));
    match c {
        WireCondition::None => true,
        WireCondition::NotExists => live.is_none(),
        WireCondition::Exists => live.is_some(),
        WireCondition::Etag(e) => live.is_some_and(|r| &r.etag == e),
    }
}

/// Index updates in one round.
const FLUSH: usize = 50;

/// What a committed write still has to do outside the transaction.
#[derive(Default)]
struct Effects {
    outbox: bool,
    index: bool,
    size: BatchSize,
}

/// A document version to store.
struct Version<'a> {
    sk: &'a str,
    body: Option<&'a serde_json::Value>,
    meta: &'a Meta,
    exp: Option<i64>,
    indexes: &'a [IndexKey],
}

/// The partition object. The generated `RondinePartition` class (see [`crate::entry`])
/// delegates to it.
pub struct Partition {
    state: State,
    env: Env,
}

impl Partition {
    pub fn new(state: State, env: Env) -> Self {
        let p = Partition { state, env };
        for s in SCHEMA {
            if let Err(e) = p.sql().exec(s, None) {
                worker::console_error!("rondine: partition schema: {e}");
            }
        }
        p
    }

    fn sql(&self) -> SqlStorage {
        self.state.storage().sql()
    }

    fn exec(&self, sql: &str, params: Vec<Param>) -> Result<worker::SqlCursor> {
        self.sql().exec(sql, params.into_iter().map(sql_value).collect::<Vec<_>>()).map_err(worker_err("SQLite"))
    }

    fn rows<T: DeserializeOwned>(&self, sql: &str, params: Vec<Param>) -> Result<Vec<T>> {
        self.exec(sql, params)?.to_array().map_err(worker_err("SQLite rows"))
    }

    fn kv(&self, k: &str) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct V {
            v: String,
        }
        Ok(self.rows::<V>("SELECT v FROM kv WHERE k = ?", vec![k.into()])?.pop().map(|r| r.v))
    }

    fn set_kv(&self, k: &str, v: &str) -> Result<()> {
        self.exec("INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)", vec![k.into(), v.into()]).map(|_| ())
    }

    fn count(&self, table: &str) -> Result<u64> {
        #[derive(Deserialize)]
        struct N {
            n: i64,
        }
        Ok(self.rows::<N>(&format!("SELECT count(*) AS n FROM {table}"), vec![])?.pop().map_or(0, |r| r.n as u64))
    }

    fn bindings(&self) -> Result<Bindings> {
        let json = self.env.var(BINDINGS_VAR).map_err(|_| Error::internal(format!("no `{BINDINGS_VAR}` binding")))?.to_string();
        Bindings::from_json(&json)
    }

    fn current(&self, sk: &str) -> Result<Option<DocRow>> {
        Ok(self.rows::<DocRow>(&format!("SELECT {DOC_COLUMNS} FROM docs WHERE sk = ?"), vec![sk.into()])?.pop())
    }

    // ------------------------------------------------------------------ clock

    fn clock(&self) -> Result<Hlc> {
        Ok(self
            .kv("hlc")?
            .and_then(|v| {
                let (ms, c) = v.split_once(',')?;
                Some(Hlc { millis: ms.parse().ok()?, counter: c.parse().ok()? })
            })
            .unwrap_or_default())
    }

    fn set_clock(&self, h: Hlc) -> Result<()> {
        self.set_kv("hlc", &format!("{},{}", h.millis, h.counter))
    }

    fn observe(&self, v: Hlc) -> Result<()> {
        let c = self.clock()?;
        if v > c {
            self.set_clock(v)?;
        }
        Ok(())
    }

    fn next_meta(&self, now: i64, origin: &str, deleted: bool, trace: &Option<String>) -> Result<Meta> {
        let hlc = self.clock()?.tick(Timestamp::from_millis(now));
        self.set_clock(hlc)?;
        let mut r = [0u8; 4];
        getrandom::getrandom(&mut r).expect("crypto.getRandomValues");
        Ok(Meta {
            etag: format!("{}-{}-{:08x}", hlc.millis, hlc.counter, u32::from_le_bytes(r)),
            version: hlc,
            origin: origin.to_owned(),
            updated_at: Timestamp::from_millis(now),
            deleted,
            trace: trace.clone(),
        })
    }

    // ----------------------------------------------------------------- writes

    /// Stores one version, with its outbox entry and index update. Inside a transaction.
    fn store(&self, id: &PartitionId, feeds: bool, old: Option<&DocRow>, v: Version<'_>, fx: &mut Effects) -> Result<()> {
        fx.size.add_doc(&id.table, &id.pk, v.sk, v.body, v.indexes)?;
        let had_index = old.is_some_and(|o| o.ix != 0);
        let ix = had_index || !v.indexes.is_empty();
        let body = v.body.map(serde_json::to_string).transpose()?;
        self.exec(
            &format!("INSERT OR REPLACE INTO docs ({DOC_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"),
            vec![
                v.sk.into(),
                body.map_or(Param::Null, Param::Text),
                v.meta.etag.as_str().into(),
                v.meta.version.millis.into(),
                i64::from(v.meta.version.counter).into(),
                v.meta.origin.as_str().into(),
                v.meta.updated_at.as_millis().into(),
                i64::from(v.meta.deleted).into(),
                v.exp.into(),
                serde_json::to_string(v.indexes)?.into(),
                i64::from(ix).into(),
            ],
        )?;
        let doc = WireDoc { pk: id.pk.clone(), sk: v.sk.to_owned(), body: v.body.cloned(), meta: v.meta.clone() };
        if feeds {
            self.exec("INSERT INTO outbox (doc) VALUES (?)", vec![serde_json::to_string(&doc)?.into()])?;
            fx.outbox = true;
        }
        if ix {
            let upd = IndexUpdate {
                tbl: id.physical_table(),
                pk: id.pk.clone(),
                sk: v.sk.to_owned(),
                ver: version_key(v.meta),
                entries: v.indexes.to_vec(),
                exp: v.exp,
                doc: (!v.indexes.is_empty()).then_some(doc),
                purge: false,
            };
            self.queue_index(&upd)?;
            fx.index = true;
        }
        Ok(())
    }

    fn queue_index(&self, upd: &IndexUpdate) -> Result<()> {
        self.exec(
            "INSERT OR REPLACE INTO index_sync (sk, ver, upd) VALUES (?, ?, ?)",
            vec![upd.sk.as_str().into(), upd.ver.as_str().into(), serde_json::to_string(upd)?.into()],
        )
        .map(|_| ())
    }

    /// Runs `f` in a SQLite transaction; any error rolls everything back.
    fn transaction<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let failure: RefCell<Option<Error>> = RefCell::new(None);
        let r = self.state.storage().transaction_sync(|| {
            f().map_err(|e| {
                *failure.borrow_mut() = Some(e);
                worker::Error::RustError("rolled back".into())
            })
        });
        match (r, failure.into_inner()) {
            (Ok(v), _) => Ok(v),
            (Err(_), Some(e)) => Err(e),
            (Err(e), None) => Err(worker_err("SQLite transaction")(e)),
        }
    }

    fn write_ops(&self, id: &PartitionId, feeds: bool, ops: &[WireOp], origin: &str, fx: &mut Effects) -> Result<Vec<Meta>> {
        let now = now().as_millis();
        let mut metas = Vec::with_capacity(ops.len());
        for op in ops {
            let current = self.current(&op.sk)?;
            if let Some(c) = &current {
                self.observe(c.meta().version)?; // versions of a document only grow
            }
            let deleting = op.put.is_none();
            // a delete only writes a tombstone over a live document
            let condition = if deleting && op.condition == WireCondition::None { WireCondition::Exists } else { op.condition.clone() };
            if !holds(&condition, current.as_ref(), now) {
                if deleting && op.condition == WireCondition::None {
                    metas.push(self.next_meta(now, origin, true, &op.trace)?); // nothing to delete
                    continue;
                }
                return Err(condition_error(&condition, id, &op.sk));
            }
            let meta = self.next_meta(now, origin, deleting, &op.trace)?;
            let version = match &op.put {
                Some(body) => {
                    if !body.is_object() {
                        return Err(Error::internal("document body is not an object"));
                    }
                    Version { sk: &op.sk, body: Some(body), meta: &meta, exp: op.expires_at, indexes: &op.indexes }
                }
                None => Version { sk: &op.sk, body: None, meta: &meta, exp: Some(now + TOMBSTONE_TTL.as_millis() as i64), indexes: &[] },
            };
            self.store(id, feeds, current.as_ref(), version, fx)?;
            metas.push(meta);
        }
        Ok(metas)
    }

    /// A server-side update of one live document. Inside a transaction: a failed condition
    /// rolls everything back. Patched fields never feed indexes or the expiry, so the stored
    /// index entries and expiry carry over (the D1 rows get the new image and version).
    /// Without a live document, the patch applies to `or_insert`.
    fn patch(&self, id: &PartitionId, feeds: bool, p: &WirePatch, or_insert: Option<&WireOp>, origin: &str, fx: &mut Effects) -> Result<WireDoc> {
        let now = now().as_millis();
        let current = self.current(&p.sk)?;
        if let Some(c) = &current {
            self.observe(c.meta().version)?;
        }
        let (body, indexes, exp): (_, Vec<IndexKey>, _) = match (current.as_ref().filter(|r| r.live(now)), or_insert) {
            (Some(row), _) => {
                let body = row.to_wire(&id.pk)?.body.ok_or_else(|| Error::internal("live document without a body"))?;
                (body, serde_json::from_str(&row.idx)?, row.exp)
            }
            (None, Some(WireOp { put: Some(body), indexes, expires_at, .. })) => (body.clone(), indexes.clone(), *expires_at),
            (None, _) => return Err(Error::not_found(format!("{} {}/{} not found", id.table, id.pk, p.sk))),
        };
        let patched = p.to_op(id).apply(&body)?;
        let size = serde_json::to_vec(&patched)?.len() + id.pk.len() + p.sk.len();
        if size > MAX_DOC_BYTES {
            return Err(Error::limit_exceeded(format!(
                "{}: patched document is {size} bytes, the portable limit is {MAX_DOC_BYTES}",
                id.table
            )));
        }
        let meta = self.next_meta(now, origin, false, &p.trace)?;
        let version = Version { sk: &p.sk, body: Some(&patched), meta: &meta, exp, indexes: &indexes };
        self.store(id, feeds, current.as_ref(), version, fx)?;
        Ok(WireDoc { pk: id.pk.clone(), sk: p.sk.clone(), body: Some(patched), meta })
    }

    fn replicate(&self, id: &PartitionId, feeds: bool, w: &ReplicatedWrite, fx: &mut Effects) -> Result<bool> {
        let current = self.current(&w.sk)?;
        if current.as_ref().is_some_and(|c| !w.meta.wins_over(&c.meta())) {
            self.observe(w.meta.version)?;
            return Ok(false);
        }
        self.observe(w.meta.version)?;
        let deleting = w.body.is_none() || w.meta.deleted;
        let mut meta = w.meta.clone();
        meta.deleted = deleting;
        let version = if deleting {
            let exp = (w.meta.updated_at + TOMBSTONE_TTL).as_millis();
            Version { sk: &w.sk, body: None, meta: &meta, exp: Some(exp), indexes: &[] }
        } else {
            Version { sk: &w.sk, body: w.body.as_ref(), meta: &meta, exp: w.expires_at.map(|t| t.as_millis()), indexes: &w.indexes }
        };
        self.store(id, feeds, current.as_ref(), version, fx)?;
        Ok(true)
    }

    // ------------------------------------------------------------ side effects

    /// Applies up to [`FLUSH`] pending index updates to D1 in one batch; failures stay for the alarm. Returns
    /// whether there may be more.
    async fn flush_index(&self) -> Result<bool> {
        #[derive(Deserialize)]
        struct Pending {
            sk: String,
            ver: String,
            upd: String,
        }
        let pending: Vec<Pending> = self.rows(&format!("SELECT sk, ver, upd FROM index_sync LIMIT {FLUSH}"), vec![])?;
        if pending.is_empty() {
            return Ok(false);
        }
        let binding = self.bindings()?.index.ok_or_else(|| Error::internal("documents have index entries but the script has no D1 binding"))?;
        let mut stmts: Vec<Stmt> = Vec::new();
        for p in &pending {
            let upd: IndexUpdate = serde_json::from_str(&p.upd)?;
            stmts.extend(index_statements(&upd));
        }
        let db = self.env.d1(&binding).map_err(worker_err("D1 binding"))?;
        d1::batch(&db, &stmts).await?;
        for p in &pending {
            // a newer version queued meanwhile stays
            self.exec("DELETE FROM index_sync WHERE sk = ? AND ver = ?", vec![p.sk.as_str().into(), p.ver.as_str().into()])?;
        }
        Ok(pending.len() == FLUSH)
    }

    /// Sends a change-feed wake-up for this partition.
    async fn wake(&self) -> Result<()> {
        let Some(id) = self.kv("id")? else { return Ok(()) };
        let id: PartitionId = serde_json::from_str(&id)?;
        let Some(q) = self.bindings()?.changes else { return Ok(()) };
        let queue = self.env.queue(&q.binding).map_err(worker_err("changes queue binding"))?;
        let msg = worker::MessageBuilder::new(serde_json::to_string(&id)?).content_type(worker::QueueContentType::Text).build();
        queue.send(msg).await.map_err(worker_err("changes queue"))
    }

    /// Sets the alarm to the earliest thing that needs it: an expiry, a wake-up retry while
    /// the outbox is not empty, or a retry of index updates.
    async fn reschedule(&self) -> Result<()> {
        #[derive(Deserialize)]
        struct Min {
            m: Option<i64>,
        }
        let now = now().as_millis();
        let mut next = self.rows::<Min>("SELECT min(exp) AS m FROM docs WHERE exp IS NOT NULL", vec![])?.pop().and_then(|r| r.m);
        let mut want = |t: i64| next = Some(next.map_or(t, |n| n.min(t)));
        if self.count("outbox")? > 0 {
            let backoff = self.kv("wake_backoff")?.and_then(|v| v.parse().ok()).unwrap_or(WAKE_RETRY_MS);
            want(now + backoff);
        }
        if self.count("index_sync")? > 0 {
            want(now + INDEX_RETRY_MS);
        }
        let storage = self.state.storage();
        let current = storage.get_alarm().await.map_err(worker_err("get alarm"))?;
        match next {
            None if current.is_some() => storage.delete_alarm().await.map_err(worker_err("delete alarm")),
            Some(t) if current != Some(t) => storage.set_alarm(t).await.map_err(worker_err("set alarm")),
            _ => Ok(()),
        }
    }

    async fn after_write(&self, fx: Effects) {
        if fx.outbox {
            if let Err(e) = self.wake().await {
                worker::console_warn!("rondine: change-feed wake-up failed, the alarm retries: {e}");
            }
        }
        if fx.index {
            // a batch can change more documents than one round takes; other writes may add some meanwhile
            for _ in 0..=MAX_BATCH_OPS / FLUSH {
                match self.flush_index().await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(e) => {
                        worker::console_warn!("rondine: index update failed, the alarm retries: {e}");
                        break;
                    }
                }
            }
        }
        if let Err(e) = self.reschedule().await {
            worker::console_error!("rondine: cannot set the partition alarm: {e}");
        }
    }

    // ---------------------------------------------------------------- requests

    async fn handle(&self, req: PartitionRequest) -> Result<PartitionResponse> {
        let id = req.id().clone();
        let now = now().as_millis();
        if self.kv("id")?.is_none() {
            self.set_kv("born", &now.to_string())?;
            self.set_kv("marks_since", &now.to_string())?;
            self.set_kv("id", &serde_json::to_string(&id)?)?;
        }
        let writes = matches!(req, PartitionRequest::Write { .. } | PartitionRequest::Change { .. } | PartitionRequest::Patch { .. } | PartitionRequest::Replicate { .. });
        if writes && self.kv("registered")?.is_none() {
            // before the first write, so a rollback can't miss this partition
            super::rollback::register(&self.env, &self.state.id().to_string()).await?;
            self.set_kv("registered", "1")?;
        }
        if writes {
            self.mark(now).await?;
        }
        match req {
            PartitionRequest::Get { sk, .. } => {
                let doc = self.current(&sk)?.filter(|r| r.live(now)).map(|r| r.to_wire(&id.pk)).transpose()?;
                Ok(PartitionResponse::Doc(doc))
            }
            PartitionRequest::GetMany { sks, .. } => {
                let docs = sks
                    .iter()
                    .map(|sk| self.current(sk)?.filter(|r| r.live(now)).map(|r| r.to_wire(&id.pk)).transpose())
                    .collect::<Result<Vec<_>>>()?;
                Ok(PartitionResponse::Docs(docs))
            }
            PartitionRequest::Patch { feeds, patch, .. } => {
                let origin = self.bindings()?.region;
                let mut fx = Effects::default();
                let doc = self.transaction(|| self.patch(&id, feeds, &patch, None, &origin, &mut fx))?;
                self.after_write(fx).await;
                Ok(PartitionResponse::Doc(Some(doc)))
            }
            PartitionRequest::Write { feeds, ops, .. } => {
                let origin = self.bindings()?.region;
                let mut fx = Effects::default();
                let metas = self.transaction(|| self.write_ops(&id, feeds, &ops, &origin, &mut fx))?;
                self.after_write(fx).await;
                Ok(PartitionResponse::Metas(metas))
            }
            PartitionRequest::Change { feeds, ops, .. } => {
                let origin = self.bindings()?.region;
                let mut fx = Effects::default();
                let metas = self.transaction(|| {
                    let mut metas = Vec::with_capacity(ops.len());
                    for op in &ops {
                        match op {
                            WireChange::Write(op) => metas.extend(self.write_ops(&id, feeds, std::slice::from_ref(op), &origin, &mut fx)?),
                            WireChange::Patch { patch, or_insert } => metas.push(self.patch(&id, feeds, patch, or_insert.as_ref(), &origin, &mut fx)?.meta),
                        }
                    }
                    Ok(metas)
                })?;
                self.after_write(fx).await;
                Ok(PartitionResponse::Metas(metas))
            }
            PartitionRequest::Replicate { feeds, write, .. } => {
                let mut fx = Effects::default();
                let applied = self.transaction(|| self.replicate(&id, feeds, &write, &mut fx))?;
                self.after_write(fx).await;
                Ok(PartitionResponse::Applied(applied))
            }
            PartitionRequest::Query { sort, desc, limit, cursor, .. } => {
                let mut params: Vec<Param> = vec![now.into()];
                let mut sql = format!("SELECT {DOC_COLUMNS} FROM docs WHERE deleted = 0 AND (exp IS NULL OR exp > ?)");
                if let Some(s) = &sort {
                    sql.push_str(" AND ");
                    sql.push_str(&sort_sql("sk", s, &mut params));
                }
                if let Some(c) = &cursor {
                    let after = crate::wire::decode_cursor(c, 1)?.remove(0);
                    sql.push_str(if desc { " AND sk < ?" } else { " AND sk > ?" });
                    params.push(after.into());
                }
                sql.push_str(if desc { " ORDER BY sk DESC LIMIT ?" } else { " ORDER BY sk ASC LIMIT ?" });
                params.push((limit as i64 + 1).into());
                let rows: Vec<DocRow> = self.rows(&sql, params)?;
                let more = rows.len() > limit;
                let rows = &rows[..rows.len().min(limit)];
                let cursor = if more { rows.last().map(|r| crate::wire::encode_cursor(&[&r.sk])) } else { None };
                let items = rows.iter().map(|r| r.to_wire(&id.pk)).collect::<Result<Vec<_>>>()?;
                Ok(PartitionResponse::Page { items, cursor })
            }
            PartitionRequest::Lease { holder, max, .. } => {
                let held = self.kv("lease")?.and_then(|v| {
                    let (h, until) = v.split_once(',')?;
                    Some((h.to_owned(), until.parse::<i64>().ok()?))
                });
                if let Some((h, until)) = held {
                    if h != holder && until > now {
                        return Ok(PartitionResponse::Leased { entries: vec![], busy: true });
                    }
                }
                self.set_kv("lease", &format!("{holder},{}", now + LEASE_MS))?;
                #[derive(Deserialize)]
                struct Row {
                    seq: i64,
                    doc: String,
                }
                let rows: Vec<Row> = self.rows("SELECT seq, doc FROM outbox ORDER BY seq LIMIT ?", vec![(max as i64).into()])?;
                let entries = rows
                    .into_iter()
                    .map(|r| Ok(OutboxEntry { seq: r.seq, doc: serde_json::from_str(&r.doc)? }))
                    .collect::<Result<Vec<_>>>()?;
                Ok(PartitionResponse::Leased { entries, busy: false })
            }
            PartitionRequest::Ack { holder, upto, .. } => {
                // delivered entries go even if the lease was lost meanwhile
                self.exec("DELETE FROM outbox WHERE seq <= ?", vec![upto.into()])?;
                if self.kv("lease")?.is_some_and(|v| v.starts_with(&format!("{holder},"))) {
                    self.set_kv("lease", &format!("{holder},{}", now + LEASE_MS))?;
                }
                if self.count("outbox")? == 0 {
                    self.exec("DELETE FROM kv WHERE k = 'wake_backoff'", vec![])?;
                }
                Ok(PartitionResponse::Done)
            }
            PartitionRequest::Release { holder, .. } => {
                if self.kv("lease")?.is_some_and(|v| v.starts_with(&format!("{holder},"))) {
                    self.exec("DELETE FROM kv WHERE k = 'lease'", vec![])?;
                }
                if let Err(e) = self.reschedule().await {
                    worker::console_error!("rondine: cannot set the partition alarm: {e}");
                }
                Ok(PartitionResponse::Done)
            }
            PartitionRequest::Pending { .. } => Ok(PartitionResponse::Count(self.count("outbox")?)),
        }
    }

    // ---------------------------------------------------------------- rollback

    /// Before a write: keeps the bookmark of the state so far, once per minute. The insert and the
    /// write that follows are in one go, so a write that came in meanwhile can't get in between.
    async fn mark(&self, now: i64) -> Result<()> {
        let minute = now.div_euclid(60_000);
        if self.marked(minute)? {
            return Ok(());
        }
        let storage = self.state.storage();
        // the local runtime has no bookmarks
        let Ok(bookmark) = Self::js(storage.as_raw().as_ref(), "getCurrentBookmark", &[]).await else { return Ok(()) };
        if self.kv("marks_since")?.is_none() {
            self.set_kv("marks_since", &now.to_string())?;
        }
        self.exec("INSERT OR IGNORE INTO marks (minute, bookmark) VALUES (?, ?)", vec![minute.into(), bookmark.into()])?;
        self.exec("DELETE FROM marks WHERE minute < ?", vec![(minute - (HISTORY_DAYS + 1) * 1440).into()]).map(|_| ())
    }

    fn marked(&self, minute: i64) -> Result<bool> {
        #[derive(Deserialize)]
        struct N {
            n: i64,
        }
        Ok(self.rows::<N>("SELECT count(*) AS n FROM marks WHERE minute = ?", vec![minute.into()])?.pop().is_some_and(|r| r.n > 0))
    }

    /// The bookmark from before the first write at or after `to`; `None` if there was none.
    fn mark_before(&self, to: i64) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct B {
            bookmark: String,
        }
        let sql = "SELECT bookmark FROM marks WHERE minute >= ? ORDER BY minute LIMIT 1";
        Ok(self.rows::<B>(sql, vec![to.div_euclid(60_000).into()])?.pop().map(|b| b.bookmark))
    }

    /// Calls a method of the object's state or storage that the `worker` crate doesn't have.
    async fn js(target: &JsValue, method: &str, args: &[JsValue]) -> Result<String> {
        let failed = |e: JsValue| Error::unavailable(format!("{method}: {e:?}"));
        let f: js_sys::Function = js_sys::Reflect::get(target, &method.into()).map_err(failed)?.dyn_into().map_err(|_| Error::unavailable(format!("no `{method}` here")))?;
        let out = f.apply(target, &args.iter().collect()).map_err(failed)?;
        let out = wasm_bindgen_futures::JsFuture::from(js_sys::Promise::resolve(&out)).await.map_err(failed)?;
        Ok(out.as_string().unwrap_or_default())
    }

    /// Restarts the object after the current answer. A timer calls `abort` straight from JavaScript:
    /// called from here it would stop Rust halfway, and every other object in this isolate, which
    /// shares the WASM instance, would hang.
    fn restart_soon(&self) -> Result<()> {
        let failed = |e: JsValue| Error::unavailable(format!("restart: {e:?}"));
        let state: &JsValue = self.state.as_raw().as_ref();
        let abort: js_sys::Function = js_sys::Reflect::get(state, &"abort".into()).map_err(failed)?.dyn_into().map_err(failed)?;
        let global = js_sys::global();
        let timer: js_sys::Function = js_sys::Reflect::get(&global, &"setTimeout".into()).map_err(failed)?.dyn_into().map_err(failed)?;
        let call = abort.bind1(state, &"rondine: going back in time".into());
        timer.call2(&JsValue::UNDEFINED, &call, &JsValue::from_f64(50.0)).map(|_| ()).map_err(failed)
    }

    /// What a scan of a whole table wants from this object; it only reads.
    fn scan(&self, step: ScanStep) -> Result<ScanAnswer> {
        match step {
            ScanStep::Known { after } => {
                #[derive(Deserialize)]
                struct K {
                    k: String,
                }
                let sql = "SELECT k FROM kv WHERE k > ? AND k < 'partition;' ORDER BY k LIMIT 100";
                let rows: Vec<K> = self.rows(sql, vec![format!("partition:{after}").into()])?;
                Ok(ScanAnswer::Known(rows.into_iter().filter_map(|r| r.k.strip_prefix("partition:").map(str::to_owned)).collect()))
            }
            ScanStep::Rows { ns, table, after, limit, max_bytes } => {
                let Some(id) = self.kv("id")?.map(|i| serde_json::from_str::<PartitionId>(&i)).transpose()? else { return Ok(ScanAnswer::Other) };
                if id.ns != ns || id.table != table {
                    return Ok(ScanAnswer::Other);
                }
                let mut params: Vec<Param> = vec![now().as_millis().into()];
                let mut rows_sql = "FROM docs WHERE (exp IS NULL OR exp > ?)".to_owned();
                if let Some(after) = after {
                    rows_sql.push_str(" AND sk > ?");
                    params.push(after.into());
                }
                rows_sql.push_str(" ORDER BY sk ASC LIMIT ?");
                params.push((limit as i64 + 1).into());
                // SQLite ends the rows at the bytes, so that they never are in memory all at once: a row is there if
                // the ones before it have fewer bytes than the limit
                let sql = match max_bytes {
                    Some(max) => {
                        params.push((max.min(i64::MAX as usize) as i64).into());
                        let before = "COALESCE(SUM(LENGTH(body)) OVER (ORDER BY sk ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS before";
                        format!("SELECT {DOC_COLUMNS} FROM (SELECT {DOC_COLUMNS}, {before} {rows_sql}) WHERE before < ? ORDER BY sk ASC")
                    }
                    None => format!("SELECT {DOC_COLUMNS} {rows_sql}"),
                };
                let mut rows: Vec<DocRow> = self.rows(&sql, params)?;
                let mut more = rows.len() > limit;
                rows.truncate(limit);
                let bytes: usize = rows.iter().map(|r| r.body.as_ref().map_or(0, String::len)).sum();
                // cut at the bytes: there may be more, and the next step finds out
                more |= max_bytes.is_some_and(|max| bytes >= max);
                let items = rows.iter().map(|r| r.to_wire(&id.pk)).collect::<Result<Vec<_>>>()?;
                Ok(ScanAnswer::Rows { items, more, bytes })
            }
        }
    }

    /// One step of a rollback; see [`crate::rollback`].
    async fn rollback(&self, step: ObjectStep) -> Result<ObjectAnswer> {
        if let ObjectStep::Register { id } = &step {
            self.exec("INSERT OR IGNORE INTO kv (k, v) VALUES (?, '')", vec![format!("partition:{id}").into()])?;
            return Ok(ObjectAnswer::Done);
        }
        // an object that still runs the version from before the pause could take writes in between
        if super::rollback::key(&self.env).is_none() {
            return Err(Error::unavailable("the app is not paused yet"));
        }
        let storage = self.state.storage();
        let raw: &JsValue = storage.as_raw().as_ref();
        let done = |job: &Job| Ok::<_, Error>(self.kv("rolled_back")?.as_deref() == Some(job.name().as_str()));
        match step {
            ObjectStep::Register { .. } => Ok(ObjectAnswer::Done),
            ObjectStep::Known { after } => {
                #[derive(Deserialize)]
                struct K {
                    k: String,
                }
                let sql = "SELECT k FROM kv WHERE k > ? AND k < 'partition;' ORDER BY k LIMIT 1000";
                let rows: Vec<K> = self.rows(sql, vec![format!("partition:{after}").into()])?;
                Ok(ObjectAnswer::Known(rows.into_iter().filter_map(|r| r.k.strip_prefix("partition:").map(str::to_owned)).collect()))
            }
            ObjectStep::Last => Ok(ObjectAnswer::Job(self.kv("job")?.map(|j| serde_json::from_str(&j)).transpose()?)),
            ObjectStep::Record(job) => {
                let last: Option<Job> = self.kv("job")?.map(|j| serde_json::from_str(&j)).transpose()?;
                self.transaction(|| {
                    if last.is_none_or(|l| l.started != job.started) {
                        self.exec("DELETE FROM kv WHERE k LIKE 'bookmark:%'", vec![])?;
                    }
                    self.set_kv("job", &serde_json::to_string(&job)?)
                })?;
                Ok(ObjectAnswer::Done)
            }
            ObjectStep::Keep { id, bookmark } => {
                let k = format!("bookmark:{id}");
                self.exec("INSERT OR IGNORE INTO kv (k, v) VALUES (?, ?)", vec![k.as_str().into(), bookmark.into()])?;
                Ok(ObjectAnswer::Bookmark(self.kv(&k)?))
            }
            ObjectStep::Kept { id } => Ok(ObjectAnswer::Bookmark(self.kv(&format!("bookmark:{id}"))?)),
            ObjectStep::Bookmark { job } if done(&job)? => Ok(ObjectAnswer::Bookmark(None)),
            ObjectStep::Bookmark { .. } => Ok(ObjectAnswer::Bookmark(Some(Self::js(raw, "getCurrentBookmark", &[]).await?))),
            ObjectStep::Rewind { job, .. } if done(&job)? => Ok(ObjectAnswer::Done),
            ObjectStep::Rewind { job, bookmark } => {
                let born = self.kv("born")?.and_then(|b| b.parse::<i64>().ok());
                let to = match job.plan(bookmark, born) {
                    Plan::Nothing => return Ok(ObjectAnswer::Done),
                    Plan::Empty => None,
                    Plan::Bookmark(b) => Some(b),
                    Plan::Moment if self.kv("marks_since")?.and_then(|s| s.parse::<i64>().ok()).is_some_and(|s| s <= job.to) => {
                        let Some(b) = self.mark_before(job.to)? else {
                            // nothing was written since
                            self.set_kv("unchanged", &job.name())?;
                            return Ok(ObjectAnswer::Done);
                        };
                        Some(b)
                    }
                    Plan::Moment => match Self::js(raw, "getBookmarkForTime", &[JsValue::from_f64(job.to as f64)]).await {
                        Ok(b) => Some(b),
                        // made after that moment, by a version that didn't note when
                        Err(e) if born.is_none() && e.message().contains(NOT_YET_THERE) => None,
                        Err(e) => return Err(e),
                    },
                };
                let Some(to) = to else {
                    self.transaction(|| {
                        for table in ["docs", "outbox", "index_sync"] {
                            self.exec(&format!("DELETE FROM {table}"), vec![])?;
                        }
                        Ok(())
                    })?;
                    return Ok(ObjectAnswer::Done);
                };
                // gone once the object is back in its past
                self.set_kv("rewinding", &job.name())?;
                Self::js(raw, "onNextSessionRestoreBookmark", &[to.into()]).await?;
                storage.sync().await.map_err(worker_err("sync"))?;
                self.restart_soon()?;
                Ok(ObjectAnswer::Done)
            }
            ObjectStep::Settle { job } => {
                if self.kv("rewinding")?.as_deref() == Some(job.name().as_str()) {
                    return Err(Error::unavailable("a partition object did not go back; run the rollback again"));
                }
                if !done(&job)? {
                    let id: Option<PartitionId> = self.kv("id")?.map(|s| serde_json::from_str(&s)).transpose()?;
                    let unchanged = self.kv("unchanged")?.as_deref() == Some(job.name().as_str());
                    self.transaction(|| {
                        self.exec("DELETE FROM kv WHERE k IN ('lease', 'wake_backoff')", vec![])?;
                        if !job.undo && !unchanged {
                            // the marks from here to the moment of the rollback went with the rows
                            self.set_kv("marks_since", &now().as_millis().to_string())?;
                            // the change handlers had these, unless they came in that very moment
                            self.exec("DELETE FROM outbox", vec![])?;
                        }
                        self.exec("DELETE FROM index_sync", vec![])?;
                        if let Some(id) = &id {
                            self.index_again(id)?;
                        }
                        self.set_kv("rolled_back", &job.name())
                    })?;
                }
                for _ in 0..20 {
                    if self.count("index_sync")? == 0 {
                        break;
                    }
                    self.flush_index().await?;
                }
                self.reschedule().await?;
                Ok(ObjectAnswer::More(self.count("index_sync")? > 0))
            }
        }
    }

    /// Queues the index rows of every live document.
    fn index_again(&self, id: &PartitionId) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let (sql, params) = match &after {
                None => ("", vec![]),
                Some(sk) => ("AND sk > ? ", vec![sk.as_str().into()]),
            };
            let rows: Vec<DocRow> =
                self.rows(&format!("SELECT {DOC_COLUMNS} FROM docs WHERE ix != 0 AND deleted = 0 {sql}ORDER BY sk LIMIT 200"), params)?;
            for r in &rows {
                let entries: Vec<IndexKey> = serde_json::from_str(&r.idx)?;
                if entries.is_empty() {
                    continue;
                }
                self.queue_index(&IndexUpdate {
                    tbl: id.physical_table(),
                    pk: id.pk.clone(),
                    sk: r.sk.clone(),
                    ver: version_key(&r.meta()),
                    entries,
                    exp: r.exp,
                    doc: Some(r.to_wire(&id.pk)?),
                    purge: false,
                })?;
            }
            match rows.last() {
                Some(r) => after = Some(r.sk.clone()),
                None => return Ok(()),
            }
        }
    }

    /// The Durable Object `fetch` handler: one JSON request, one JSON response.
    pub async fn fetch(&self, mut req: Request) -> worker::Result<Response> {
        let text = req.text().await?;
        if req.url()?.path() == "/rollback" {
            let res = match serde_json::from_str::<ObjectStep>(&text) {
                Ok(s) => self.rollback(s).await.unwrap_or_else(|e| ObjectAnswer::Error(e.message().to_owned())),
                Err(e) => ObjectAnswer::Error(format!("bad rollback step: {e}")),
            };
            return Response::from_json(&res);
        }
        if req.url()?.path() == "/scan" {
            let res = match serde_json::from_str::<ScanStep>(&text) {
                Ok(s) => self.scan(s).unwrap_or_else(|e| ScanAnswer::Error(e.message().to_owned())),
                Err(e) => ScanAnswer::Error(format!("bad scan step: {e}")),
            };
            return Response::from_json(&res);
        }
        if super::rollback::key(&self.env).is_some() {
            // the Worker answers 503 itself while the app is paused, so it runs again and this object
            // is behind: restarted, it gets the current version
            if let Err(e) = self.restart_soon() {
                worker::console_error!("rondine: {e}");
            }
            return Response::from_json(&PartitionResponse::error(&Error::unavailable(PAUSED)));
        }
        let res = match serde_json::from_str::<PartitionRequest>(&text) {
            Ok(r) => self.handle(r).await.unwrap_or_else(|e| PartitionResponse::error(&e)),
            Err(e) => PartitionResponse::error(&Error::invalid(format!("bad partition request: {e}"))),
        };
        Response::from_json(&res)
    }

    /// The alarm: purges expired documents and old tombstones, retries index updates and
    /// change-feed wake-ups, then sets the next alarm.
    pub async fn alarm(&self) -> worker::Result<Response> {
        if let Err(e) = self.run_alarm().await {
            worker::console_error!("rondine: partition alarm: {e}");
            return Err(worker::Error::RustError(e.to_string())); // the runtime retries the alarm
        }
        Response::ok("")
    }

    async fn run_alarm(&self) -> Result<()> {
        let now = now().as_millis();
        if super::rollback::key(&self.env).is_some() {
            return self.state.storage().set_alarm(now + 60_000).await.map_err(worker_err("set alarm"));
        }
        let id: Option<PartitionId> = self.kv("id")?.map(|s| serde_json::from_str(&s)).transpose()?;
        let expired: Vec<DocRow> = self.rows(&format!("SELECT {DOC_COLUMNS} FROM docs WHERE exp IS NOT NULL AND exp <= ?"), vec![now.into()])?;
        if !expired.is_empty() {
            self.transaction(|| {
                for r in &expired {
                    if let (true, Some(id)) = (r.ix != 0, &id) {
                        self.queue_index(&IndexUpdate {
                            tbl: id.physical_table(),
                            pk: id.pk.clone(),
                            sk: r.sk.clone(),
                            ver: version_key(&r.meta()),
                            entries: vec![],
                            exp: None,
                            doc: None,
                            purge: true,
                        })?;
                    }
                    self.exec("DELETE FROM docs WHERE sk = ? AND exp <= ?", vec![r.sk.as_str().into(), now.into()])?;
                }
                Ok(())
            })?;
        }
        if let Err(e) = self.flush_index().await {
            worker::console_warn!("rondine: index update failed, retrying later: {e}");
        }
        if self.count("outbox")? > 0 {
            if let Err(e) = self.wake().await {
                worker::console_warn!("rondine: change-feed wake-up failed, retrying later: {e}");
            }
            let backoff = self.kv("wake_backoff")?.and_then(|v| v.parse::<i64>().ok()).unwrap_or(WAKE_RETRY_MS);
            self.set_kv("wake_backoff", &(backoff * 2).min(WAKE_RETRY_MAX_MS).to_string())?;
        }
        self.reschedule().await
    }
}
