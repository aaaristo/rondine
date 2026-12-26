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
//! - `kv`: the object's identity (for the alarm), its HLC, the change-feed lease and the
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
    WireCondition, WireDoc, WireOp, WirePatch, Stmt,
};
use rondine::entity::{Hlc, IndexKey, Meta};
use rondine::limits::{MAX_DOC_BYTES, TOMBSTONE_TTL};
use rondine::store::ReplicatedWrite;
use rondine::{Error, Result, Timestamp};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::cell::RefCell;
use worker::{Env, Request, Response, SqlStorage, SqlStorageValue, State};

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS docs (sk TEXT PRIMARY KEY, body TEXT, etag TEXT NOT NULL, hlc_ms INTEGER NOT NULL, \
     hlc_c INTEGER NOT NULL, origin TEXT NOT NULL, updated INTEGER NOT NULL, deleted INTEGER NOT NULL, exp INTEGER, \
     idx TEXT NOT NULL, ix INTEGER NOT NULL)",
    "CREATE INDEX IF NOT EXISTS docs_exp ON docs (exp) WHERE exp IS NOT NULL",
    "CREATE TABLE IF NOT EXISTS outbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, doc TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS index_sync (sk TEXT PRIMARY KEY, ver TEXT NOT NULL, upd TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)",
];

/// How long a change-feed lease lasts without an acknowledgement.
const LEASE_MS: i64 = 5 * 60 * 1000;
/// First and longest wait before the alarm re-sends a change-feed wake-up.
const WAKE_RETRY_MS: i64 = 30_000;
const WAKE_RETRY_MAX_MS: i64 = 10 * 60 * 1000;
/// Wait before retrying index updates D1 refused.
const INDEX_RETRY_MS: i64 = 10_000;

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

/// What a committed write still has to do outside the transaction.
#[derive(Default)]
struct Effects {
    outbox: bool,
    index: bool,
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

    fn next_meta(&self, now: i64, origin: &str, deleted: bool) -> Result<Meta> {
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
        })
    }

    // ----------------------------------------------------------------- writes

    /// Stores one version, with its outbox entry and index update. Inside a transaction.
    fn store(&self, id: &PartitionId, feeds: bool, old: Option<&DocRow>, v: Version<'_>, fx: &mut Effects) -> Result<()> {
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
                    metas.push(self.next_meta(now, origin, true)?); // nothing to delete
                    continue;
                }
                return Err(condition_error(&condition, id, &op.sk));
            }
            let meta = self.next_meta(now, origin, deleting)?;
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
    fn patch(&self, id: &PartitionId, feeds: bool, p: &WirePatch, origin: &str, fx: &mut Effects) -> Result<WireDoc> {
        let now = now().as_millis();
        let current = self.current(&p.sk)?;
        if let Some(c) = &current {
            self.observe(c.meta().version)?;
        }
        let Some(row) = current.as_ref().filter(|r| r.live(now)) else {
            return Err(Error::not_found(format!("{} {}/{} not found", id.table, id.pk, p.sk)));
        };
        let body = row.to_wire(&id.pk)?.body.ok_or_else(|| Error::internal("live document without a body"))?;
        let patched = p.to_op(id).apply(&body)?;
        let size = serde_json::to_vec(&patched)?.len() + id.pk.len() + p.sk.len();
        if size > MAX_DOC_BYTES {
            return Err(Error::limit_exceeded(format!(
                "{}: patched document is {size} bytes, the portable limit is {MAX_DOC_BYTES}",
                id.table
            )));
        }
        let indexes: Vec<IndexKey> = serde_json::from_str(&row.idx)?;
        let meta = self.next_meta(now, origin, false)?;
        let version = Version { sk: &p.sk, body: Some(&patched), meta: &meta, exp: row.exp, indexes: &indexes };
        self.store(id, feeds, Some(row), version, fx)?;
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

    /// Applies pending index updates to D1 in one batch; failures stay for the alarm.
    async fn flush_index(&self) -> Result<()> {
        #[derive(Deserialize)]
        struct Pending {
            sk: String,
            ver: String,
            upd: String,
        }
        let pending: Vec<Pending> = self.rows("SELECT sk, ver, upd FROM index_sync LIMIT 50", vec![])?;
        if pending.is_empty() {
            return Ok(());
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
        Ok(())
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
            if let Err(e) = self.flush_index().await {
                worker::console_warn!("rondine: index update failed, the alarm retries: {e}");
            }
        }
        if let Err(e) = self.reschedule().await {
            worker::console_error!("rondine: cannot set the partition alarm: {e}");
        }
    }

    // ---------------------------------------------------------------- requests

    async fn handle(&self, req: PartitionRequest) -> Result<PartitionResponse> {
        let id = req.id().clone();
        self.exec("INSERT OR IGNORE INTO kv (k, v) VALUES ('id', ?)", vec![serde_json::to_string(&id)?.into()])?;
        let now = now().as_millis();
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
                let doc = self.transaction(|| self.patch(&id, feeds, &patch, &origin, &mut fx))?;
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

    /// The Durable Object `fetch` handler: one JSON request, one JSON response.
    pub async fn fetch(&self, mut req: Request) -> worker::Result<Response> {
        let text = req.text().await?;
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
