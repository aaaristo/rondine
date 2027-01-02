//! Documents in Firestore (Native mode).
//!
//! Layout: one collection per logical table. The document id encodes `(pk, sk)` reversibly
//! ([`doc_id`]); the keys are also stored as fields `pk` / `sk` so a partition query is
//! `pk == X ORDER BY sk`. The body is stored as a JSON string in `j`, which keeps JSON
//! exactly (Firestore has no unsigned 64-bit integers and does not distinguish `1` from
//! `1.0` the way JSON round-trips need), and is exempt from indexing. Metadata lives in
//! short fields (`etag`, `hms`/`hc` = HLC, `o` = origin, `u` = updated, `d` = deleted).
//! Index entries are `ix_<index>_pk` / `ix_<index>_sk`. `exp` is a Firestore timestamp for
//! the TTL policy (deletion is lazy, up to a day or more), and `expms` hides expired
//! documents at read time.
//!
//! Every write reads the current document, checks the rondine condition, and commits with
//! a Firestore precondition on that read (`updateTime`, or `exists: false`), retrying when
//! someone else wrote in between. The commit also appends the change to the outbox (see
//! [`crate::outbox`]) in the same atomic commit.
//!
//! Patches work the same way (read, apply the patch, commit the new image and its outbox
//! entry under an `updateTime` precondition) but retry contention with jittered backoff
//! for up to a minute, so many concurrent `add`s to one counter all land. A field transform
//! (`increment`) alone could not give the outbox the new image without a read. Firestore
//! read-write transactions would also work on real Firestore (wound-wait locking), but the
//! emulator's shared read locks deadlock concurrent transactions until its lock timeout.

use crate::bindings::Bindings;
use crate::firestore::{
    and, boolean, filter, get_bool, get_int, get_str, int, is_contention, order, reference, set_write, string,
    timestamp, Fields, Firestore, FsDoc, Precondition,
};
use crate::outbox;
use crate::rest::ApiError;
use async_trait::async_trait;
use base64::Engine;
use rondine::entity::{Hlc, IndexKey, Meta};
use rondine::limits::{MAX_DOC_BYTES, TOMBSTONE_TTL};
use rondine::store::{
    BatchSize, Condition, DocStore, Live, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, ScanPage, ScanRequest, StoredDoc, WriteKind,
    WriteOp,
};
use rondine::{Error, Result, SortKey, Timestamp};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) const PK: &str = "pk";
pub(crate) const SK: &str = "sk";
pub(crate) const BODY: &str = "j";
pub(crate) const ETAG: &str = "etag";
pub(crate) const HLC_MS: &str = "hms";
pub(crate) const HLC_C: &str = "hc";
pub(crate) const ORIGIN: &str = "o";
pub(crate) const UPDATED: &str = "u";
pub(crate) const DELETED: &str = "d";
pub(crate) const TRACE: &str = "tr";
/// Timestamp field the Firestore TTL policy deletes on (eventually).
pub(crate) const EXP: &str = "exp";
/// Epoch milliseconds, used to hide expired documents immediately.
pub(crate) const EXP_MS: &str = "expms";

/// Write attempts when concurrent writers keep invalidating the read.
const CONTENTION_RETRIES: usize = 10;
/// Firestore document ids are at most 1500 bytes.
const MAX_ID_BYTES: usize = 1500;

pub(crate) fn idx_pk(index: &str) -> String {
    format!("ix_{index}_pk")
}
pub(crate) fn idx_sk(index: &str) -> String {
    format!("ix_{index}_sk")
}

pub fn now() -> Timestamp {
    let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0);
    Timestamp::from_millis(ms)
}

fn escape(s: &str, out: &mut String) {
    for c in s.chars() {
        match c {
            '%' => out.push_str("%25"),
            '/' => out.push_str("%2F"),
            '~' => out.push_str("%7E"),
            c => out.push(c),
        }
    }
}

/// The Firestore document id of `(pk, sk)`: `k<pk>~<sk>` with `%`, `/` and `~` escaped, so
/// it never contains `/`, is never `.`/`..`/`__x__`, and decodes back with [`decode_doc_id`].
/// Ids that would exceed Firestore's 1500 bytes become `h<sha256>`; the keys are always in
/// the `pk`/`sk` fields as well, so nothing depends on decoding.
pub fn doc_id(pk: &str, sk: &str) -> String {
    let mut id = String::with_capacity(pk.len() + sk.len() + 2);
    id.push('k');
    escape(pk, &mut id);
    id.push('~');
    escape(sk, &mut id);
    if id.len() <= MAX_ID_BYTES {
        id
    } else {
        let mut data = pk.as_bytes().to_vec();
        data.push(0);
        data.extend_from_slice(sk.as_bytes());
        format!("h{}", crate::rest::sha256_hex(&data))
    }
}

/// `(pk, sk)` from an id made by [`doc_id`]; `None` for hashed ids.
pub fn decode_doc_id(id: &str) -> Option<(String, String)> {
    let (pk, sk) = id.strip_prefix('k')?.split_once('~')?;
    let unescape = |s: &str| s.replace("%2F", "/").replace("%7E", "~").replace("%25", "%");
    Some((unescape(pk), unescape(sk)))
}

/// The fields of a document version. `body: None` writes a tombstone (no index entries).
pub(crate) fn build_fields(
    pk: &str,
    sk: &str,
    body: Option<&Value>,
    meta: &Meta,
    indexes: &[IndexKey],
    expires_at: Option<Timestamp>,
) -> Result<Fields> {
    let mut f = Fields::new();
    if let Some(body) = body {
        if !body.is_object() {
            return Err(Error::internal("document body is not an object"));
        }
        f.insert(BODY.into(), string(&serde_json::to_string(body)?));
        for ik in indexes {
            f.insert(idx_pk(&ik.index), string(&ik.pk));
            f.insert(idx_sk(&ik.index), string(&ik.sk));
        }
    }
    f.insert(PK.into(), string(pk));
    f.insert(SK.into(), string(sk));
    f.insert(ETAG.into(), string(&meta.etag));
    f.insert(HLC_MS.into(), int(meta.version.millis));
    f.insert(HLC_C.into(), int(meta.version.counter as i64));
    f.insert(ORIGIN.into(), string(&meta.origin));
    f.insert(UPDATED.into(), int(meta.updated_at.as_millis()));
    f.insert(DELETED.into(), boolean(meta.deleted));
    if let Some(t) = &meta.trace {
        f.insert(TRACE.into(), string(t));
    }
    if let Some(exp) = expires_at {
        f.insert(EXP.into(), timestamp(exp));
        f.insert(EXP_MS.into(), int(exp.as_millis()));
    }
    Ok(f)
}

fn missing(k: &str) -> Error {
    Error::internal(format!("Firestore document is missing `{k}`"))
}

pub(crate) fn meta_of(f: &Fields) -> Result<Meta> {
    Ok(Meta {
        etag: get_str(f, ETAG).ok_or_else(|| missing(ETAG))?.to_owned(),
        version: Hlc {
            millis: get_int(f, HLC_MS).ok_or_else(|| missing(HLC_MS))?,
            counter: get_int(f, HLC_C).ok_or_else(|| missing(HLC_C))? as u32,
        },
        origin: get_str(f, ORIGIN).ok_or_else(|| missing(ORIGIN))?.to_owned(),
        updated_at: Timestamp::from_millis(get_int(f, UPDATED).ok_or_else(|| missing(UPDATED))?),
        deleted: get_bool(f, DELETED).unwrap_or(false),
        trace: get_str(f, TRACE).map(str::to_owned),
    })
}

pub(crate) fn doc_from_fields(f: &Fields) -> Result<StoredDoc> {
    let meta = meta_of(f)?;
    let body = if meta.deleted {
        None
    } else {
        let j = get_str(f, BODY).ok_or_else(|| missing(BODY))?;
        Some(serde_json::from_str(j).map_err(|e| Error::internal(format!("stored body is not JSON: {e}")))?)
    };
    Ok(StoredDoc {
        pk: get_str(f, PK).ok_or_else(|| missing(PK))?.to_owned(),
        sk: get_str(f, SK).ok_or_else(|| missing(SK))?.to_owned(),
        body,
        meta,
    })
}

pub(crate) fn is_live(f: &Fields, now: Timestamp) -> bool {
    let deleted = get_bool(f, DELETED).unwrap_or(false);
    let expired = get_int(f, EXP_MS).is_some_and(|e| e <= now.as_millis());
    !deleted && !expired
}

pub(crate) fn index_keys(f: &Fields) -> Vec<IndexKey> {
    f.iter()
        .filter_map(|(k, v)| {
            let name = k.strip_prefix("ix_")?.strip_suffix("_pk")?;
            Some(IndexKey { index: name.to_owned(), pk: v["stringValue"].as_str()?.to_owned(), sk: get_str(f, &idx_sk(name))?.to_owned() })
        })
        .collect()
}

fn fs_err(e: ApiError) -> Error {
    e.into_error("Firestore")
}

fn condition_error(c: &Condition, table: &str, pk: &str, sk: &str) -> Error {
    let what = format!("{table} {pk}/{sk}");
    match c {
        Condition::NotExists => Error::conflict(format!("{what} already exists")),
        Condition::Exists => Error::not_found(format!("{what} not found")),
        _ => Error::precondition_failed(format!("{what} changed since it was read")),
    }
}

/// Whether `c` holds for the current document.
fn holds(c: &Condition, current: Option<&FsDoc>, now: Timestamp) -> bool {
    let live = current.filter(|d| is_live(&d.fields, now));
    match c {
        Condition::None => true,
        Condition::NotExists => live.is_none(),
        Condition::Exists => live.is_some(),
        Condition::Etag(e) => live.is_some_and(|d| get_str(&d.fields, ETAG) == Some(e.as_str())),
    }
}

/// Opaque query cursor: the sort value and document name of the last item returned.
fn encode_cursor(sort: &str, name: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json!([sort, name]).to_string())
}

fn decode_cursor(c: &str) -> Result<(String, String)> {
    let bad = || Error::invalid("malformed cursor");
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(c).map_err(|_| bad())?;
    let v: Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
    Ok((v[0].as_str().ok_or_else(bad)?.to_owned(), v[1].as_str().ok_or_else(bad)?.to_owned()))
}

/// The largest code point, used as the upper bound of a prefix range. Firestore orders
/// strings by UTF-8 bytes, like rondine key parts.
const MAX_CHAR: char = '\u{10FFFF}';

fn sort_filters(field: &str, cond: &SortKey) -> Vec<Value> {
    let f = |op: &str, v: &str| filter(field, op, string(v));
    match cond {
        SortKey::Eq(s) => vec![f("EQUAL", s)],
        SortKey::Lt(s) => vec![f("LESS_THAN", s)],
        SortKey::Le(s) => vec![f("LESS_THAN_OR_EQUAL", s)],
        SortKey::Gt(s) => vec![f("GREATER_THAN", s)],
        SortKey::Ge(s) => vec![f("GREATER_THAN_OR_EQUAL", s)],
        SortKey::Between(a, b) => vec![f("GREATER_THAN_OR_EQUAL", a), f("LESS_THAN_OR_EQUAL", b)],
        SortKey::BeginsWith(p) => vec![f("GREATER_THAN_OR_EQUAL", p), f("LESS_THAN", &format!("{p}{MAX_CHAR}"))],
    }
}

/// Documents in Firestore. See the module docs for the layout.
pub struct FirestoreDocs {
    pub(crate) fs: Firestore,
    pub(crate) bindings: Arc<Bindings>,
    hlc: Mutex<Hlc>,
}

/// One document write, prepared against the current state.
struct Prepared {
    writes: Vec<Value>,
    meta: Meta,
}

impl FirestoreDocs {
    pub(crate) fn new(fs: Firestore, bindings: Arc<Bindings>) -> Self {
        FirestoreDocs { fs, bindings, hlc: Mutex::new(Hlc::default()) }
    }

    fn observe(&self, v: Hlc) {
        let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
        *h = h.observe(v);
    }

    fn next_meta(&self, now: Timestamp, deleted: bool, trace: &Option<String>) -> Meta {
        let hlc = {
            let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
            *h = h.tick(now);
            *h
        };
        let mut r = [0u8; 4];
        getrandom::getrandom(&mut r).expect("OS randomness");
        Meta {
            etag: format!("{}-{}-{:08x}", hlc.millis, hlc.counter, u32::from_le_bytes(r)),
            version: hlc,
            origin: self.bindings.region.clone(),
            updated_at: now,
            deleted,
            trace: trace.clone(),
        }
    }

    /// The writes for one new document version: the document, plus its outbox entry.
    fn version_writes(
        &self,
        table: &str,
        name: &str,
        fields: Fields,
        current: Option<&FsDoc>,
        seq: usize,
        now: Timestamp,
    ) -> Vec<Value> {
        let mut writes = Vec::with_capacity(2);
        if self.bindings.feeds_changes(table) {
            if let Some(outbox) = &self.bindings.outbox {
                writes.push(outbox::entry_write(&self.fs, outbox, table, &fields, seq, now));
            }
        }
        writes.insert(0, set_write(name, fields, Precondition::of(current)));
        writes
    }

    /// `None` when the op changes nothing (deleting a document that is not there).
    fn prepare(&self, op: &WriteOp, name: &str, current: Option<&FsDoc>, seq: usize, now: Timestamp, size: &mut BatchSize) -> Result<Option<Prepared>> {
        if let Some(c) = current {
            if let Ok(m) = meta_of(&c.fields) {
                self.observe(m.version); // per-document versions stay monotonic across instances
            }
        }
        let deleting = matches!(op.kind, WriteKind::Delete);
        // a delete only writes a tombstone over a live document
        let condition = if deleting && op.condition == Condition::None { Condition::Exists } else { op.condition.clone() };
        if !holds(&condition, current, now) {
            if deleting && op.condition == Condition::None {
                return Ok(None);
            }
            return Err(condition_error(&condition, &op.table, &op.pk, &op.sk));
        }
        let live = current.filter(|d| matches!(op.kind, WriteKind::Patch { .. }) && is_live(&d.fields, now));
        let live = live.map(|d| {
            let body = doc_from_fields(&d.fields)?.body.ok_or_else(|| missing(BODY))?;
            Ok::<_, Error>(Live { body, indexes: index_keys(&d.fields), expires_at: get_int(&d.fields, EXP_MS).map(Timestamp::from_millis) })
        });
        let op = &op.resolve(live.transpose()?)?;
        size.add(op)?;
        let meta = self.next_meta(now, deleting, &op.trace);
        let fields = match &op.kind {
            WriteKind::Patch { .. } => return Err(Error::internal("a patch has to be resolved first")),
            WriteKind::Put(body) => build_fields(&op.pk, &op.sk, Some(body), &meta, &op.indexes, op.expires_at)?,
            WriteKind::Delete => build_fields(&op.pk, &op.sk, None, &meta, &[], Some(now + TOMBSTONE_TTL))?,
        };
        Ok(Some(Prepared { writes: self.version_writes(&op.table, name, fields, current, seq, now), meta }))
    }

    /// The writes for one patch attempt against `current`, and the version they create.
    fn prepare_patch(&self, op: &PatchOp, name: &str, current: Option<FsDoc>, now: Timestamp) -> Result<(Vec<Value>, StoredDoc)> {
        let Some(current) = current.filter(|d| is_live(&d.fields, now)) else {
            return Err(Error::not_found(format!("{} {}/{} not found", op.table, op.pk, op.sk)));
        };
        let stored = doc_from_fields(&current.fields)?;
        self.observe(stored.meta.version);
        let body = stored.body.ok_or_else(|| missing(BODY))?;
        let patched = op.apply(&body)?;
        let size = serde_json::to_vec(&patched)?.len() + op.pk.len() + op.sk.len();
        if size > MAX_DOC_BYTES {
            return Err(Error::limit_exceeded(format!(
                "{}: patched document is {size} bytes, the portable limit is {MAX_DOC_BYTES}",
                op.table
            )));
        }
        // patched fields never feed indexes or the expiry, so both carry over unchanged
        let expires_at = get_int(&current.fields, EXP_MS).map(Timestamp::from_millis);
        let meta = self.next_meta(now, false, &op.trace);
        let fields = build_fields(&op.pk, &op.sk, Some(&patched), &meta, &index_keys(&current.fields), expires_at)?;
        let writes = self.version_writes(&op.table, name, fields, Some(&current), 0, now);
        Ok((writes, StoredDoc { pk: op.pk.clone(), sk: op.sk.clone(), body: Some(patched), meta }))
    }
}

/// How long a write, batch or patch keeps retrying when concurrent writes keep invalidating its read.
const RETRY_BUDGET: Duration = Duration::from_secs(60);

/// Sleeps for a random time up to `delay` (full jitter), then doubles `delay`, up to 500 ms.
async fn backoff(delay: &mut Duration) {
    let mut r = [0u8; 4];
    getrandom::getrandom(&mut r).expect("OS randomness");
    let frac = u32::from_le_bytes(r) as f64 / u32::MAX as f64;
    tokio::time::sleep(delay.mul_f64(frac)).await;
    *delay = (*delay * 2).min(Duration::from_millis(500));
}

fn contention_error(e: Option<ApiError>) -> Error {
    Error::unavailable(format!(
        "Firestore: the document kept changing during the write ({})",
        e.map(|e| e.to_string()).unwrap_or_default()
    ))
}

/// How many documents a scan with a limit of bytes asks Firestore for at once: 20 MB at the most.
const SCAN_AT_ONCE: usize = 50;

#[async_trait]
impl DocStore for FirestoreDocs {
    /// Read, [`PatchOp::apply`], then commit the new version and its outbox entry with an
    /// `updateTime` precondition on the read, so a concurrent write makes the commit fail
    /// rather than be lost. Contended patches retry with jittered backoff for up to
    /// [`RETRY_BUDGET`], so concurrent `add`s all land.
    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        let collection = self.bindings.table(&op.table)?.to_owned();
        let name = self.fs.name(&collection, &doc_id(&op.pk, &op.sk));
        let started = Instant::now();
        let mut delay = Duration::from_millis(10);
        loop {
            let current = self.fs.batch_get(std::slice::from_ref(&name)).await.map_err(fs_err)?.remove(&name);
            let (writes, doc) = self.prepare_patch(&op, &name, current, now())?;
            match self.fs.commit(writes).await {
                Ok(_) => return Ok(doc),
                Err(e) if is_contention(&e) && started.elapsed() < RETRY_BUDGET => backoff(&mut delay).await,
                Err(e) if is_contention(&e) => return Err(contention_error(Some(e))),
                Err(e) => return Err(fs_err(e)),
            }
        }
    }

    /// One `batchGet` for all keys, in the order of `keys`.
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let collection = self.bindings.table(table)?;
        let names: Vec<String> = keys.iter().map(|(pk, sk)| self.fs.name(collection, &doc_id(pk, sk))).collect();
        let mut unique = names.clone();
        unique.sort();
        unique.dedup(); // batchGet rejects duplicate names
        let found = self.fs.batch_get(&unique).await.map_err(fs_err)?;
        let now = now();
        names
            .iter()
            .map(|n| match found.get(n) {
                Some(d) if is_live(&d.fields, now) => doc_from_fields(&d.fields).map(Some),
                _ => Ok(None),
            })
            .collect()
    }

    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        let collection = self.bindings.table(table)?;
        match self.fs.get(collection, &doc_id(pk, sk)).await.map_err(fs_err)? {
            Some(d) if is_live(&d.fields, now()) => Ok(Some(doc_from_fields(&d.fields)?)),
            _ => Ok(None),
        }
    }

    async fn write(&self, op: WriteOp) -> Result<Meta> {
        let collection = self.bindings.table(&op.table)?.to_owned();
        let name = self.fs.name(&collection, &doc_id(&op.pk, &op.sk));
        // contended writes retry with jittered backoff (like patches), so concurrent writers
        // to one document all land rather than give up after a few immediate retries
        let started = Instant::now();
        let mut delay = Duration::from_millis(10);
        loop {
            let now = now();
            let current = self.fs.batch_get(std::slice::from_ref(&name)).await.map_err(fs_err)?.remove(&name);
            let Some(p) = self.prepare(&op, &name, current.as_ref(), 0, now, &mut BatchSize::default())? else {
                return Ok(self.next_meta(now, true, &op.trace)); // nothing to delete
            };
            match self.fs.commit(p.writes).await {
                Ok(_) => return Ok(p.meta),
                Err(e) if is_contention(&e) && started.elapsed() < RETRY_BUDGET => backoff(&mut delay).await,
                Err(e) if is_contention(&e) => return Err(contention_error(Some(e))),
                Err(e) => return Err(fs_err(e)),
            }
        }
    }

    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        let Some(first) = ops.first() else { return Ok(Vec::new()) };
        if ops.iter().any(|o| o.table != first.table || o.pk != first.pk) {
            return Err(Error::invalid("a batch must stay within one partition of one table"));
        }
        let mut seen = HashSet::new();
        if !ops.iter().all(|o| seen.insert(o.sk.as_str())) {
            return Err(Error::invalid("a batch writes the same document more than once"));
        }
        let collection = self.bindings.table(&first.table)?.to_owned();
        let names: Vec<String> = ops.iter().map(|o| self.fs.name(&collection, &doc_id(&o.pk, &o.sk))).collect();
        let started = Instant::now();
        let mut delay = Duration::from_millis(10);
        loop {
            let now = now();
            let current = self.fs.batch_get(&names).await.map_err(fs_err)?;
            let mut writes = Vec::new();
            let mut size = BatchSize::default();
            let mut metas = Vec::with_capacity(ops.len());
            for (seq, (op, name)) in ops.iter().zip(&names).enumerate() {
                match self.prepare(op, name, current.get(name), seq, now, &mut size)? {
                    Some(p) => {
                        writes.extend(p.writes);
                        metas.push(p.meta);
                    }
                    None => metas.push(self.next_meta(now, true, &op.trace)),
                }
            }
            if writes.is_empty() {
                return Ok(metas);
            }
            match self.fs.commit(writes).await {
                Ok(_) => return Ok(metas),
                Err(e) if is_contention(&e) && started.elapsed() < RETRY_BUDGET => backoff(&mut delay).await,
                Err(e) if is_contention(&e) => return Err(contention_error(Some(e))),
                Err(e) => return Err(fs_err(e)),
            }
        }
    }

    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        let collection = self.bindings.table(&q.table)?.to_owned();
        let limit = q.limit.max(1);
        let (pk_field, sk_field) = match &q.index {
            None => (PK.to_owned(), SK.to_owned()),
            Some(ix) => (idx_pk(ix), idx_sk(ix)),
        };
        let mut filters = vec![filter(&pk_field, "EQUAL", string(&q.pk))];
        if let Some(cond) = &q.sort {
            filters.extend(sort_filters(&sk_field, cond));
        }
        let prefix = match &q.sort {
            Some(SortKey::BeginsWith(p)) => Some(p.clone()),
            _ => None,
        };
        let where_ = and(filters);
        let orders = json!([order(&sk_field, q.descending), order("__name__", q.descending)]);
        let mut after = q.cursor.as_deref().map(decode_cursor).transpose()?;
        let now = now();
        // tombstones and expired documents are filtered here, so keep reading until a full
        // page (plus one, to know whether there is more) of live documents is found
        let mut found: Vec<(StoredDoc, String, String)> = Vec::new();
        loop {
            let fetch = limit + 1 - found.len();
            let mut sq = json!({
                "from": [{ "collectionId": collection }],
                "where": where_,
                "orderBy": orders,
                "limit": fetch,
            });
            if let Some((sort, name)) = &after {
                sq["startAt"] = json!({ "values": [string(sort), reference(name)], "before": false });
            }
            let rows = self.fs.run_query(sq).await.map_err(fs_err)?;
            let exhausted = rows.len() < fetch;
            for d in &rows {
                let sort = get_str(&d.fields, &sk_field).unwrap_or_default().to_owned();
                after = Some((sort.clone(), d.name.clone()));
                if !is_live(&d.fields, now) || prefix.as_ref().is_some_and(|p| !sort.starts_with(p.as_str())) {
                    continue;
                }
                found.push((doc_from_fields(&d.fields)?, sort, d.name.clone()));
            }
            if exhausted || found.len() > limit {
                break;
            }
        }
        let more = found.len() > limit;
        found.truncate(limit);
        let cursor = if more { found.last().map(|(_, sort, name)| encode_cursor(sort, name)) } else { None };
        Ok(QueryPage { items: found.into_iter().map(|(d, _, _)| d).collect(), cursor })
    }

    /// In the order of the document names. Expired documents are left out here, so a page can come out short.
    async fn scan(&self, req: ScanRequest) -> Result<ScanPage> {
        let collection = self.bindings.table(&req.table)?.to_owned();
        let limit = req.limit.clamp(1, rondine::limits::MAX_QUERY_LIMIT);
        let mut after = None;
        if let Some(c) = &req.cursor {
            let bad = || Error::invalid("malformed cursor");
            let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(c).map_err(|_| bad())?;
            let name = String::from_utf8(bytes).map_err(|_| bad())?;
            if !name.starts_with(&self.fs.name(&collection, "")) {
                return Err(Error::invalid("cursor belongs to a different query"));
            }
            after = Some(name);
        }
        // Firestore can't end a query at a number of bytes, so with such a limit it is asked for little at a time
        let at_once = if req.max_bytes.is_some() { limit.min(SCAN_AT_ONCE) } else { limit };
        let now = now();
        let expired = |f: &Fields| get_int(f, EXP_MS).is_some_and(|e| e <= now.as_millis());
        let (mut items, mut read, mut bytes) = (Vec::new(), 0, 0);
        loop {
            let asked = at_once.min(limit - read);
            let mut sq = json!({ "from": [{ "collectionId": collection }], "orderBy": [order("__name__", false)], "limit": asked });
            if let Some(name) = &after {
                sq["startAt"] = json!({ "values": [reference(name)], "before": false });
            }
            let rows = self.fs.run_query(sq).await.map_err(fs_err)?;
            read += rows.len();
            for d in rows.iter().filter(|d| !expired(&d.fields)) {
                let doc = doc_from_fields(&d.fields)?;
                if req.max_bytes.is_some() {
                    bytes += doc.body.as_ref().map_or(0, |b| b.to_string().len());
                }
                items.push(doc);
            }
            if rows.len() < asked {
                after = None;
                break;
            }
            after = rows.last().map(|d| d.name.clone());
            if read >= limit || req.max_bytes.is_some_and(|max| bytes >= max) {
                break;
            }
        }
        let cursor = after.map(|name| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(name));
        Ok(ScanPage { items, cursor })
    }

    async fn apply_replicated(&self, w: ReplicatedWrite) -> Result<bool> {
        self.observe(w.meta.version);
        let collection = self.bindings.table(&w.table)?.to_owned();
        let name = self.fs.name(&collection, &doc_id(&w.pk, &w.sk));
        let deleting = w.body.is_none() || w.meta.deleted;
        let mut meta = w.meta.clone();
        meta.deleted = deleting;
        let fields = if deleting {
            build_fields(&w.pk, &w.sk, None, &meta, &[], Some(w.meta.updated_at + TOMBSTONE_TTL))?
        } else {
            build_fields(&w.pk, &w.sk, w.body.as_ref(), &meta, &w.indexes, w.expires_at)?
        };
        let mut last = None;
        for _ in 0..CONTENTION_RETRIES {
            let current = self.fs.batch_get(std::slice::from_ref(&name)).await.map_err(fs_err)?.remove(&name);
            if let Some(c) = &current {
                if let Ok(stored) = meta_of(&c.fields) {
                    if !meta.wins_over(&stored) {
                        return Ok(false);
                    }
                }
            }
            let writes = self.version_writes(&w.table, &name, fields.clone(), current.as_ref(), 0, now());
            match self.fs.commit(writes).await {
                Ok(_) => return Ok(true),
                Err(e) if is_contention(&e) => last = Some(e),
                Err(e) => return Err(fs_err(e)),
            }
        }
        Err(contention_error(last))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_round_trip() {
        for (pk, sk) in [("c1", ""), ("a/b", "x~y"), ("100%", "%2F"), ("", ""), ("é", "..")] {
            let id = doc_id(pk, sk);
            assert!(!id.contains('/'), "{id}");
            assert_eq!(decode_doc_id(&id), Some((pk.to_owned(), sk.to_owned())), "{id}");
        }
        assert_ne!(doc_id("a~b", ""), doc_id("a", "b"));
        let long = doc_id(&"x".repeat(1023), &"y".repeat(1023));
        assert!(long.starts_with('h') && long.len() == 65);
        assert_eq!(long, doc_id(&"x".repeat(1023), &"y".repeat(1023)));
        assert_eq!(decode_doc_id(&long), None);
    }

    #[test]
    fn fields_round_trip() {
        let body = json!({"a": 1, "big": u64::MAX, "f": 1.0, "s": "x", "n": null, "l": [true], "m": {"k": -3}});
        let meta = Meta {
            etag: "e1".into(),
            version: Hlc { millis: 10, counter: 2 },
            origin: "gcp-us".into(),
            updated_at: Timestamp::from_millis(10),
            deleted: false,
            trace: Some("t".into()),
        };
        let ix = vec![IndexKey { index: "by_x".into(), pk: "p".into(), sk: "".into() }];
        let f = build_fields("pk1", "", Some(&body), &meta, &ix, Some(Timestamp::from_millis(5_000))).unwrap();
        let doc = doc_from_fields(&f).unwrap();
        assert_eq!(doc.body, Some(body));
        assert_eq!((doc.pk.as_str(), doc.sk.as_str()), ("pk1", ""));
        assert_eq!(doc.meta, meta);
        assert_eq!(index_keys(&f), ix);
        assert!(is_live(&f, Timestamp::from_millis(4_999)) && !is_live(&f, Timestamp::from_millis(5_000)));
        let mut dead = meta.clone();
        dead.deleted = true;
        let t = build_fields("pk1", "", None, &dead, &ix, None).unwrap();
        assert!(!t.contains_key(BODY) && index_keys(&t).is_empty() && !is_live(&t, Timestamp::from_millis(0)));
        assert_eq!(doc_from_fields(&t).unwrap().body, None);
    }

    #[test]
    fn cursors_and_filters() {
        let c = encode_cursor("0001", "projects/p/databases/(default)/documents/c/kx~y");
        assert_eq!(decode_cursor(&c).unwrap().0, "0001");
        assert_eq!(decode_cursor("!!").unwrap_err().kind(), rondine::ErrorKind::Invalid);
        let f = sort_filters("sk", &SortKey::BeginsWith("x".into()));
        assert_eq!(f.len(), 2);
        assert_eq!(f[1]["fieldFilter"]["op"], "LESS_THAN");
    }
}
