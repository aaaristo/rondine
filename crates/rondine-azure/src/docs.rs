//! Documents in Cosmos DB for NoSQL: one container per logical table, partition key path
//! `/pk`, the document body under `body`, rondine metadata in top-level fields.
//!
//! Item layout:
//!
//! | field | meaning |
//! |---|---|
//! | `id` | the sort key, encoded for Cosmos ids (see [`doc_id`]) |
//! | `pk`, `sk` | partition and sort key as given (`sk` is what queries filter and order on) |
//! | `body` | the document; absent on tombstones |
//! | `ix` | `{ "<index>": { "pk", "sk", "o" } }`; `o` = index sort key + `\u{1}` + `pk` + `\u{1}` + `sk`, a unique order |
//! | `m` | replication metadata `{ "ms", "c", "origin", "upd", "trace" }`: HLC millis and counter, origin region, update time, trace (one field, so a partial update refreshes it with one operation) |
//! | `del` | whether this is a tombstone |
//! | `exp` | expiry in epoch milliseconds (hides the item immediately) |
//! | `ttl` | seconds until Cosmos deletes the item (container TTL is on, without a default) |
//!
//! The etag of a document is Cosmos DB's `_etag`. Conditional writes read the current item,
//! check the condition against it (tombstones and expired items count as absent) and write with
//! `If-Match` on the etag they read, or create when nothing exists, retrying on a race.
//!
//! Patches run as Cosmos DB partial document updates (see [`CosmosDocStore::patch`]).

use crate::bindings::Bindings;
use crate::cosmos::{Cosmos, Scope, Written};
use crate::util::{hex, now, sha256_hex, unhex};
use async_trait::async_trait;
use rondine::entity::{Hlc, IndexKey, Meta};
use rondine::limits::{MAX_DOC_BYTES, TOMBSTONE_TTL};
use rondine::store::{
    BatchSize, Condition, DocStore, FieldTest, Live, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, ScanPage, ScanRequest, StoredDoc, WriteKind,
    WriteOp,
};
use rondine::{Error, Result, SortKey, Timestamp};
use serde_json::{json, Map, Value};
use std::sync::{Arc, Mutex};

/// The partition key path of every container.
pub const PK_PATH: &str = "/pk";
/// Attempts of a read-check-write cycle before giving up under contention.
const RACE_RETRIES: usize = 30;
/// Attempts of a patch. Concurrent patches to one document only retry when they lose an HLC
/// race (or take the read-and-replace path), so this is generous: correctness first.
const PATCH_RETRIES: usize = 60;
/// Point reads in flight at once for `get_many`.
const GET_MANY_CONCURRENCY: usize = 16;
/// Separator inside index order keys; keys cannot contain control characters.
const SEP: char = '\u{1}';

/// A Cosmos DB id for a sort key: `k` + the key with `%`, `/`, `\`, `?`, `#` and control
/// characters percent-encoded (reversible), or `h` + SHA-256 when that would exceed the
/// 1023-byte id limit. The prefix makes the empty sort key a valid id.
pub fn doc_id(sk: &str) -> String {
    let mut out = String::with_capacity(sk.len() + 1);
    out.push('k');
    for c in sk.chars() {
        if matches!(c, '%' | '/' | '\\' | '?' | '#') || c.is_control() {
            let mut buf = [0u8; 4];
            for b in c.encode_utf8(&mut buf).bytes() {
                out.push_str(&format!("%{b:02X}"));
            }
        } else {
            out.push(c);
        }
    }
    if out.len() > 1023 {
        return format!("h{}", sha256_hex(sk.as_bytes()));
    }
    out
}

fn index_field(index: &str) -> Result<String> {
    if index.is_empty() || !index.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(Error::invalid(format!("bad index name `{index}`")));
    }
    Ok(format!("c.ix[\"{index}\"]"))
}

fn order_key(isk: &str, pk: &str, sk: &str) -> String {
    format!("{isk}{SEP}{pk}{SEP}{sk}")
}

/// The full item for a document version. `body: None` writes a tombstone.
pub fn build_item(
    pk: &str,
    sk: &str,
    body: Option<&Value>,
    meta: &Meta,
    indexes: &[IndexKey],
    expires_at: Option<Timestamp>,
    now: Timestamp,
) -> Result<Value> {
    let mut item = Map::new();
    item.insert("id".into(), Value::String(doc_id(sk)));
    item.insert("pk".into(), Value::String(pk.to_owned()));
    item.insert("sk".into(), Value::String(sk.to_owned()));
    if let Some(body) = body {
        if !body.is_object() {
            return Err(Error::internal("document body is not an object"));
        }
        item.insert("body".into(), body.clone());
        let mut ix = Map::new();
        for k in indexes {
            index_field(&k.index)?;
            ix.insert(k.index.clone(), json!({ "pk": k.pk, "sk": k.sk, "o": order_key(&k.sk, pk, sk) }));
        }
        item.insert("ix".into(), Value::Object(ix));
    }
    item.insert("m".into(), meta_field(meta));
    item.insert("del".into(), Value::Bool(meta.deleted));
    if let Some(exp) = expires_at {
        item.insert("exp".into(), json!(exp.as_millis()));
        let secs = (exp.millis_since(now) + 999).div_euclid(1000).max(1);
        item.insert("ttl".into(), json!(secs));
    }
    Ok(Value::Object(item))
}

fn int(item: &Value, k: &str) -> Result<i64> {
    item[k].as_i64().ok_or_else(|| Error::internal(format!("item is missing `{k}`")))
}

fn string<'a>(item: &'a Value, k: &str) -> Result<&'a str> {
    item[k].as_str().ok_or_else(|| Error::internal(format!("item is missing `{k}`")))
}

pub fn is_live(item: &Value, now: Timestamp) -> bool {
    let deleted = item["del"].as_bool().unwrap_or(false);
    let expired = item["exp"].as_i64().is_some_and(|e| e <= now.as_millis());
    !deleted && !expired
}

/// The `m` field of an item.
fn meta_field(meta: &Meta) -> Value {
    json!({
        "ms": meta.version.millis,
        "c": meta.version.counter,
        "origin": meta.origin,
        "upd": meta.updated_at.as_millis(),
        "trace": meta.trace,
    })
}

pub fn meta_of(item: &Value) -> Result<Meta> {
    // items written before the metadata moved under `m` keep it in top-level fields
    let (m, [ms, c, origin, upd]) = match item.get("m") {
        Some(m) if m.is_object() => (m, ["ms", "c", "origin", "upd"]),
        _ => (item, ["hlc_ms", "hlc_c", "origin", "upd"]),
    };
    Ok(Meta {
        etag: string(item, "_etag")?.to_owned(),
        version: Hlc { millis: int(m, ms)?, counter: int(m, c)? as u32 },
        origin: string(m, origin)?.to_owned(),
        updated_at: Timestamp::from_millis(int(m, upd)?),
        deleted: item["del"].as_bool().unwrap_or(false),
        trace: m["trace"].as_str().map(str::to_owned),
    })
}

pub fn doc_from_item(item: &Value) -> Result<StoredDoc> {
    let meta = meta_of(item)?;
    let body = if meta.deleted { None } else { Some(item.get("body").cloned().unwrap_or_else(|| json!({}))) };
    Ok(StoredDoc { pk: string(item, "pk")?.to_owned(), sk: string(item, "sk")?.to_owned(), body, meta })
}

pub fn index_keys(item: &Value) -> Vec<IndexKey> {
    let mut out: Vec<IndexKey> = item["ix"]
        .as_object()
        .map(|m| {
            m.iter()
                .filter_map(|(name, v)| {
                    Some(IndexKey { index: name.clone(), pk: v["pk"].as_str()?.to_owned(), sk: v["sk"].as_str()?.to_owned() })
                })
                .collect()
        })
        .unwrap_or_default();
    out.sort_by(|a, b| a.index.cmp(&b.index));
    out
}

pub fn expires_at(item: &Value) -> Option<Timestamp> {
    item["exp"].as_i64().map(Timestamp::from_millis)
}

fn encode_cursor(last: &str) -> String {
    hex(json!({ "after": last }).to_string().as_bytes())
}

fn decode_cursor(c: &str) -> Result<String> {
    unhex(c)
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|v| v["after"].as_str().map(str::to_owned))
        .ok_or_else(|| Error::invalid("malformed cursor"))
}

fn condition_error(c: &Condition, table: &str, pk: &str, sk: &str) -> Error {
    let what = format!("{table} {pk}/{sk}");
    match c {
        Condition::NotExists => Error::conflict(format!("{what} already exists")),
        Condition::Exists => Error::not_found(format!("{what} not found")),
        _ => Error::precondition_failed(format!("{what} changed since it was read")),
    }
}

/// Checks a write's condition against the live document (if any).
fn check(c: &Condition, live: Option<&Value>, table: &str, pk: &str, sk: &str) -> Result<()> {
    let ok = match c {
        Condition::None => true,
        Condition::NotExists => live.is_none(),
        Condition::Exists => live.is_some(),
        Condition::Etag(e) => live.and_then(|l| l["_etag"].as_str()) == Some(e.as_str()),
    };
    if ok {
        Ok(())
    } else {
        Err(condition_error(c, table, pk, sk))
    }
}

/// A short random pause before retrying a contended patch.
async fn backoff(attempt: usize) {
    let mut b = [0u8; 2];
    let jitter = getrandom::getrandom(&mut b).map(|_| u64::from(u16::from_le_bytes(b))).unwrap_or(0);
    let cap = 5u64 << attempt.min(6); // up to 320 ms
    tokio::time::sleep(std::time::Duration::from_millis(5 + jitter % cap)).await;
}

fn contention(what: &str) -> Error {
    Error::unavailable(format!("{what}: the document kept changing; giving up after {RACE_RETRIES} attempts"))
}

/// The SQL filter for a sort key condition on `field`, with its parameters.
fn sort_filter(field: &str, cond: &SortKey, params: &mut Vec<(&'static str, Value)>) -> String {
    let mut p = |name: &'static str, v: &str| params.push((name, Value::String(v.to_owned())));
    match cond {
        SortKey::Eq(s) => {
            p("@s1", s);
            format!("{field} = @s1")
        }
        SortKey::Lt(s) => {
            p("@s1", s);
            format!("{field} < @s1")
        }
        SortKey::Le(s) => {
            p("@s1", s);
            format!("{field} <= @s1")
        }
        SortKey::Gt(s) => {
            p("@s1", s);
            format!("{field} > @s1")
        }
        SortKey::Ge(s) => {
            p("@s1", s);
            format!("{field} >= @s1")
        }
        SortKey::Between(a, b) => {
            p("@s1", a);
            p("@s2", b);
            format!("{field} >= @s1 AND {field} <= @s2")
        }
        SortKey::BeginsWith(prefix) => {
            p("@s1", prefix);
            format!("STARTSWITH({field}, @s1)")
        }
    }
}

/// `c.body["<field>"]`; a JSON string literal is a valid Cosmos SQL string literal.
fn body_field(field: &str) -> String {
    format!("c.body[{}]", Value::String(field.to_owned()))
}

/// Whether Cosmos DB string comparison (ordinal) orders `s` against any other string the way
/// UTF-8 bytes do. UTF-16 and UTF-8 orders only disagree where a character in U+E000..U+FFFF
/// meets a supplementary one, so a literal without either at a differing position is safe.
fn ordinal_safe(s: &str) -> bool {
    s.chars().all(|c| (c as u32) < 0xE000)
}

/// A [`FieldTest`] as a Cosmos SQL predicate that is always `true` or `false` (never
/// undefined), with the contract's semantics: comparisons with a missing field are false, and
/// ordering compares only number with number and string with string. `None` when the test
/// can't be expressed exactly (equality on arrays and objects, some non-BMP string orderings).
fn condition_sql(field: &str, test: &FieldTest) -> Option<String> {
    let f = body_field(field);
    let typed = |v: &Value| -> Option<&'static str> {
        match v {
            Value::Bool(_) => Some("IS_BOOL"),
            Value::Number(_) => Some("IS_NUMBER"),
            Value::String(_) => Some("IS_STRING"),
            _ => None,
        }
    };
    let ordering = |op: &str, v: &Value| -> Option<String> {
        match v {
            Value::Number(_) => Some(format!("(IS_NUMBER({f}) AND {f} {op} {v})")),
            Value::String(s) if ordinal_safe(s) => Some(format!("(IS_STRING({f}) AND {f} {op} {v})")),
            Value::String(_) => None,
            _ => Some("false".to_owned()),
        }
    };
    Some(match test {
        FieldTest::Exists => format!("IS_DEFINED({f})"),
        FieldTest::Missing => format!("NOT IS_DEFINED({f})"),
        FieldTest::Invalid(_) => "false".to_owned(),
        FieldTest::Eq(Value::Null) => format!("IS_NULL({f})"),
        FieldTest::Ne(Value::Null) => format!("(IS_DEFINED({f}) AND NOT IS_NULL({f}))"),
        FieldTest::Eq(v) => format!("({}({f}) AND {f} = {v})", typed(v)?),
        FieldTest::Ne(v) => format!("(IS_DEFINED({f}) AND (NOT {}({f}) OR {f} != {v}))", typed(v)?),
        FieldTest::Lt(v) => ordering("<", v)?,
        FieldTest::Le(v) => ordering("<=", v)?,
        FieldTest::Gt(v) => ordering(">", v)?,
        FieldTest::Ge(v) => ordering(">=", v)?,
    })
}

/// The parts of a patch that don't change between attempts, when Cosmos DB can run it as a
/// partial document update.
struct NativePatch {
    /// Conditions, integer guards and the size guard, ANDed (liveness and HLC are per attempt).
    guards: Vec<String>,
    /// `set` and `incr` operations on `/body/<field>`.
    operations: Vec<Value>,
}

/// Plans a patch as a partial document update, or `None` when only the read-and-replace path
/// can run it exactly: field names a JSON pointer would need escaping for (`~`, `/`), a field
/// changed twice, conditions SQL can't express exactly, or a document too close to the limit.
fn native_patch(op: &PatchOp) -> Option<NativePatch> {
    let fields: Vec<&str> = op.set.iter().map(|(f, _)| f.as_str()).chain(op.add.iter().map(|(f, _)| f.as_str())).collect();
    let pointer_safe = |f: &str| !f.is_empty() && !f.contains(['~', '/']);
    if !fields.iter().all(|f| pointer_safe(f)) || fields.iter().enumerate().any(|(i, f)| fields[..i].contains(f)) {
        return None;
    }
    let mut guards = Vec::new();
    for c in &op.conditions {
        guards.push(condition_sql(&c.field, &c.test)?);
    }
    // `incr` would also add to floats and fail on null: allow only integers (or nothing) that
    // can't overflow; anything else fails the condition and gets the exact treatment
    for (field, n) in &op.add {
        let f = body_field(field);
        let bound = if *n >= 0 { format!("{f} <= {}", i64::MAX - n) } else { format!("{f} >= {}", i64::MIN - n) };
        guards.push(format!("(NOT IS_DEFINED({f}) OR (IS_INTEGER({f}) AND {bound}))"));
    }
    // the patched document must stay within MAX_DOC_BYTES; Cosmos SQL measures characters,
    // and UTF-8 needs at most 3 bytes per UTF-16 code unit, so this bound is conservative
    // (larger documents take the exact path)
    let growth: usize = op.set.iter().map(|(f, v)| Value::String(f.clone()).to_string().len() + v.to_string().len() + 2).sum::<usize>()
        + op.add.iter().map(|(f, _)| Value::String(f.clone()).to_string().len() + 22).sum::<usize>();
    let budget = MAX_DOC_BYTES.checked_sub(op.pk.len() + op.sk.len() + growth)?;
    guards.push(format!("3 * LENGTH(ToString(c.body)) <= {budget}"));
    let mut operations: Vec<Value> =
        op.set.iter().map(|(f, v)| json!({ "op": "set", "path": format!("/body/{f}"), "value": v })).collect();
    operations.extend(op.add.iter().map(|(f, n)| json!({ "op": "incr", "path": format!("/body/{f}"), "value": n })));
    Some(NativePatch { guards, operations })
}

/// Documents in Cosmos DB (see the module documentation for the layout).
pub struct CosmosDocStore {
    cosmos: Arc<Cosmos>,
    bindings: Arc<Bindings>,
    hlc: Mutex<Hlc>,
}

impl CosmosDocStore {
    pub fn new(cosmos: Arc<Cosmos>, bindings: Arc<Bindings>) -> Self {
        CosmosDocStore { cosmos, bindings, hlc: Mutex::new(Hlc::default()) }
    }

    fn db(&self) -> &str {
        &self.bindings.cosmos_database
    }

    /// Moves the clock past a stored version, so the next version is newer.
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
        Meta { etag: String::new(), version: hlc, origin: self.bindings.region.clone(), updated_at: now, deleted, trace: trace.clone() }
    }

    fn item_for(&self, op: &WriteOp, meta: &Meta, now: Timestamp) -> Result<Value> {
        match &op.kind {
            WriteKind::Put(body) => build_item(&op.pk, &op.sk, Some(body), meta, &op.indexes, op.expires_at, now),
            WriteKind::Delete => build_item(&op.pk, &op.sk, None, meta, &[], Some(now + TOMBSTONE_TTL), now),
            WriteKind::Patch { .. } => Err(Error::internal("a patch has to be resolved first")),
        }
    }

    /// Creates the item, or replaces `existing` if its etag is unchanged. `Ok(None)` on a race.
    async fn put_over(&self, coll: &str, pk: &str, existing: Option<&Value>, item: &Value) -> Result<Option<String>> {
        let res = match existing.and_then(|e| e["_etag"].as_str()) {
            Some(etag) => self.cosmos.replace(self.db(), coll, pk, string(item, "id")?, etag, item).await?,
            None => self.cosmos.create(self.db(), coll, pk, item, false).await?,
        };
        Ok(match res {
            Written::Ok(v) => Some(v["_etag"].as_str().unwrap_or_default().to_owned()),
            Written::Conflict | Written::Changed | Written::Missing => None,
        })
    }

    async fn query_partition(&self, coll: &str, q: &QueryRequest, limit: usize, now: Timestamp) -> Result<Vec<Value>> {
        let mut params: Vec<(&'static str, Value)> = vec![("@pk", json!(q.pk)), ("@now", json!(now.as_millis()))];
        let mut filter = "c.pk = @pk AND c.del = false AND (NOT IS_DEFINED(c.exp) OR c.exp > @now)".to_owned();
        if let Some(s) = &q.sort {
            filter += &format!(" AND {}", sort_filter("c.sk", s, &mut params));
        }
        if let Some(c) = &q.cursor {
            params.push(("@after", json!(decode_cursor(c)?)));
            filter += if q.descending { " AND c.sk < @after" } else { " AND c.sk > @after" };
        }
        let dir = if q.descending { "DESC" } else { "ASC" };
        let sql = format!("SELECT TOP {} * FROM c WHERE {filter} ORDER BY c.sk {dir}", limit + 1);
        self.cosmos.query_all(self.db(), coll, &Scope::Partition(&q.pk), &sql, &params).await
    }

    /// Index queries span partitions: each partition key range is queried in order and the
    /// results merged on the unique order key, so pages are stable.
    async fn query_index(&self, coll: &str, index: &str, q: &QueryRequest, limit: usize, now: Timestamp) -> Result<Vec<Value>> {
        let f = index_field(index)?;
        let mut params: Vec<(&'static str, Value)> = vec![("@ipk", json!(q.pk)), ("@now", json!(now.as_millis()))];
        let mut filter = format!("{f}.pk = @ipk AND c.del = false AND (NOT IS_DEFINED(c.exp) OR c.exp > @now)");
        if let Some(s) = &q.sort {
            filter += &format!(" AND {}", sort_filter(&format!("{f}.sk"), s, &mut params));
        }
        if let Some(c) = &q.cursor {
            params.push(("@after", json!(decode_cursor(c)?)));
            filter += &format!(" AND {f}.o {} @after", if q.descending { "<" } else { ">" });
        }
        let dir = if q.descending { "DESC" } else { "ASC" };
        let sql = format!("SELECT TOP {} * FROM c WHERE {filter} ORDER BY {f}.o {dir}", limit + 1);
        let ranges = self.cosmos.ranges(self.db(), coll).await?;
        let scopes: Vec<Scope<'_>> = ranges.iter().map(|r| Scope::Range(r)).collect();
        let pages =
            futures::future::try_join_all(scopes.iter().map(|s| self.cosmos.query_all(self.db(), coll, s, &sql, &params))).await?;
        let key = |v: &Value| v["ix"][index]["o"].as_str().unwrap_or_default().to_owned();
        let mut all: Vec<Value> = pages.into_iter().flatten().collect();
        all.sort_by_key(key);
        if q.descending {
            all.reverse();
        }
        Ok(all)
    }
}

#[async_trait]
impl DocStore for CosmosDocStore {
    /// A partial document update when the patch can be expressed as one (see
    /// `native_patch`): `set`/`incr` operations on the body plus one `set` of the metadata,
    /// under a condition that checks liveness, the patch conditions, that added fields hold
    /// integers, the size limit, and that the stored HLC version is older than the new one (so
    /// versions never go backwards when concurrent patches arrive out of order).
    ///
    /// When that condition fails, the item is read to find out why: no live document ->
    /// `NotFound`; the reference evaluator ([`PatchOp::apply`]) decides `PreconditionFailed`,
    /// `Invalid` and the size limit exactly. If the patch does apply, it lost an HLC race (the
    /// partial update is retried with the clock moved past the stored version) or the native
    /// guards were stricter than the contract (a `null` counter, a large document): then the
    /// patched item replaces the one read, under its etag. Patches that can't be expressed
    /// natively always take that read-and-replace path.
    ///
    /// The expiry (`exp`) is untouched, so the document still disappears on time; Cosmos DB's
    /// `ttl` counts from the last write, so a partial update postpones the physical deletion of
    /// an expiring document by the time since its previous write.
    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        let coll = self.bindings.container(&op.table)?.to_owned();
        let id = doc_id(&op.sk);
        let what = format!("{} {}/{}", op.table, op.pk, op.sk);
        let native = native_patch(&op);
        for attempt in 0..PATCH_RETRIES {
            if attempt > 2 {
                backoff(attempt).await;
            }
            let mut tried = None;
            if let Some(plan) = &native {
                let now = now();
                let meta = self.next_meta(now, false, &op.trace);
                let (ms, c) = (meta.version.millis, meta.version.counter);
                let mut condition = format!(
                    "FROM c WHERE c.del = false AND (NOT IS_DEFINED(c.exp) OR c.exp > {}) AND (NOT IS_DEFINED(c.m) OR c.m.ms < {ms} OR (c.m.ms = {ms} AND c.m.c < {c}))",
                    now.as_millis()
                );
                for g in &plan.guards {
                    condition += " AND ";
                    condition += g;
                }
                let mut operations = plan.operations.clone();
                operations.push(json!({ "op": "set", "path": "/m", "value": meta_field(&meta) }));
                match self.cosmos.patch(self.db(), &coll, &op.pk, &id, &condition, &operations).await? {
                    Written::Ok(item) => return doc_from_item(&item),
                    Written::Missing => return Err(Error::not_found(format!("{what} not found"))),
                    Written::Changed | Written::Conflict => tried = Some(meta.version),
                }
            }
            // read and decide exactly
            let now = now();
            let item = match self.cosmos.read(self.db(), &coll, &op.pk, &id).await? {
                Some(item) if is_live(&item, now) => item,
                _ => return Err(Error::not_found(format!("{what} not found"))),
            };
            let current = meta_of(&item)?;
            self.observe(current.version);
            let body = item.get("body").cloned().unwrap_or_else(|| json!({}));
            let patched = op.apply(&body)?;
            let size = serde_json::to_vec(&patched)?.len() + op.pk.len() + op.sk.len();
            if size > MAX_DOC_BYTES {
                return Err(Error::limit_exceeded(format!(
                    "{}: patched document is {size} bytes, the portable limit is {MAX_DOC_BYTES}",
                    op.table
                )));
            }
            let null_counter = op.add.iter().any(|(f, _)| body.get(f).is_some_and(Value::is_null));
            if tried.is_some_and(|v| current.version >= v) && !null_counter {
                continue; // lost an HLC race (or the document changed): try the partial update again
            }
            let meta = self.next_meta(now, false, &op.trace);
            let new_item = build_item(&op.pk, &op.sk, Some(&patched), &meta, &index_keys(&item), expires_at(&item), now)?;
            if let Some(etag) = self.put_over(&coll, &op.pk, Some(&item), &new_item).await? {
                return Ok(StoredDoc { pk: op.pk, sk: op.sk, body: Some(patched), meta: Meta { etag, ..meta } });
            }
        }
        Err(Error::unavailable(format!("{what}: the document kept changing; giving up after {PATCH_RETRIES} attempts")))
    }

    /// Concurrent point reads (the Cosmos DB REST API has no multi-item read across
    /// partitions), in key order, filtered exactly like `get`.
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        use futures::stream::{self, StreamExt, TryStreamExt};
        let reads: Vec<_> = keys.iter().map(|(pk, sk)| self.get(table, pk, sk)).collect();
        stream::iter(reads).buffered(GET_MANY_CONCURRENCY).try_collect().await
    }
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        let coll = self.bindings.container(table)?;
        match self.cosmos.read(self.db(), coll, pk, &doc_id(sk)).await? {
            Some(item) if is_live(&item, now()) => Ok(Some(doc_from_item(&item)?)),
            _ => Ok(None),
        }
    }

    async fn write(&self, op: WriteOp) -> Result<Meta> {
        let coll = self.bindings.container(&op.table)?.to_owned();
        let deleting = matches!(op.kind, WriteKind::Delete);
        // Every write reads first, even an unconditional put: the new version must be newer than
        // the stored one (written by another instance, or replicated from a region whose clock
        // is ahead), and the replace under the read etag keeps it so. A blind upsert could store
        // an older version over a newer one, and last-writer-wins replication would diverge.
        let id = doc_id(&op.sk);
        for attempt in 0..RACE_RETRIES {
            if attempt > 0 {
                backoff(attempt).await; // lost a race with a concurrent write
            }
            let now = now();
            let existing = self.cosmos.read(self.db(), &coll, &op.pk, &id).await?;
            let live = existing.as_ref().filter(|e| is_live(e, now));
            check(&op.condition, live, &op.table, &op.pk, &op.sk)?;
            if deleting && live.is_none() {
                return Ok(self.next_meta(now, true, &op.trace)); // nothing to delete
            }
            if let Some(e) = &existing {
                self.observe(meta_of(e)?.version);
            }
            let mut meta = self.next_meta(now, deleting, &op.trace);
            let item = self.item_for(&op, &meta, now)?;
            if let Some(etag) = self.put_over(&coll, &op.pk, existing.as_ref(), &item).await? {
                meta.etag = etag;
                return Ok(meta);
            }
        }
        Err(contention(&format!("{} {}/{}", op.table, op.pk, op.sk)))
    }

    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        let Some(first) = ops.first() else { return Ok(Vec::new()) };
        if ops.iter().any(|o| o.table != first.table || o.pk != first.pk) {
            return Err(Error::invalid("a batch must stay within one partition of one table"));
        }
        let ids: Vec<String> = ops.iter().map(|o| doc_id(&o.sk)).collect();
        if ids.iter().enumerate().any(|(i, id)| ids[..i].contains(id)) {
            return Err(Error::invalid("a batch may write each document only once"));
        }
        let (table, pk) = (first.table.clone(), first.pk.clone());
        let coll = self.bindings.container(&table)?.to_owned();
        for attempt in 0..RACE_RETRIES {
            if attempt > 0 {
                backoff(attempt).await; // lost a race with a concurrent write
            }
            let now = now();
            let existing = self
                .cosmos
                .query_all(
                    self.db(),
                    &coll,
                    &Scope::Partition(&pk),
                    "SELECT * FROM c WHERE c.pk = @pk AND ARRAY_CONTAINS(@ids, c.id)",
                    &[("@pk", json!(pk)), ("@ids", json!(ids))],
                )
                .await?;
            let mut metas = Vec::with_capacity(ops.len());
            let mut requests = Vec::new();
            let mut positions = Vec::new(); // request index → op index
            let mut size = BatchSize::default();
            for (i, op) in ops.iter().enumerate() {
                let current = existing.iter().find(|e| e["id"].as_str() == Some(ids[i].as_str()));
                let live = current.filter(|e| is_live(e, now));
                check(&op.condition, live, &op.table, &op.pk, &op.sk)?;
                let deleting = matches!(op.kind, WriteKind::Delete);
                if let Some(e) = current {
                    self.observe(meta_of(e)?.version); // see `write`
                }
                let meta = self.next_meta(now, deleting, &op.trace);
                if deleting && live.is_none() {
                    metas.push(meta); // nothing to delete
                    continue;
                }
                let live = live.filter(|_| matches!(op.kind, WriteKind::Patch { .. }));
                let live = live.map(|e| Live { body: e.get("body").cloned().unwrap_or_else(|| json!({})), indexes: index_keys(e), expires_at: expires_at(e) });
                let op = op.resolve(live)?;
                size.add(&op)?;
                let item = self.item_for(&op, &meta, now)?;
                requests.push(match current.and_then(|c| c["_etag"].as_str()) {
                    Some(etag) => json!({ "operationType": "Replace", "id": ids[i], "ifMatch": etag, "resourceBody": item }),
                    None => json!({ "operationType": "Create", "resourceBody": item }),
                });
                positions.push(i);
                metas.push(meta);
            }
            if requests.is_empty() {
                return Ok(metas);
            }
            let results = self.cosmos.batch(self.db(), &coll, &pk, &requests).await?;
            let codes: Vec<i64> = results.iter().map(|r| r["statusCode"].as_i64().unwrap_or(0)).collect();
            if codes.len() == requests.len() && codes.iter().all(|c| (200..300).contains(c)) {
                for (r, &i) in results.iter().zip(&positions) {
                    metas[i].etag = r["eTag"].as_str().unwrap_or_default().to_owned();
                }
                return Ok(metas);
            }
            match codes.iter().copied().find(|c| !(200..300).contains(c) && *c != 424) {
                Some(409 | 412 | 404) => continue, // changed since it was read: check again
                Some(c) => return Err(Error::unavailable(format!("Cosmos DB batch failed with status {c}"))),
                None => return Err(Error::unavailable("Cosmos DB batch failed")),
            }
        }
        Err(contention(&format!("batch on {table} {pk}")))
    }

    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        let now = now();
        let coll = self.bindings.container(&q.table)?.to_owned();
        let limit = q.limit.max(1);
        let (mut found, cursor_of): (Vec<Value>, Box<dyn Fn(&Value) -> String>) = match &q.index {
            None => (
                self.query_partition(&coll, &q, limit, now).await?,
                Box::new(|v: &Value| v["sk"].as_str().unwrap_or_default().to_owned()),
            ),
            Some(ix) => {
                let ix2 = ix.clone();
                (
                    self.query_index(&coll, ix, &q, limit, now).await?,
                    Box::new(move |v: &Value| v["ix"][&ix2]["o"].as_str().unwrap_or_default().to_owned()),
                )
            }
        };
        let more = found.len() > limit;
        found.truncate(limit);
        let cursor = if more { found.last().map(|v| encode_cursor(&cursor_of(v))) } else { None };
        let items = found.iter().map(doc_from_item).collect::<Result<Vec<_>>>()?;
        Ok(QueryPage { items, cursor })
    }

    /// One partition key range after the other, each with Cosmos DB's own continuation. After a split the range of
    /// a cursor is gone, and the scan has to start again.
    async fn scan(&self, req: ScanRequest) -> Result<ScanPage> {
        let coll = self.bindings.container(&req.table)?.to_owned();
        let bad = || Error::invalid("malformed cursor");
        let at: Option<(String, Option<String>)> = match &req.cursor {
            None => None,
            Some(c) => {
                let v: Value = unhex(c).and_then(|b| serde_json::from_slice(&b).ok()).ok_or_else(bad)?;
                let range = v["range"].as_str().ok_or_else(bad)?.to_owned();
                Some((range, v["next"].as_str().map(str::to_owned)))
            }
        };
        let mut ranges = self.cosmos.ranges(self.db(), &coll).await?;
        ranges.sort_by_key(|r| (r.len(), r.clone()));
        let (i, continuation) = match at {
            None => (0, None),
            Some((range, next)) => {
                let i = ranges.iter().position(|r| *r == range).ok_or_else(|| {
                    Error::invalid(format!("{}: the table was split into other partitions since this cursor; start again", req.table))
                })?;
                (i, next)
            }
        };
        let Some(range) = ranges.get(i) else { return Ok(ScanPage { items: Vec::new(), cursor: None }) };
        let limit = req.limit.clamp(1, rondine::limits::MAX_QUERY_LIMIT);
        let (found, next) = self
            .cosmos
            .query_page_of(
                self.db(),
                &coll,
                &Scope::Range(range),
                "SELECT * FROM c WHERE NOT IS_DEFINED(c.exp) OR c.exp > @now",
                &[("@now", json!(now().as_millis()))],
                continuation.as_deref(),
                limit,
            )
            .await?;
        let cursor = match next.filter(|n| !n.is_empty()) {
            Some(next) => Some(json!({ "range": range, "next": next })),
            None => ranges.get(i + 1).map(|r| json!({ "range": r })),
        };
        let items = found.iter().map(doc_from_item).collect::<Result<Vec<_>>>()?;
        Ok(ScanPage { items, cursor: cursor.map(|c| hex(c.to_string().as_bytes())) })
    }

    async fn apply_replicated(&self, w: ReplicatedWrite) -> Result<bool> {
        {
            let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
            *h = h.observe(w.meta.version);
        }
        let coll = self.bindings.container(&w.table)?.to_owned();
        let deleting = w.body.is_none() || w.meta.deleted;
        let mut meta = w.meta.clone();
        meta.deleted = deleting;
        let id = doc_id(&w.sk);
        for _ in 0..RACE_RETRIES {
            let now = now();
            let existing = self.cosmos.read(self.db(), &coll, &w.pk, &id).await?;
            if let Some(e) = &existing {
                if !meta.wins_over(&meta_of(e)?) {
                    return Ok(false);
                }
            }
            let item = if deleting {
                build_item(&w.pk, &w.sk, None, &meta, &[], Some(w.meta.updated_at + TOMBSTONE_TTL), now)?
            } else {
                build_item(&w.pk, &w.sk, w.body.as_ref(), &meta, &w.indexes, w.expires_at, now)?
            };
            if self.put_over(&coll, &w.pk, existing.as_ref(), &item).await?.is_some() {
                return Ok(true);
            }
        }
        Err(contention(&format!("replicated write to {} {}/{}", w.table, w.pk, w.sk)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever the keys look like, a batch that the portable limit allows fits into a request of 2 MiB.
    #[test]
    fn the_largest_batch_fits() {
        let trace = Some(format!("00-{}-{}-01", "a".repeat(32), "b".repeat(16)));
        for key in ["k".to_owned(), "k".repeat(1023), "\"".repeat(1023), "/".repeat(340), "é%".repeat(100)] {
            for indexes in [0, 1, 5] {
                for body in [json!({}), json!({ "text": "x".repeat(15_000) }), json!({ "text": "x".repeat(390_000) })] {
                    let index = |i| IndexKey { index: format!("by_{i}"), pk: key.clone(), sk: key.clone() };
                    let op = WriteOp {
                        table: "t".into(),
                        pk: key.clone(),
                        sk: key.clone(),
                        kind: WriteKind::Put(body),
                        condition: Condition::None,
                        indexes: (0..indexes).map(index).collect(),
                        expires_at: Some(now() + TOMBSTONE_TTL),
                        trace: trace.clone(),
                    };
                    let version = Hlc { millis: now().as_millis(), counter: u32::MAX };
                    let meta = Meta { etag: String::new(), version, origin: "a-long-region-name".into(), updated_at: now(), deleted: false, trace: trace.clone() };
                    let WriteKind::Put(body) = &op.kind else { unreachable!() };
                    let item = build_item(&op.pk, &op.sk, Some(body), &meta, &op.indexes, op.expires_at, now()).unwrap();
                    let etag = "\"0000d826-0000-0700-0000-6123456789ab\"";
                    let request = json!({ "operationType": "Replace", "id": doc_id(&op.sk), "ifMatch": etag, "resourceBody": item });
                    let one = serde_json::to_vec(&request).unwrap().len() + 1;
                    let mut size = BatchSize::default();
                    let n = (0..).take_while(|_| size.add(&op).is_ok()).count();
                    assert!(n > 0 && n * one + 2 <= 2 * 1024 * 1024, "{n} operations of {one} bytes, key {}…, {indexes} indexes", &key[..1]);
                }
            }
        }
    }

    #[test]
    fn ids_are_valid_and_distinct() {
        assert_eq!(doc_id(""), "k");
        assert_eq!(doc_id("a/b?c#d\\e%f"), "ka%2Fb%3Fc%23d%5Ce%25f");
        assert_ne!(doc_id("a/b"), doc_id("a%2Fb"));
        let long = doc_id(&"x".repeat(1023));
        assert!(long.starts_with('h') && long.len() == 65);
        assert_eq!(doc_id("é"), "ké");
    }

    #[test]
    fn roundtrip() {
        let body = json!({"id": "a", "n": 1.5, "nested": {"x": [true, null]}});
        let meta = Meta {
            etag: String::new(),
            version: Hlc { millis: 10, counter: 2 },
            origin: "azure-eu".into(),
            updated_at: Timestamp::from_millis(10),
            deleted: false,
            trace: Some("t".into()),
        };
        let ix = vec![IndexKey { index: "by_x".into(), pk: "p".into(), sk: "s".into() }];
        let mut item = build_item("pk1", "", Some(&body), &meta, &ix, Some(Timestamp::from_millis(5_500)), Timestamp::from_millis(1_000)).unwrap();
        assert_eq!(item["ttl"], 5);
        assert_eq!(item["ix"]["by_x"]["o"], "s\u{1}pk1\u{1}");
        item["_etag"] = json!("\"e1\"");
        let doc = doc_from_item(&item).unwrap();
        assert_eq!(doc.body, Some(body));
        assert_eq!(doc.sk, "");
        assert_eq!(doc.meta.etag, "\"e1\"");
        assert_eq!(doc.meta.version, meta.version);
        assert_eq!(index_keys(&item), ix);
        assert!(is_live(&item, Timestamp::from_millis(5_499)));
        assert!(!is_live(&item, Timestamp::from_millis(5_500)));
        assert!(index_field("x\"]; DROP").is_err());
    }

    #[test]
    fn legacy_metadata_layout() {
        let item = json!({"_etag": "e", "hlc_ms": 7, "hlc_c": 1, "origin": "o", "upd": 7, "del": false});
        let meta = meta_of(&item).unwrap();
        assert_eq!(meta.version, Hlc { millis: 7, counter: 1 });
        assert_eq!(meta.origin, "o");
    }

    #[test]
    fn patch_plans() {
        use rondine::store::FieldCondition;
        let op = |field: &str, test: FieldTest, set: Vec<(&str, Value)>, add: Vec<(&str, i64)>| PatchOp {
            table: "t".into(),
            pk: "p".into(),
            sk: "s".into(),
            conditions: vec![FieldCondition { field: field.into(), test }],
            set: set.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            add: add.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            trace: None,
        };
        let plan = native_patch(&op("color", FieldTest::Eq(json!("red")), vec![("note", json!("x"))], vec![("count", 5)])).unwrap();
        assert_eq!(plan.guards[0], r#"(IS_STRING(c.body["color"]) AND c.body["color"] = "red")"#);
        assert!(plan.guards[1].contains(r#"IS_INTEGER(c.body["count"]) AND c.body["count"] <= 9223372036854775802"#));
        assert!(plan.guards[2].starts_with("3 * LENGTH(ToString(c.body)) <= "));
        assert_eq!(plan.operations[1], json!({"op": "incr", "path": "/body/count", "value": 5}));
        assert_eq!(
            condition_sql("n", &FieldTest::Ne(json!(1))).unwrap(),
            r#"(IS_DEFINED(c.body["n"]) AND (NOT IS_NUMBER(c.body["n"]) OR c.body["n"] != 1))"#
        );
        assert_eq!(condition_sql("n", &FieldTest::Lt(json!(null))).unwrap(), "false");
        assert_eq!(condition_sql("q\"x", &FieldTest::Exists).unwrap(), r#"IS_DEFINED(c.body["q\"x"])"#);
        // only the read-and-replace path runs these exactly
        assert!(native_patch(&op("o", FieldTest::Eq(json!({"a": 1})), vec![], vec![("n", 1)])).is_none());
        assert!(native_patch(&op("s", FieldTest::Lt(json!("\u{f000}")), vec![], vec![("n", 1)])).is_none());
        assert!(native_patch(&op("n", FieldTest::Exists, vec![("a/b", json!(1))], vec![])).is_none());
        assert!(native_patch(&op("n", FieldTest::Exists, vec![("n", json!(1))], vec![("n", 1)])).is_none());
        assert!(native_patch(&op("n", FieldTest::Exists, vec![("big", json!("x".repeat(MAX_DOC_BYTES)))], vec![])).is_none());
    }

    #[test]
    fn conditions() {
        let live = json!({"_etag": "\"1\""});
        assert!(check(&Condition::NotExists, Some(&live), "t", "p", "s").unwrap_err().kind() == rondine::ErrorKind::Conflict);
        assert!(check(&Condition::Exists, None, "t", "p", "s").unwrap_err().kind() == rondine::ErrorKind::NotFound);
        assert!(check(&Condition::Etag("\"1\"".into()), Some(&live), "t", "p", "s").is_ok());
        assert!(check(&Condition::Etag("\"2\"".into()), Some(&live), "t", "p", "s").is_err());
        assert_eq!(decode_cursor(&encode_cursor("x\u{1}y")).unwrap(), "x\u{1}y");
    }
}
