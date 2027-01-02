//! Target-independent pieces of the runtime: the protocol between the Worker and the
//! partition Durable Objects, SQL fragments, cursors, versions and queue envelopes.
//! Everything here is plain Rust, so it is unit-tested natively.

use base64::Engine;
use rondine::entity::{IndexKey, Meta};
use rondine::store::{Condition, FieldCondition, FieldTest, PatchOp, ReplicatedWrite, StoredDoc};
use rondine::{Error, Result, SortKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;

// ------------------------------------------------------------------ documents

/// A stored document on the wire and in D1 (`StoredDoc` with serde).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireDoc {
    pub pk: String,
    pub sk: String,
    pub body: Option<Value>,
    pub meta: Meta,
}

impl From<WireDoc> for StoredDoc {
    fn from(d: WireDoc) -> Self {
        StoredDoc { pk: d.pk, sk: d.sk, body: d.body, meta: d.meta }
    }
}

impl From<&StoredDoc> for WireDoc {
    fn from(d: &StoredDoc) -> Self {
        WireDoc { pk: d.pk.clone(), sk: d.sk.clone(), body: d.body.clone(), meta: d.meta.clone() }
    }
}

/// Which object holds a partition: namespace, logical table and partition key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionId {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ns: String,
    pub table: String,
    pub pk: String,
}

impl PartitionId {
    pub fn new(ns: &str, table: &str, pk: &str) -> Self {
        PartitionId { ns: ns.to_owned(), table: table.to_owned(), pk: pk.to_owned() }
    }
    /// The Durable Object name: unambiguous for any key contents.
    pub fn object_name(&self) -> String {
        serde_json::to_string(&(&self.ns, &self.table, &self.pk)).expect("strings serialize")
    }
    /// Physical table name (namespace + logical), the key of index rows in D1.
    pub fn physical_table(&self) -> String {
        format!("{}{}", self.ns, self.table)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "c", content = "v", rename_all = "snake_case")]
pub enum WireCondition {
    None,
    NotExists,
    Exists,
    Etag(String),
}

impl From<&Condition> for WireCondition {
    fn from(c: &Condition) -> Self {
        match c {
            Condition::None => WireCondition::None,
            Condition::NotExists => WireCondition::NotExists,
            Condition::Exists => WireCondition::Exists,
            Condition::Etag(e) => WireCondition::Etag(e.clone()),
        }
    }
}

/// One write inside a partition. `put: None` deletes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireOp {
    pub sk: String,
    pub put: Option<Value>,
    pub condition: WireCondition,
    #[serde(default)]
    pub indexes: Vec<IndexKey>,
    pub expires_at: Option<i64>,
    #[serde(default)]
    pub trace: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "k", content = "v", rename_all = "snake_case")]
pub enum WireSort {
    Eq(String),
    Lt(String),
    Le(String),
    Gt(String),
    Ge(String),
    Between(String, String),
    BeginsWith(String),
}

impl From<&SortKey> for WireSort {
    fn from(s: &SortKey) -> Self {
        match s {
            SortKey::Eq(v) => WireSort::Eq(v.clone()),
            SortKey::Lt(v) => WireSort::Lt(v.clone()),
            SortKey::Le(v) => WireSort::Le(v.clone()),
            SortKey::Gt(v) => WireSort::Gt(v.clone()),
            SortKey::Ge(v) => WireSort::Ge(v.clone()),
            SortKey::Between(a, b) => WireSort::Between(a.clone(), b.clone()),
            SortKey::BeginsWith(p) => WireSort::BeginsWith(p.clone()),
        }
    }
}

/// A patch condition on the wire (`FieldTest` with serde).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", content = "v", rename_all = "snake_case")]
pub enum WireTest {
    Eq(Value),
    Ne(Value),
    Lt(Value),
    Le(Value),
    Gt(Value),
    Ge(Value),
    Exists,
    Missing,
    Invalid(String),
}

/// A [`PatchOp`] without its table and partition key (the partition id carries them).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WirePatch {
    pub sk: String,
    #[serde(default)]
    pub conditions: Vec<(String, WireTest)>,
    #[serde(default)]
    pub set: Vec<(String, Value)>,
    #[serde(default)]
    pub add: Vec<(String, i64)>,
    #[serde(default)]
    pub trace: Option<String>,
}

impl From<&PatchOp> for WirePatch {
    fn from(op: &PatchOp) -> Self {
        let test = |t: &FieldTest| match t {
            FieldTest::Eq(v) => WireTest::Eq(v.clone()),
            FieldTest::Ne(v) => WireTest::Ne(v.clone()),
            FieldTest::Lt(v) => WireTest::Lt(v.clone()),
            FieldTest::Le(v) => WireTest::Le(v.clone()),
            FieldTest::Gt(v) => WireTest::Gt(v.clone()),
            FieldTest::Ge(v) => WireTest::Ge(v.clone()),
            FieldTest::Exists => WireTest::Exists,
            FieldTest::Missing => WireTest::Missing,
            FieldTest::Invalid(m) => WireTest::Invalid(m.clone()),
        };
        WirePatch {
            sk: op.sk.clone(),
            conditions: op.conditions.iter().map(|c| (c.field.clone(), test(&c.test))).collect(),
            set: op.set.clone(),
            add: op.add.clone(),
            trace: op.trace.clone(),
        }
    }
}

impl WirePatch {
    /// The core's `PatchOp` again, for its reference evaluator.
    pub fn to_op(&self, id: &PartitionId) -> PatchOp {
        let test = |t: &WireTest| match t {
            WireTest::Eq(v) => FieldTest::Eq(v.clone()),
            WireTest::Ne(v) => FieldTest::Ne(v.clone()),
            WireTest::Lt(v) => FieldTest::Lt(v.clone()),
            WireTest::Le(v) => FieldTest::Le(v.clone()),
            WireTest::Gt(v) => FieldTest::Gt(v.clone()),
            WireTest::Ge(v) => FieldTest::Ge(v.clone()),
            WireTest::Exists => FieldTest::Exists,
            WireTest::Missing => FieldTest::Missing,
            WireTest::Invalid(m) => FieldTest::Invalid(m.clone()),
        };
        PatchOp {
            table: id.table.clone(),
            pk: id.pk.clone(),
            sk: self.sk.clone(),
            conditions: self.conditions.iter().map(|(f, t)| FieldCondition { field: f.clone(), test: test(t) }).collect(),
            set: self.set.clone(),
            add: self.add.clone(),
            trace: self.trace.clone(),
        }
    }
}

/// One write of a batch that also has patches.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireChange {
    Write(WireOp),
    Patch { patch: WirePatch, or_insert: Option<WireOp> },
}

/// A request from the Worker to a partition object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PartitionRequest {
    Get { id: PartitionId, sk: String },
    /// Several documents of the partition, in order.
    GetMany { id: PartitionId, sks: Vec<String> },
    /// A server-side update of one live document, with its outbox entry.
    Patch { id: PartitionId, feeds: bool, patch: WirePatch },
    /// One write or an atomic batch.
    Write { id: PartitionId, feeds: bool, ops: Vec<WireOp> },
    /// An atomic batch with patches. Not part of `Write`: while a new version of the app rolls out, an object
    /// that still runs the old one has to refuse a patch, and not take it for something else.
    Change { id: PartitionId, feeds: bool, ops: Vec<WireChange> },
    Query { id: PartitionId, sort: Option<WireSort>, desc: bool, limit: usize, cursor: Option<String> },
    Replicate { id: PartitionId, feeds: bool, write: ReplicatedWrite },
    /// Takes the change-feed lease and returns the oldest pending changes.
    Lease { id: PartitionId, holder: String, max: usize },
    /// Removes delivered changes up to `upto` (inclusive) and extends the lease.
    Ack { id: PartitionId, holder: String, upto: i64 },
    Release { id: PartitionId, holder: String },
    /// Number of undelivered changes (tests and monitoring).
    Pending { id: PartitionId },
}

impl PartitionRequest {
    pub fn only_reads(&self) -> bool {
        use PartitionRequest::*;
        matches!(self, Get { .. } | GetMany { .. } | Query { .. } | Pending { .. })
    }

    pub fn id(&self) -> &PartitionId {
        match self {
            PartitionRequest::Get { id, .. }
            | PartitionRequest::GetMany { id, .. }
            | PartitionRequest::Patch { id, .. }
            | PartitionRequest::Write { id, .. }
            | PartitionRequest::Change { id, .. }
            | PartitionRequest::Query { id, .. }
            | PartitionRequest::Replicate { id, .. }
            | PartitionRequest::Lease { id, .. }
            | PartitionRequest::Ack { id, .. }
            | PartitionRequest::Release { id, .. }
            | PartitionRequest::Pending { id } => id,
        }
    }
}

/// A change waiting in a partition's outbox.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutboxEntry {
    pub seq: i64,
    pub doc: WireDoc,
}

/// Responses carry either a value or a portable error.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionResponse {
    Doc(Option<WireDoc>),
    Docs(Vec<Option<WireDoc>>),
    Metas(Vec<Meta>),
    Page { items: Vec<WireDoc>, cursor: Option<String> },
    Applied(bool),
    Leased { entries: Vec<OutboxEntry>, busy: bool },
    Count(u64),
    Done,
    Error { kind: String, message: String },
}

impl PartitionResponse {
    pub fn error(e: &Error) -> Self {
        PartitionResponse::Error { kind: format!("{:?}", e.kind()), message: e.message().to_owned() }
    }

    /// The error inside, rebuilt with its portable kind.
    pub fn into_result(self) -> Result<PartitionResponse> {
        match self {
            PartitionResponse::Error { kind, message } => Err(Error::new(error_kind(&kind), message)),
            other => Ok(other),
        }
    }
}

pub fn error_kind(s: &str) -> rondine::ErrorKind {
    use rondine::ErrorKind::*;
    match s {
        "NotFound" => NotFound,
        "Conflict" => Conflict,
        "PreconditionFailed" => PreconditionFailed,
        "Invalid" => Invalid,
        "LimitExceeded" => LimitExceeded,
        "Unavailable" => Unavailable,
        _ => Internal,
    }
}

pub fn unexpected(what: &str) -> Error {
    Error::internal(format!("partition object: unexpected response to {what}"))
}

// ----------------------------------------------------------------------- SQL

/// A bound SQL parameter.
#[derive(Debug, Clone, PartialEq)]
pub enum Param {
    Text(String),
    Int(i64),
    Null,
}

impl From<&str> for Param {
    fn from(s: &str) -> Self {
        Param::Text(s.to_owned())
    }
}
impl From<String> for Param {
    fn from(s: String) -> Self {
        Param::Text(s)
    }
}
impl From<i64> for Param {
    fn from(v: i64) -> Self {
        Param::Int(v)
    }
}
impl From<Option<i64>> for Param {
    fn from(v: Option<i64>) -> Self {
        v.map_or(Param::Null, Param::Int)
    }
}

/// `col <op> ?` for a sort-key condition. SQLite compares TEXT with memcmp on UTF-8, which
/// is the order of rondine key parts.
pub fn sort_sql(col: &str, cond: &WireSort, params: &mut Vec<Param>) -> String {
    let mut one = |op: &str, v: &str| {
        params.push(v.into());
        format!("{col} {op} ?")
    };
    match cond {
        WireSort::Eq(v) => one("=", v),
        WireSort::Lt(v) => one("<", v),
        WireSort::Le(v) => one("<=", v),
        WireSort::Gt(v) => one(">", v),
        WireSort::Ge(v) => one(">=", v),
        WireSort::Between(a, b) => {
            params.push(a.as_str().into());
            params.push(b.as_str().into());
            format!("{col} >= ? AND {col} <= ?")
        }
        WireSort::BeginsWith(p) => {
            params.push(p.as_str().into());
            params.push(p.as_str().into());
            params.push(p.as_str().into());
            // the range bound lets SQLite use the index; substr checks the prefix exactly
            format!("{col} >= ? AND substr({col}, 1, length(?)) = ?")
        }
    }
}

/// Opaque cursor over a list of strings (the sort position of the last item returned).
pub fn encode_cursor(parts: &[&str]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(parts).expect("strings serialize"))
}

pub fn decode_cursor(c: &str, n: usize) -> Result<Vec<String>> {
    let bad = || Error::invalid("malformed cursor");
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(c).map_err(|_| bad())?;
    let parts: Vec<String> = serde_json::from_slice(&bytes).map_err(|_| bad())?;
    if parts.len() != n {
        return Err(bad());
    }
    Ok(parts)
}

/// A version as a string whose byte order is the last-writer-wins order of
/// `(version, origin)`: fixed-width hex HLC, then the origin.
pub fn version_key(meta: &Meta) -> String {
    format!("{:016x}{:08x}{}", meta.version.millis.max(0) as u64, meta.version.counter, meta.origin)
}

/// The D1 schema of secondary indexes. One row per (table, index, document); rows of
/// removed entries stay as `live = 0` with their version, so an older update that arrives
/// late cannot resurrect them.
pub const INDEX_SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS rn_index (\
       tbl TEXT NOT NULL, idx TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL, \
       ipk TEXT NOT NULL, isk TEXT NOT NULL, ver TEXT NOT NULL, live INTEGER NOT NULL, \
       exp INTEGER, doc TEXT, PRIMARY KEY (tbl, idx, pk, sk))",
    "CREATE INDEX IF NOT EXISTS rn_index_query ON rn_index (tbl, idx, ipk, isk, pk, sk)",
];

/// Tickets that let the `rondine` command operate the app (see [`rondine::operate`]). Only the command
/// creates this table.
pub const OPERATE_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS rn_operate (hash TEXT PRIMARY KEY, until INTEGER NOT NULL)";

/// One statement for D1.
#[derive(Debug, Clone, PartialEq)]
pub struct Stmt {
    pub sql: String,
    pub params: Vec<Param>,
}

/// What a document version means for the index: its entries (empty for a tombstone or a
/// purge) and the version that guards against stale updates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndexUpdate {
    pub tbl: String,
    pub pk: String,
    pub sk: String,
    pub ver: String,
    pub entries: Vec<IndexKey>,
    pub exp: Option<i64>,
    /// The document as index queries return it; `None` when `entries` is empty.
    pub doc: Option<WireDoc>,
    /// Remove the rows for good (the document's tombstone was purged).
    #[serde(default)]
    pub purge: bool,
}

/// The D1 statements of an index update, applied as one batch (a transaction).
pub fn index_statements(u: &IndexUpdate) -> Vec<Stmt> {
    if u.purge {
        return vec![Stmt {
            sql: "DELETE FROM rn_index WHERE tbl = ? AND pk = ? AND sk = ? AND ver <= ?".into(),
            params: vec![u.tbl.as_str().into(), u.pk.as_str().into(), u.sk.as_str().into(), u.ver.as_str().into()],
        }];
    }
    let doc = u.doc.as_ref().map(|d| serde_json::to_string(d).expect("doc serializes"));
    let mut out: Vec<Stmt> = u
        .entries
        .iter()
        .map(|e| Stmt {
            sql: "INSERT INTO rn_index (tbl, idx, pk, sk, ipk, isk, ver, live, exp, doc) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?) \
                  ON CONFLICT (tbl, idx, pk, sk) DO UPDATE SET ipk = excluded.ipk, isk = excluded.isk, ver = excluded.ver, \
                  live = 1, exp = excluded.exp, doc = excluded.doc WHERE excluded.ver > rn_index.ver"
                .into(),
            params: vec![
                u.tbl.as_str().into(),
                e.index.as_str().into(),
                u.pk.as_str().into(),
                u.sk.as_str().into(),
                e.pk.as_str().into(),
                e.sk.as_str().into(),
                u.ver.as_str().into(),
                u.exp.into(),
                doc.clone().map_or(Param::Null, Param::Text),
            ],
        })
        .collect();
    let keep: Vec<&str> = u.entries.iter().map(|e| e.index.as_str()).collect();
    out.push(Stmt {
        sql: "UPDATE rn_index SET live = 0, doc = NULL, ver = ? WHERE tbl = ? AND pk = ? AND sk = ? AND ver < ? \
              AND idx NOT IN (SELECT value FROM json_each(?))"
            .into(),
        params: vec![
            u.ver.as_str().into(),
            u.tbl.as_str().into(),
            u.pk.as_str().into(),
            u.sk.as_str().into(),
            u.ver.as_str().into(),
            serde_json::to_string(&keep).expect("strings serialize").into(),
        ],
    });
    out
}

/// One page of a declared index.
#[derive(Debug, Clone)]
pub struct IndexQuery<'a> {
    /// Physical table.
    pub tbl: &'a str,
    pub index: &'a str,
    /// Index partition key.
    pub ipk: &'a str,
    pub sort: Option<&'a WireSort>,
    pub desc: bool,
    pub limit: usize,
    pub cursor: Option<&'a str>,
    /// Entries that expire at or before this time are hidden.
    pub now_ms: i64,
}

/// The D1 query of one page of a declared index, in `(isk, pk, sk)` order (stable, and
/// unique per document). Fetches `limit + 1` rows to know whether there is more.
pub fn index_query(q: &IndexQuery<'_>) -> Result<Stmt> {
    let IndexQuery { tbl, index, ipk, sort, desc, limit, cursor, now_ms } = q.clone();
    let mut params: Vec<Param> = vec![tbl.into(), index.into(), ipk.into(), now_ms.into()];
    let mut sql = String::from(
        "SELECT doc, isk, pk, sk FROM rn_index WHERE tbl = ? AND idx = ? AND ipk = ? AND live = 1 AND (exp IS NULL OR exp > ?)",
    );
    if let Some(s) = sort {
        sql.push_str(" AND ");
        sql.push_str(&sort_sql("isk", s, &mut params));
    }
    if let Some(c) = cursor {
        let parts = decode_cursor(c, 3)?;
        sql.push_str(if desc { " AND (isk, pk, sk) < (?, ?, ?)" } else { " AND (isk, pk, sk) > (?, ?, ?)" });
        params.extend(parts.into_iter().map(Param::Text));
    }
    let dir = if desc { "DESC" } else { "ASC" };
    sql.push_str(&format!(" ORDER BY isk {dir}, pk {dir}, sk {dir} LIMIT ?"));
    params.push((limit as i64 + 1).into());
    Ok(Stmt { sql, params })
}

// -------------------------------------------------------------------- queues

/// Queue message envelope, sent as text: `{"ns":"..","j":<message JSON>}`. The message is
/// embedded verbatim (no re-encoding), so a 64 KB message stays well below the 128 KB
/// Cloudflare Queues limit. Bodies that are not JSON travel base64-encoded in `b`.
pub fn encode_message(ns: &str, body: &[u8]) -> String {
    let ns = serde_json::to_string(ns).expect("string serializes");
    match serde_json::from_slice::<&serde_json::value::RawValue>(body) {
        Ok(raw) => format!("{{\"ns\":{ns},\"j\":{}}}", raw.get()),
        Err(_) => format!("{{\"ns\":{ns},\"b\":\"{}\"}}", base64::engine::general_purpose::STANDARD.encode(body)),
    }
}

/// `(namespace, body)` of an envelope made by [`encode_message`].
pub fn decode_message(text: &str) -> Result<(String, Vec<u8>)> {
    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(default)]
        ns: String,
        #[serde(borrow)]
        j: Option<&'a serde_json::value::RawValue>,
        b: Option<String>,
    }
    let e: Envelope = serde_json::from_str(text).map_err(|e| Error::invalid(format!("not a rondine queue message: {e}")))?;
    match (e.j, e.b) {
        (Some(j), _) => Ok((e.ns, j.get().as_bytes().to_vec())),
        (None, Some(b)) => Ok((
            e.ns,
            base64::engine::general_purpose::STANDARD.decode(b).map_err(|_| Error::invalid("bad base64 queue message"))?,
        )),
        _ => Err(Error::invalid("queue message has no body")),
    }
}

/// Retry delay after a failed delivery: grows with the attempt, at most 15 minutes.
pub fn retry_delay_seconds(attempt: u32) -> u32 {
    (5u32.saturating_mul(1 << attempt.min(8))).min(900)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::entity::Hlc;
    use rondine::Timestamp;

    fn meta(ms: i64, c: u32, origin: &str) -> Meta {
        Meta { etag: "e".into(), version: Hlc { millis: ms, counter: c }, origin: origin.into(), updated_at: Timestamp::from_millis(ms), deleted: false, trace: None }
    }

    #[test]
    fn version_keys_order_like_lww() {
        let cases = [meta(1, 0, "b"), meta(1, 1, "a"), meta(2, 0, "a"), meta(1_800_000_000_000, 0, "a"), meta(1_800_000_000_000, 0, "b")];
        for w in cases.windows(2) {
            assert!(w[1].wins_over(&w[0]));
            assert!(version_key(&w[1]) > version_key(&w[0]), "{} vs {}", version_key(&w[1]), version_key(&w[0]));
        }
    }

    #[test]
    fn object_names_are_unambiguous() {
        assert_ne!(PartitionId::new("", "a", "b\",\"c").object_name(), PartitionId::new("", "a\",\"b", "c").object_name());
        assert_eq!(PartitionId::new("t-", "items", "g").physical_table(), "t-items");
    }

    #[test]
    fn sort_conditions() {
        let mut p = Vec::new();
        assert_eq!(sort_sql("sk", &WireSort::Between("b".into(), "d".into()), &mut p), "sk >= ? AND sk <= ?");
        assert_eq!(p.len(), 2);
        let mut p = Vec::new();
        assert!(sort_sql("sk", &WireSort::BeginsWith("x".into()), &mut p).contains("substr"));
        assert_eq!(p, vec![Param::Text("x".into()); 3]);
    }

    #[test]
    fn cursors() {
        let c = encode_cursor(&["a", "b/c", ""]);
        assert_eq!(decode_cursor(&c, 3).unwrap(), ["a", "b/c", ""]);
        assert_eq!(decode_cursor(&c, 1).unwrap_err().kind(), rondine::ErrorKind::Invalid);
        assert_eq!(decode_cursor("!!", 1).unwrap_err().kind(), rondine::ErrorKind::Invalid);
    }

    #[test]
    fn index_sql() {
        let u = IndexUpdate {
            tbl: "items".into(),
            pk: "g".into(),
            sk: "a".into(),
            ver: "v".into(),
            entries: vec![IndexKey { index: "by_color".into(), pk: "red".into(), sk: "1".into() }],
            exp: None,
            doc: None,
            purge: false,
        };
        let s = index_statements(&u);
        assert_eq!(s.len(), 2);
        assert!(s[0].sql.contains("WHERE excluded.ver > rn_index.ver"));
        assert_eq!(s[1].params.last(), Some(&Param::Text("[\"by_color\"]".into())));
        let purge = index_statements(&IndexUpdate { purge: true, entries: vec![], ..u });
        assert!(purge[0].sql.starts_with("DELETE"));
        let (ge, cursor) = (WireSort::Ge("1".into()), encode_cursor(&["1", "g", "a"]));
        let q = index_query(&IndexQuery { tbl: "items", index: "by_color", ipk: "red", sort: Some(&ge), desc: true, limit: 2, cursor: Some(&cursor), now_ms: 5 })
            .unwrap();
        assert!(q.sql.contains("(isk, pk, sk) < (?, ?, ?)") && q.sql.ends_with("ORDER BY isk DESC, pk DESC, sk DESC LIMIT ?"));
        assert_eq!(q.params.len(), 4 + 1 + 3 + 1);
        assert_eq!(q.params.last(), Some(&Param::Int(3)));
    }

    #[test]
    fn envelopes() {
        let body = br#"{"id":"p1","n":1.0,"big":18446744073709551615}"#;
        let text = encode_message("t1-", body);
        assert_eq!(decode_message(&text).unwrap(), ("t1-".to_owned(), body.to_vec()), "embedded verbatim");
        let bin = [0xffu8, 0, 1];
        assert_eq!(decode_message(&encode_message("", &bin)).unwrap().1, bin);
        assert!(decode_message("{}").is_err());
        let big = format!("{{\"p\":\"{}\"}}", "x".repeat(rondine::limits::MAX_MESSAGE_BYTES));
        assert!(encode_message("ns", big.as_bytes()).len() < 128 * 1024);
        assert_eq!(retry_delay_seconds(1), 10);
        assert_eq!(retry_delay_seconds(30), 900);
    }

    #[test]
    fn requests_round_trip() {
        let r = PartitionRequest::Write {
            id: PartitionId::new("", "items", "g"),
            feeds: true,
            ops: vec![WireOp { sk: "a".into(), put: None, condition: WireCondition::Etag("e".into()), indexes: vec![], expires_at: Some(5), trace: Some("t".into()) }],
        };
        let back: PartitionRequest = serde_json::from_str(&serde_json::to_string(&r).unwrap()).unwrap();
        assert_eq!(back, r);
        let op = PatchOp {
            table: "items".into(),
            pk: "g".into(),
            sk: "a".into(),
            conditions: vec![
                FieldCondition { field: "n".into(), test: FieldTest::Ge(serde_json::json!(1)) },
                FieldCondition { field: "x".into(), test: FieldTest::Missing },
            ],
            set: vec![("s".into(), serde_json::json!("v"))],
            add: vec![("n".into(), -2)],
            trace: None,
        };
        let r = PartitionRequest::Patch { id: PartitionId::new("", "items", "g"), feeds: false, patch: WirePatch::from(&op) };
        let back: PartitionRequest = serde_json::from_str(&serde_json::to_string(&r).unwrap()).unwrap();
        let PartitionRequest::Patch { id, patch, .. } = back else { panic!("not a patch") };
        assert_eq!(patch.to_op(&id), op);
        let e = PartitionResponse::error(&Error::conflict("x")).into_result().unwrap_err();
        assert_eq!(e.kind(), rondine::ErrorKind::Conflict);
    }
}

/// What [`rondine::store::DocStore::scan`] asks objects, on the path `/scan`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanStep {
    /// To a registry: the ids of the registered partitions after this one, in order.
    Known { after: String },
    /// To a partition: its rows after a sort key, tombstones included, if it belongs to the table.
    Rows {
        ns: String,
        table: String,
        after: Option<String>,
        limit: usize,
        /// The rows end once their bodies have this many bytes, after at least one.
        #[serde(default)]
        max_bytes: Option<usize>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanAnswer {
    Known(Vec<String>),
    Rows {
        items: Vec<WireDoc>,
        more: bool,
        /// The bytes of the bodies.
        #[serde(default)]
        bytes: usize,
    },
    /// The partition of another table, or an object without documents.
    Other,
    Error(String),
}
