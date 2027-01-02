use crate::attr::{self, Item, DELETED, ETAG, EXP_MS, HLC_C, HLC_MS, ORIGIN, PK, SK, TRACE, UPDATED};
use crate::bindings::Bindings;
use async_trait::async_trait;
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::error::ProvideErrorMetadata;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::types::{
    AttributeValue as Av, KeysAndAttributes, Put, ReturnValue, ReturnValuesOnConditionCheckFailure, TransactWriteItem,
};
use aws_sdk_dynamodb::Client;
use rondine::entity::{Hlc, Meta};
use rondine::limits::{MAX_DOC_BYTES, MAX_GET_MANY, TOMBSTONE_TTL};
use rondine::store::{
    BatchSize, Condition, DocStore, FieldCondition, FieldTest, Live, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, ScanPage, ScanRequest, StoredDoc, WriteKind,
    WriteOp,
};
use serde_json::Value;
use rondine::{Error, Result, SortKey, Timestamp};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub fn now() -> Timestamp {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    Timestamp::from_millis(ms)
}

fn random_u32() -> u32 {
    let mut b = [0u8; 4];
    getrandom::getrandom(&mut b).expect("OS randomness");
    u32::from_le_bytes(b)
}

fn sdk_err<E: std::fmt::Debug>(e: SdkError<E>) -> Error {
    match &e {
        SdkError::ServiceError(s) => Error::unavailable(format!("DynamoDB: {:?}", s.err())),
        SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) => Error::unavailable(format!("DynamoDB: {e:?}")),
        _ => Error::internal(format!("DynamoDB: {e:?}")),
    }
}

/// A condition expression with only the names and values it uses (DynamoDB rejects unused ones).
#[derive(Default)]
struct Expr {
    text: String,
    names: HashMap<String, String>,
    values: HashMap<String, Av>,
}

impl Expr {
    fn name(&mut self, alias: &str, attr: &str) -> &mut Self {
        self.names.insert(alias.to_owned(), attr.to_owned());
        self
    }
    fn value(&mut self, alias: &str, v: Av) -> &mut Self {
        self.values.insert(alias.to_owned(), v);
        self
    }
}

const LIVE: &str = "attribute_exists(#pk) AND #del = :f AND (attribute_not_exists(#expms) OR #expms > :now)";
const NOT_LIVE: &str = "attribute_not_exists(#pk) OR #del = :t OR #expms <= :now";

fn liveness(text: &str, now: Timestamp) -> Expr {
    let mut e = Expr { text: text.to_owned(), ..Default::default() };
    e.name("#pk", PK).name("#del", DELETED).name("#expms", EXP_MS).value(":now", Av::N(now.as_millis().to_string()));
    if text.contains(":f") {
        e.value(":f", Av::Bool(false));
    }
    if text.contains(":t") {
        e.value(":t", Av::Bool(true));
    }
    e
}

fn condition(c: &Condition, now: Timestamp) -> Option<Expr> {
    match c {
        Condition::None => None,
        Condition::NotExists => Some(liveness(NOT_LIVE, now)),
        Condition::Exists => Some(liveness(LIVE, now)),
        Condition::Etag(etag) => {
            let mut e = liveness(&format!("{LIVE} AND #etag = :etag"), now);
            e.name("#etag", ETAG).value(":etag", Av::S(etag.clone()));
            Some(e)
        }
    }
}

/// How often a write retries after losing the version guard to a concurrent write.
const WRITE_ATTEMPTS: u32 = 50;

/// `c`, plus the version guard every local write carries: the stored version (live, deleted or
/// expired) must be older than `v`. Without it, concurrent writes that reach DynamoDB out of
/// order could store an older version over a newer one, and last-writer-wins replication would
/// then disagree between regions.
fn guarded(c: Option<Expr>, v: &Hlc) -> Expr {
    let guard = "(attribute_not_exists(#pk) OR #vms < :vms OR (#vms = :vms AND #vc < :vc))";
    let mut e = match c {
        Some(mut c) => {
            c.text = format!("({}) AND {guard}", c.text);
            c
        }
        None => Expr { text: guard.to_owned(), ..Default::default() },
    };
    e.name("#pk", PK)
        .name("#vms", HLC_MS)
        .name("#vc", HLC_C)
        .value(":vms", Av::N(v.millis.to_string()))
        .value(":vc", Av::N(v.counter.to_string()));
    e
}

/// Whether the caller's own condition holds for the stored item (`None` = no item).
fn holds(c: &Condition, old: Option<&Item>, now: Timestamp) -> bool {
    let live = old.is_some_and(|i| attr::is_live(i, now));
    match c {
        Condition::None => true,
        Condition::NotExists => !live,
        Condition::Exists => live,
        Condition::Etag(want) => live && old.and_then(|i| i.get(ETAG)).and_then(|a| a.as_s().ok()) == Some(want),
    }
}

/// The HLC version stored on an item.
fn item_version(item: &Item) -> Option<Hlc> {
    let n = |k: &str| item.get(k).and_then(|a| a.as_n().ok()).and_then(|n| n.parse::<i64>().ok());
    Some(Hlc { millis: n(HLC_MS)?, counter: n(HLC_C)? as u32 })
}

/// A write error: DynamoDB's item size rejection is `LimitExceeded`, the rest as usual.
fn write_err<E: ProvideErrorMetadata + std::fmt::Debug>(e: SdkError<E>, table: &str) -> Error {
    if let Some(s) = e.as_service_error() {
        let msg = s.message().unwrap_or_default();
        if s.code() == Some("ValidationException") && msg.contains("size") && msg.contains("exceed") {
            return Error::limit_exceeded(format!("{table}: document is larger than DynamoDB allows: {msg}"));
        }
    }
    sdk_err(e)
}

/// Another transaction is writing the same item right now: nothing was written, and trying again helps. The
/// SDK doesn't do that by itself.
fn in_transaction<E: ProvideErrorMetadata>(e: &SdkError<E>) -> bool {
    e.as_service_error().is_some_and(|s| s.code() == Some("TransactionConflictException"))
}

fn condition_error(c: &Condition, op: &WriteOp) -> Error {
    let what = format!("{} {}/{}", op.table, op.pk, op.sk);
    match c {
        Condition::NotExists => Error::conflict(format!("{what} already exists")),
        Condition::Exists => Error::not_found(format!("{what} not found")),
        _ => Error::precondition_failed(format!("{what} changed since it was read")),
    }
}

fn encode_cursor(key: &HashMap<String, String>) -> String {
    serde_json::to_vec(key).expect("strings serialize").iter().map(|b| format!("{b:02x}")).collect()
}

fn decode_cursor(c: &str) -> Result<Item> {
    let bytes: Option<Vec<u8>> =
        (0..c.len()).step_by(2).map(|i| c.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok())).collect();
    let map: HashMap<String, String> = bytes
        .and_then(|b| serde_json::from_slice(&b).ok())
        .ok_or_else(|| Error::invalid("malformed cursor"))?;
    Ok(map.into_iter().map(|(k, v)| (k, Av::S(v))).collect())
}

/// Documents in DynamoDB: one table per logical table, keys `_rn_pk` / `_rn_sk`,
/// one GSI per declared index, metadata in `_rn_*` attributes, TTL on `_rn_exp`.
pub struct DynamoDocStore {
    client: Client,
    bindings: Arc<Bindings>,
    hlc: Mutex<Hlc>,
}

impl DynamoDocStore {
    pub fn new(client: Client, bindings: Arc<Bindings>) -> Self {
        DynamoDocStore { client, bindings, hlc: Mutex::new(Hlc::default()) }
    }

    fn next_meta(&self, now: Timestamp, deleted: bool, trace: &Option<String>) -> Meta {
        let hlc = {
            let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
            *h = h.tick(now);
            *h
        };
        Meta {
            etag: format!("{}-{}-{:08x}", hlc.millis, hlc.counter, random_u32()),
            version: hlc,
            origin: self.bindings.region.clone(),
            updated_at: now,
            deleted,
            trace: trace.clone(),
        }
    }

    fn item_for(&self, op: &WriteOp, meta: &Meta, now: Timestamp) -> Result<Item> {
        match &op.kind {
            WriteKind::Put(body) => attr::build_item(&op.pk, &op.sk, Some(body), meta, &op.indexes, op.expires_at),
            WriteKind::Delete => attr::build_item(&op.pk, &op.sk, None, meta, &[], Some(now + TOMBSTONE_TTL)),
            WriteKind::Patch { .. } => Err(unresolved()),
        }
    }
}

fn unresolved() -> Error {
    Error::internal("a patch has to be resolved first")
}

impl DynamoDocStore {
    /// A patch in a batch as the put it amounts to now, on condition that the document stays as it is.
    async fn resolved(&self, op: &WriteOp, now: Timestamp) -> Result<WriteOp> {
        let item = self.get_item(self.bindings.table(&op.table)?, &op.pk, &op.sk).await?;
        let Some(item) = item.filter(|i| attr::is_live(i, now)) else {
            return Ok(WriteOp { condition: Condition::NotExists, ..op.resolve(None)? });
        };
        let doc = attr::doc_from_item(&item)?;
        self.observe(doc.meta.version);
        let live = Live { body: doc.body.unwrap_or_default(), indexes: attr::index_keys(&item), expires_at: attr::expires_at(&item) };
        Ok(WriteOp { condition: Condition::Etag(doc.meta.etag), ..op.resolve(Some(live))? })
    }

    /// The raw item (tombstones and expired ones included), read consistently.
    async fn get_item(&self, table_name: &str, pk: &str, sk: &str) -> Result<Option<Item>> {
        let out = self
            .client
            .get_item()
            .table_name(table_name)
            .key(PK, Av::S(pk.to_owned()))
            .key(SK, Av::S(attr::sk_value(sk)))
            .consistent_read(true)
            .send()
            .await
            .map_err(sdk_err)?;
        Ok(out.item)
    }

    fn observe(&self, version: Hlc) {
        let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
        *h = h.observe(version);
    }

    /// Why a native patch's condition failed, given the item as it was: the error to return,
    /// or how to try again.
    fn why_failed(&self, op: &PatchOp, adds: &[(String, i64)], old: Option<&Item>, now: Timestamp) -> Result<Retry> {
        let Some(old) = old.filter(|i| attr::is_live(i, now)) else { return Err(not_found(op)) };
        let doc = attr::doc_from_item(old)?;
        let body = doc.body.unwrap_or_default();
        if !op.check(&body) {
            return Err(failed_condition(op));
        }
        let mut by_etag = false;
        for (field, _) in adds {
            match body.get(field) {
                None | Some(Value::Number(_)) => {}
                // `null` counts as 0, which an update expression can't express
                Some(Value::Null) => by_etag = true,
                Some(_) => return Err(not_integer(op, field)),
            }
        }
        // otherwise a newer version (or a concurrent change) got in first
        self.observe(doc.meta.version);
        Ok(if by_etag { Retry::ByEtag } else { Retry::Native })
    }

    /// The fallback: read the document, apply the patch locally, write the changed fields
    /// back on the etag that was read, and start over if it changed in between.
    async fn patch_by_etag(&self, op: &PatchOp, table: &str) -> Result<StoredDoc> {
        for attempt in 0..PATCH_ATTEMPTS {
            let now = now();
            let Some(old) = self.get_item(table, &op.pk, &op.sk).await?.filter(|i| attr::is_live(i, now)) else {
                return Err(not_found(op));
            };
            let doc = attr::doc_from_item(&old)?;
            let patched = op.apply(&doc.body.unwrap_or_default())?;
            let size = serde_json::to_vec(&patched)?.len() + op.pk.len() + op.sk.len();
            if size > MAX_DOC_BYTES {
                return Err(too_big(&op.table, size));
            }
            self.observe(doc.meta.version);
            let meta = self.next_meta(now, false, &op.trace);
            let mut e = Names::default();
            let live = e.live(now);
            let (etag_name, etag_value) = (e.name(ETAG), e.value(Av::S(doc.meta.etag.clone())));
            let mut updates = Vec::new();
            let mut fields: Vec<&String> = Vec::new();
            for field in op.set.iter().map(|(f, _)| f).chain(op.add.iter().map(|(f, _)| f)) {
                if !fields.contains(&field) {
                    fields.push(field);
                }
            }
            for field in fields {
                let value = patched.get(field).cloned().unwrap_or(Value::Null);
                let (f, v) = (e.name(field), e.value(attr::json_to_av(&value)));
                updates.push(format!("{f} = {v}"));
            }
            updates.extend(e.meta_updates(&meta));
            let res = self
                .client
                .update_item()
                .table_name(table)
                .key(PK, Av::S(op.pk.clone()))
                .key(SK, Av::S(attr::sk_value(&op.sk)))
                .update_expression(format!("SET {}", updates.join(", ")))
                .condition_expression(format!("{live} AND {etag_name} = {etag_value}"))
                .set_expression_attribute_names(Some(e.names))
                .set_expression_attribute_values(Some(e.values))
                .return_values(ReturnValue::AllNew)
                .send()
                .await;
            match res {
                Ok(out) => return attr::doc_from_item(&out.attributes.unwrap_or_default()),
                Err(err) if err.as_service_error().is_some_and(|s| s.is_conditional_check_failed_exception()) => {
                    backoff(attempt).await
                }
                Err(err) if in_transaction(&err) => backoff(attempt).await,
                Err(err) => return Err(update_err(err, &op.table)),
            }
        }
        Err(Error::unavailable(format!("{} {}/{}: patch kept conflicting with concurrent writes", op.table, op.pk, op.sk)))
    }
}

/// Attempts at a patch (or at unprocessed `BatchGetItem` keys) before giving up.
const PATCH_ATTEMPTS: u32 = 100;

enum Retry {
    /// Run the update expression again.
    Native,
    /// Fall back to read + conditional write.
    ByEtag,
}

/// Up to ~32 ms, with jitter, so concurrent patches spread out.
async fn backoff(attempt: u32) {
    let cap = 2u32 << attempt.min(4);
    tokio::time::sleep(std::time::Duration::from_millis(u64::from(random_u32() % cap))).await;
}

fn not_found(op: &PatchOp) -> Error {
    Error::not_found(format!("{} {}/{} not found", op.table, op.pk, op.sk))
}
fn failed_condition(op: &PatchOp) -> Error {
    Error::precondition_failed(format!("{}: patch condition failed", op.table))
}
fn not_integer(op: &PatchOp, field: &str) -> Error {
    Error::invalid(format!("{}: `{field}` is not an integer, so `add` can't change it", op.table))
}
fn too_big(table: &str, size: usize) -> Error {
    Error::limit_exceeded(format!("{table}: patched document is {size} bytes, the portable limit is {MAX_DOC_BYTES}"))
}

fn update_err(err: SdkError<UpdateItemError>, table: &str) -> Error {
    if let Some(s) = err.as_service_error() {
        let msg = s.message().unwrap_or_default();
        if s.code() == Some("ValidationException") && msg.contains("size") && msg.contains("exceed") {
            return Error::limit_exceeded(format!("{table}: patched document is larger than DynamoDB allows: {msg}"));
        }
    }
    sdk_err(err)
}

/// One `set` or `add` per field, as an update expression needs: repeated adds are summed, and an
/// add after a set of the same field folds into the set (as [`PatchOp::apply`] would).
fn merge_changes(op: &PatchOp) -> Result<(Sets, Adds)> {
    let mut sets: Vec<(String, Value)> = Vec::new();
    for (field, value) in &op.set {
        match sets.iter_mut().find(|(f, _)| f == field) {
            Some(s) => s.1 = value.clone(),
            None => sets.push((field.clone(), value.clone())),
        }
    }
    let overflow = |field: &str| Error::invalid(format!("{}: `{field}` would overflow", op.table));
    let mut adds: Vec<(String, i64)> = Vec::new();
    for (field, n) in &op.add {
        if let Some(s) = sets.iter_mut().find(|(f, _)| f == field) {
            let current = match &s.1 {
                Value::Null => 0,
                v => v.as_i64().ok_or_else(|| not_integer(op, field))?,
            };
            s.1 = Value::from(current.checked_add(*n).ok_or_else(|| overflow(field))?);
        } else if let Some(a) = adds.iter_mut().find(|(f, _)| f == field) {
            a.1 = a.1.checked_add(*n).ok_or_else(|| overflow(field))?;
        } else {
            adds.push((field.clone(), *n));
        }
    }
    Ok((sets, adds))
}

type Sets = Vec<(String, Value)>;
type Adds = Vec<(String, i64)>;

/// Attribute name and value placeholders for one expression, numbered as they are used.
#[derive(Default)]
struct Names {
    names: HashMap<String, String>,
    values: HashMap<String, Av>,
}

impl Names {
    fn name(&mut self, attr: &str) -> String {
        if let Some((alias, _)) = self.names.iter().find(|(_, a)| *a == attr) {
            return alias.clone();
        }
        let alias = format!("#n{}", self.names.len());
        self.names.insert(alias.clone(), attr.to_owned());
        alias
    }
    fn value(&mut self, v: Av) -> String {
        let alias = format!(":v{}", self.values.len());
        self.values.insert(alias.clone(), v);
        alias
    }
    /// The item exists, is not a tombstone and has not expired.
    fn live(&mut self, now: Timestamp) -> String {
        let (pk, del, exp) = (self.name(PK), self.name(DELETED), self.name(EXP_MS));
        let (f, now) = (self.value(Av::Bool(false)), self.value(Av::N(now.as_millis().to_string())));
        format!("(attribute_exists({pk}) AND {del} = {f} AND (attribute_not_exists({exp}) OR {exp} > {now}))")
    }
    /// The stored HLC version is older than `v`.
    fn older_than(&mut self, v: &Hlc) -> String {
        let (ms, c) = (self.name(HLC_MS), self.name(HLC_C));
        let (vms, vc) = (self.value(Av::N(v.millis.to_string())), self.value(Av::N(v.counter.to_string())));
        format!("({ms} < {vms} OR ({ms} = {vms} AND {c} < {vc}))")
    }
    fn meta_updates(&mut self, meta: &Meta) -> Vec<String> {
        [
            (ETAG, Av::S(meta.etag.clone())),
            (HLC_MS, Av::N(meta.version.millis.to_string())),
            (HLC_C, Av::N(meta.version.counter.to_string())),
            (ORIGIN, Av::S(meta.origin.clone())),
            (UPDATED, Av::N(meta.updated_at.as_millis().to_string())),
            // never the one of the version before
            (TRACE, meta.trace.clone().map_or(Av::Null(true), Av::S)),
        ]
        .into_iter()
        .map(|(attr, v)| format!("{} = {}", self.name(attr), self.value(v)))
        .collect()
    }
}

/// A patch condition as a condition expression, or `None` if it can never hold. Follows
/// [`FieldTest`]: comparisons with a missing field are false, `Lt`/`Le`/`Gt`/`Ge` only compare
/// two numbers or two strings, and `null` counts as present.
fn field_condition(e: &mut Names, c: &FieldCondition) -> Option<String> {
    let f = e.name(&c.field);
    let ordered = |e: &mut Names, op: &str, v: &Value| -> Option<String> {
        let t = match v {
            Value::Number(_) => "N",
            Value::String(_) => "S",
            _ => return None,
        };
        let (t, v) = (e.value(Av::S(t.into())), e.value(attr::json_to_av(v)));
        Some(format!("(attribute_type({f}, {t}) AND {f} {op} {v})"))
    };
    let is_null = |e: &mut Names| format!("attribute_type({f}, {})", e.value(Av::S("NULL".into())));
    Some(match &c.test {
        FieldTest::Exists => format!("attribute_exists({f})"),
        FieldTest::Missing => format!("attribute_not_exists({f})"),
        FieldTest::Eq(Value::Null) => is_null(e),
        FieldTest::Ne(Value::Null) => format!("(attribute_exists({f}) AND NOT {})", is_null(e)),
        FieldTest::Eq(v) => format!("{f} = {}", e.value(attr::json_to_av(v))),
        FieldTest::Ne(v) => format!("(attribute_exists({f}) AND {f} <> {})", e.value(attr::json_to_av(v))),
        FieldTest::Lt(v) => return ordered(e, "<", v),
        FieldTest::Le(v) => return ordered(e, "<=", v),
        FieldTest::Gt(v) => return ordered(e, ">", v),
        FieldTest::Ge(v) => return ordered(e, ">=", v),
        FieldTest::Invalid(_) => return None,
    })
}

#[async_trait]
impl DocStore for DynamoDocStore {
    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        let (sets, adds) = merge_changes(&op)?;
        let set_bytes: usize = sets.iter().map(|(k, v)| k.len() + v.to_string().len()).sum();
        if set_bytes + op.pk.len() + op.sk.len() > MAX_DOC_BYTES {
            return Err(too_big(&op.table, set_bytes));
        }
        let table = self.bindings.table(&op.table)?.to_owned();
        for attempt in 0..PATCH_ATTEMPTS {
            let now = now();
            let meta = self.next_meta(now, false, &op.trace);
            let mut e = Names::default();
            let mut conds = vec![e.live(now)];
            for c in &op.conditions {
                match field_condition(&mut e, c) {
                    Some(text) => conds.push(text),
                    // can never hold: only tell a missing document from a failed condition
                    None => {
                        let old = self.get_item(&table, &op.pk, &op.sk).await?;
                        return Err(match old {
                            Some(i) if attr::is_live(&i, now) => failed_condition(&op),
                            _ => not_found(&op),
                        });
                    }
                }
            }
            // `add` only works on numbers (or a missing field)
            for (field, _) in &adds {
                let f = e.name(field);
                let n = e.value(Av::S("N".into()));
                conds.push(format!("(attribute_not_exists({f}) OR attribute_type({f}, {n}))"));
            }
            // never store an older version over a newer one (concurrent patches land in any order)
            conds.push(e.older_than(&meta.version));
            let mut updates = Vec::new();
            for (field, value) in &sets {
                let (f, v) = (e.name(field), e.value(attr::json_to_av(value)));
                updates.push(format!("{f} = {v}"));
            }
            for (field, n) in &adds {
                let (f, zero, v) = (e.name(field), e.value(Av::N("0".into())), e.value(Av::N(n.to_string())));
                updates.push(format!("{f} = if_not_exists({f}, {zero}) + {v}"));
            }
            updates.extend(e.meta_updates(&meta));
            let res = self
                .client
                .update_item()
                .table_name(&table)
                .key(PK, Av::S(op.pk.clone()))
                .key(SK, Av::S(attr::sk_value(&op.sk)))
                .update_expression(format!("SET {}", updates.join(", ")))
                .condition_expression(conds.join(" AND "))
                .set_expression_attribute_names(Some(e.names))
                .set_expression_attribute_values(Some(e.values))
                .return_values(ReturnValue::AllNew)
                .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
                .send()
                .await;
            match res {
                Ok(out) => return attr::doc_from_item(&out.attributes.unwrap_or_default()),
                Err(err) if in_transaction(&err) => backoff(attempt).await,
                Err(err) => {
                    let old = match err.as_service_error() {
                        Some(UpdateItemError::ConditionalCheckFailedException(c)) => c.item().cloned(),
                        _ => return Err(update_err(err, &op.table)),
                    };
                    // `ReturnValuesOnConditionCheckFailure` gives no item when there is none
                    // (and some emulators never return one), so read it to be sure
                    let old = match old {
                        Some(i) => Some(i),
                        None => self.get_item(&table, &op.pk, &op.sk).await?,
                    };
                    match self.why_failed(&op, &adds, old.as_ref(), now)? {
                        Retry::Native => backoff(attempt).await,
                        Retry::ByEtag => return self.patch_by_etag(&op, &table).await,
                    }
                }
            }
        }
        Err(Error::unavailable(format!("{} {}/{}: patch kept conflicting with concurrent writes", op.table, op.pk, op.sk)))
    }

    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let name = self.bindings.table(table)?.to_owned();
        // BatchGetItem rejects duplicate keys
        let mut unique: Vec<(String, String)> = Vec::new();
        for (pk, sk) in keys {
            let k = (pk.clone(), attr::sk_value(sk));
            if !unique.contains(&k) {
                unique.push(k);
            }
        }
        let mut found: HashMap<(String, String), Item> = HashMap::new();
        for chunk in unique.chunks(MAX_GET_MANY) {
            let keys: Vec<Item> = chunk
                .iter()
                .map(|(pk, sk)| HashMap::from([(PK.to_owned(), Av::S(pk.clone())), (SK.to_owned(), Av::S(sk.clone()))]))
                .collect();
            let mut pending = KeysAndAttributes::builder()
                .set_keys(Some(keys))
                .consistent_read(true)
                .build()
                .map_err(|e| Error::internal(e.to_string()))?;
            let mut attempt = 0;
            loop {
                let out = self
                    .client
                    .batch_get_item()
                    .request_items(name.clone(), pending)
                    .send()
                    .await
                    .map_err(sdk_err)?;
                for item in out.responses.and_then(|mut r| r.remove(&name)).unwrap_or_default() {
                    if let (Some(Av::S(pk)), Some(Av::S(sk))) = (item.get(PK), item.get(SK)) {
                        found.insert((pk.clone(), sk.clone()), item);
                    }
                }
                match out.unprocessed_keys.and_then(|mut u| u.remove(&name)).filter(|k| !k.keys().is_empty()) {
                    None => break,
                    Some(_) if attempt >= PATCH_ATTEMPTS => {
                        return Err(Error::unavailable(format!("{table}: DynamoDB kept leaving keys unprocessed")));
                    }
                    Some(rest) => {
                        pending = rest;
                        backoff(attempt).await;
                        attempt += 1;
                    }
                }
            }
        }
        let now = now();
        keys.iter()
            .map(|(pk, sk)| match found.get(&(pk.clone(), attr::sk_value(sk))) {
                Some(item) if attr::is_live(item, now) => attr::doc_from_item(item).map(Some),
                _ => Ok(None),
            })
            .collect()
    }

    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        match self.get_item(self.bindings.table(table)?, pk, sk).await? {
            Some(item) if attr::is_live(&item, now()) => Ok(Some(attr::doc_from_item(&item)?)),
            _ => Ok(None),
        }
    }

    async fn write(&self, op: WriteOp) -> Result<Meta> {
        let deleting = matches!(op.kind, WriteKind::Delete);
        // a delete only writes a tombstone over a live document
        let effective = if deleting && op.condition == Condition::None { Condition::Exists } else { op.condition.clone() };
        let table = self.bindings.table(&op.table)?;
        for attempt in 0..WRITE_ATTEMPTS {
            let now = now();
            let meta = self.next_meta(now, deleting, &op.trace);
            let c = guarded(condition(&effective, now), &meta.version);
            let res = self
                .client
                .put_item()
                .table_name(table)
                .set_item(Some(self.item_for(&op, &meta, now)?))
                .condition_expression(c.text)
                .set_expression_attribute_names(Some(c.names))
                .set_expression_attribute_values(Some(c.values))
                .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
                .send()
                .await;
            let old = match res {
                Ok(_) => return Ok(meta),
                Err(SdkError::ServiceError(e)) if e.err().is_conditional_check_failed_exception() => {
                    let returned = match e.err() {
                        aws_sdk_dynamodb::operation::put_item::PutItemError::ConditionalCheckFailedException(c) => c.item().cloned(),
                        _ => None,
                    };
                    match returned {
                        Some(item) => Some(item),
                        None => self.get_item(table, &op.pk, &op.sk).await?,
                    }
                }
                Err(e) if in_transaction(&e) => {
                    backoff(attempt).await;
                    continue;
                }
                Err(e) => return Err(write_err(e, &op.table)),
            };
            if !holds(&effective, old.as_ref(), now) {
                return if deleting && op.condition == Condition::None {
                    Ok(meta) // nothing to delete
                } else {
                    Err(condition_error(&effective, &op))
                };
            }
            // only the version guard failed: a newer version is stored (a concurrent write, or a
            // replicated one from a region whose clock is ahead). Move past it and write again.
            if let Some(v) = old.as_ref().and_then(item_version) {
                self.observe(v);
            }
            backoff(attempt).await;
        }
        Err(Error::unavailable(format!("{} {}/{}: too many concurrent writes", op.table, op.pk, op.sk)))
    }

    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        if let Some(first) = ops.first() {
            if ops.iter().any(|o| o.table != first.table || o.pk != first.pk) {
                return Err(Error::invalid("a batch must stay within one partition of one table"));
            }
        }
        let given = ops;
        let attempts = if given.iter().any(|op| matches!(op.kind, WriteKind::Patch { .. })) { PATCH_ATTEMPTS } else { WRITE_ATTEMPTS };
        for attempt in 0..attempts {
            let now = now();
            let ops = futures::future::try_join_all(given.iter().map(|op| async move {
                if matches!(op.kind, WriteKind::Patch { .. }) { self.resolved(op, now).await } else { Ok(op.clone()) }
            }))
            .await?;
            let mut metas = Vec::with_capacity(ops.len());
            let mut items = Vec::with_capacity(ops.len());
            let mut size = BatchSize::default();
            for op in &ops {
                size.add(op)?;
                let meta = self.next_meta(now, matches!(op.kind, WriteKind::Delete), &op.trace);
                let c = guarded(condition(&op.condition, now), &meta.version);
                let put = Put::builder()
                    .table_name(self.bindings.table(&op.table)?)
                    .set_item(Some(self.item_for(op, &meta, now)?))
                    .condition_expression(c.text)
                    .set_expression_attribute_names(Some(c.names))
                    .set_expression_attribute_values(Some(c.values))
                    .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
                    .build()
                    .map_err(|e| Error::internal(e.to_string()))?;
                items.push(TransactWriteItem::builder().put(put).build());
                metas.push(meta);
            }
            let e = match self.client.transact_write_items().set_transact_items(Some(items)).send().await {
                Ok(_) => return Ok(metas),
                Err(e) => e,
            };
            let Some(aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError::TransactionCanceledException(tc)) =
                e.as_service_error()
            else {
                return Err(write_err(e, &ops[0].table));
            };
            let reasons = tc.cancellation_reasons();
            // another transaction or write got to one of the items first
            if !reasons.iter().any(|r| matches!(r.code(), Some("ConditionalCheckFailed" | "TransactionConflict"))) {
                return Err(write_err(e, &ops[0].table)); // throttling, too large, ...
            }
            for (i, reason) in reasons.iter().enumerate() {
                if reason.code() != Some("ConditionalCheckFailed") {
                    continue;
                }
                let old = match reason.item() {
                    Some(item) => Some(item.clone()),
                    None => self.get_item(self.bindings.table(&ops[i].table)?, &ops[i].pk, &ops[i].sk).await?,
                };
                // a patched document that changed since it was read is read again
                if !matches!(given[i].kind, WriteKind::Patch { .. }) && !holds(&ops[i].condition, old.as_ref(), now) {
                    return Err(condition_error(&ops[i].condition, &ops[i]));
                }
                if let Some(v) = old.as_ref().and_then(item_version) {
                    self.observe(v);
                }
            }
            backoff(attempt).await;
        }
        Err(Error::unavailable("batch: too many concurrent writes"))
    }

    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        let now = now();
        let table = self.bindings.table(&q.table)?.to_owned();
        let limit = q.limit.max(1);
        let (pk_attr, sk_attr) = match &q.index {
            None => (PK.to_owned(), SK.to_owned()),
            Some(ix) => (attr::idx_pk(ix), attr::idx_sk(ix)),
        };
        let mut key_expr = "#qpk = :qpk".to_owned();
        let mut values: HashMap<String, Av> = HashMap::new();
        values.insert(":qpk".into(), Av::S(q.pk.clone()));
        let mut names: HashMap<String, String> = HashMap::new();
        names.insert("#qpk".into(), pk_attr.clone());
        if let Some(cond) = &q.sort {
            names.insert("#qsk".into(), sk_attr.clone());
            let mut v = |alias: &str, s: &str| {
                values.insert(alias.to_owned(), Av::S(attr::sk_value(s)));
            };
            key_expr += &match cond {
                SortKey::Eq(s) => {
                    v(":s1", s);
                    " AND #qsk = :s1".to_owned()
                }
                SortKey::Lt(s) => {
                    v(":s1", s);
                    " AND #qsk < :s1".to_owned()
                }
                SortKey::Le(s) => {
                    v(":s1", s);
                    " AND #qsk <= :s1".to_owned()
                }
                SortKey::Gt(s) => {
                    v(":s1", s);
                    " AND #qsk > :s1".to_owned()
                }
                SortKey::Ge(s) => {
                    v(":s1", s);
                    " AND #qsk >= :s1".to_owned()
                }
                SortKey::Between(a, b) => {
                    v(":s1", a);
                    v(":s2", b);
                    " AND #qsk BETWEEN :s1 AND :s2".to_owned()
                }
                SortKey::BeginsWith(p) => {
                    v(":s1", p);
                    " AND begins_with(#qsk, :s1)".to_owned()
                }
            };
        }
        names.insert("#del".into(), DELETED.into());
        names.insert("#expms".into(), EXP_MS.into());
        values.insert(":f".into(), Av::Bool(false));
        values.insert(":now".into(), Av::N(now.as_millis().to_string()));

        let mut start = q.cursor.as_deref().map(decode_cursor).transpose()?;
        let mut found: Vec<Item> = Vec::new();
        loop {
            let out = self
                .client
                .query()
                .table_name(&table)
                .set_index_name(q.index.as_deref().map(attr::gsi_name))
                .key_condition_expression(&key_expr)
                .filter_expression("#del = :f AND (attribute_not_exists(#expms) OR #expms > :now)")
                .set_expression_attribute_names(Some(names.clone()))
                .set_expression_attribute_values(Some(values.clone()))
                .scan_index_forward(!q.descending)
                .limit((limit + 1) as i32)
                .set_exclusive_start_key(start.take())
                .send()
                .await
                .map_err(sdk_err)?;
            found.extend(out.items.unwrap_or_default());
            match out.last_evaluated_key {
                Some(k) if found.len() <= limit => start = Some(k),
                _ => break,
            }
        }
        let more = found.len() > limit;
        found.truncate(limit);
        let cursor = if more {
            found.last().map(|item| {
                let mut key = HashMap::new();
                for a in [PK.to_owned(), SK.to_owned(), pk_attr.clone(), sk_attr.clone()] {
                    if let Some(Av::S(v)) = item.get(&a) {
                        key.insert(a, v.clone());
                    }
                }
                encode_cursor(&key)
            })
        } else {
            None
        };
        let items = found.iter().map(attr::doc_from_item).collect::<Result<Vec<_>>>()?;
        Ok(QueryPage { items, cursor })
    }

    async fn scan(&self, req: ScanRequest) -> Result<ScanPage> {
        let table = self.bindings.table(&req.table)?.to_owned();
        let start = req.cursor.as_deref().map(decode_cursor).transpose()?;
        if start.as_ref().is_some_and(|k| k.len() != 2 || !k.contains_key(PK) || !k.contains_key(SK)) {
            return Err(Error::invalid("cursor belongs to a different query"));
        }
        // The limit counts items before the filter, so a page can come out short or empty. Not a consistent read:
        // it costs half, and what was written during a scan may be missing anyway.
        let out = self
            .client
            .scan()
            .table_name(&table)
            .filter_expression("attribute_not_exists(#expms) OR #expms > :now")
            .expression_attribute_names("#expms", EXP_MS)
            .expression_attribute_values(":now", Av::N(now().as_millis().to_string()))
            .limit(req.limit.clamp(1, rondine::limits::MAX_QUERY_LIMIT) as i32)
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(sdk_err)?;
        let items = out.items.unwrap_or_default().iter().map(attr::doc_from_item).collect::<Result<Vec<_>>>()?;
        let cursor = out.last_evaluated_key.map(|k| {
            encode_cursor(&k.into_iter().filter_map(|(name, v)| v.as_s().ok().map(|v| (name, v.clone()))).collect())
        });
        Ok(ScanPage { items, cursor })
    }

    async fn apply_replicated(&self, w: ReplicatedWrite) -> Result<bool> {
        {
            let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
            *h = h.observe(w.meta.version);
        }
        let deleting = w.body.is_none() || w.meta.deleted;
        let mut meta = w.meta.clone();
        meta.deleted = deleting;
        let item = if deleting {
            attr::build_item(&w.pk, &w.sk, None, &meta, &[], Some(w.meta.updated_at + TOMBSTONE_TTL))?
        } else {
            attr::build_item(&w.pk, &w.sk, w.body.as_ref(), &meta, &w.indexes, w.expires_at)?
        };
        let mut e = Expr {
            text: "attribute_not_exists(#pk) OR #ms < :ms OR (#ms = :ms AND (#c < :c OR (#c = :c AND #o < :o)))".to_owned(),
            ..Default::default()
        };
        e.name("#pk", PK)
            .name("#ms", HLC_MS)
            .name("#c", HLC_C)
            .name("#o", ORIGIN)
            .value(":ms", Av::N(meta.version.millis.to_string()))
            .value(":c", Av::N(meta.version.counter.to_string()))
            .value(":o", Av::S(meta.origin.clone()));
        let table = self.bindings.table(&w.table)?;
        for attempt in 0..WRITE_ATTEMPTS {
            let res = self
                .client
                .put_item()
                .table_name(table)
                .set_item(Some(item.clone()))
                .condition_expression(e.text.clone())
                .set_expression_attribute_names(Some(e.names.clone()))
                .set_expression_attribute_values(Some(e.values.clone()))
                .send()
                .await;
            match res {
                Ok(_) => return Ok(true),
                Err(e) if e.as_service_error().is_some_and(|s| s.is_conditional_check_failed_exception()) => return Ok(false),
                Err(e) if in_transaction(&e) => backoff(attempt).await,
                Err(e) => return Err(sdk_err(e)),
            }
        }
        Err(Error::unavailable(format!("{} {}/{}: too many concurrent writes", w.table, w.pk, w.sk)))
    }
}

/// Patch edge cases the conformance suite does not reach, against LocalStack
/// (`RONDINE_TEST_LOCALSTACK=http://localhost:4566`; skipped otherwise, never real AWS).
#[cfg(test)]
mod localstack_tests {
    use super::*;
    use aws_sdk_dynamodb::types::{AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType};
    use rondine::ErrorKind;
    use serde_json::json;

    async fn store() -> Option<DynamoDocStore> {
        let endpoint = std::env::var("RONDINE_TEST_LOCALSTACK").ok()?;
        let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_dynamodb::config::Credentials::new("test", "test", None, None, "localstack"))
            .endpoint_url(endpoint)
            .load()
            .await;
        let client = Client::new(&sdk);
        let prefix = format!("cmpatch{:08x}-", random_u32());
        let mut create = client.create_table().table_name(format!("{prefix}t")).billing_mode(BillingMode::PayPerRequest);
        for (name, kind) in [(PK, KeyType::Hash), (SK, KeyType::Range)] {
            let def = AttributeDefinition::builder().attribute_name(name).attribute_type(ScalarAttributeType::S).build();
            let key = KeySchemaElement::builder().attribute_name(name).key_type(kind).build();
            create = create.attribute_definitions(def.unwrap()).key_schema(key.unwrap());
        }
        create.send().await.expect("create table");
        Some(DynamoDocStore::new(client, Arc::new(Bindings::prefixed("test", &prefix, &["t"], &[], &[]))))
    }

    fn op(conditions: Vec<(&str, FieldTest)>, set: Vec<(&str, Value)>, add: Vec<(&str, i64)>) -> PatchOp {
        PatchOp {
            table: "t".into(),
            pk: "p".into(),
            sk: "s".into(),
            conditions: conditions.into_iter().map(|(f, test)| FieldCondition { field: f.into(), test }).collect(),
            set: set.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            add: add.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            trace: None,
        }
    }

    fn put(body: Value) -> WriteOp {
        WriteOp {
            table: "t".into(),
            pk: "p".into(),
            sk: "s".into(),
            kind: WriteKind::Put(body),
            condition: Condition::None,
            indexes: vec![],
            expires_at: None,
            trace: None,
        }
    }

    fn kind(r: Result<StoredDoc>) -> rondine::ErrorKind {
        r.map(|_| ()).unwrap_err().kind()
    }

    #[tokio::test]
    async fn patch_edge_cases() {
        let Some(store) = store().await else { return };
        assert_eq!(kind(store.patch(op(vec![], vec![], vec![("n", 1)])).await), ErrorKind::NotFound);

        store.write(put(json!({"n": null, "s": "x", "z": null, "k": 3}))).await.unwrap();
        // `null` counts as 0 (read + etag fallback)
        let d = store.patch(op(vec![], vec![], vec![("n", 2)])).await.unwrap();
        assert_eq!(d.body.as_ref().unwrap()["n"], json!(2));
        // `add` on a string
        assert_eq!(kind(store.patch(op(vec![], vec![], vec![("s", 1)])).await), ErrorKind::Invalid);
        // conditions on null, missing fields and mismatched types
        for test in [
            ("z", FieldTest::Eq(Value::Null)),
            ("z", FieldTest::Exists),
            ("gone", FieldTest::Missing),
            ("s", FieldTest::Ne(json!(1))),
            ("s", FieldTest::Lt(json!("y"))),
            ("k", FieldTest::Ge(json!(3.0))),
        ] {
            store.patch(op(vec![test.clone()], vec![], vec![("k", 0)])).await.unwrap_or_else(|e| panic!("{test:?}: {e}"));
        }
        for test in [
            ("gone", FieldTest::Ne(json!(1))),
            ("s", FieldTest::Gt(json!(1))),
            ("s", FieldTest::Eq(json!(true))),
            ("z", FieldTest::Ne(Value::Null)),
            ("k", FieldTest::Lt(json!([1]))),
        ] {
            let r = store.patch(op(vec![test.clone()], vec![], vec![("k", 1)])).await;
            assert_eq!(kind(r), ErrorKind::PreconditionFailed, "{test:?}");
        }
        // set and add on one field, repeated adds, and a new field
        let sets = vec![("k", json!(10)), ("t", json!({"a": [1]}))];
        let d = store.patch(op(vec![], sets, vec![("k", 1), ("m", 2), ("m", 3)])).await.unwrap();
        let body = d.body.clone().unwrap();
        assert_eq!((&body["k"], &body["m"], &body["t"]), (&json!(11), &json!(5), &json!({"a": [1]})));
        assert_eq!(store.get("t", "p", "s").await.unwrap().unwrap().meta, d.meta);
        // get_many keeps order, repeats and gaps
        let keys = [("p".to_owned(), "s".to_owned()), ("p".to_owned(), "nope".to_owned()), ("p".to_owned(), "s".to_owned())];
        let got = store.get_many("t", &keys).await.unwrap();
        assert!(got[0].is_some() && got[1].is_none() && got[2].is_some());
        // tombstones are not live
        store.write(WriteOp { kind: WriteKind::Delete, ..put(json!({})) }).await.unwrap();
        assert_eq!(kind(store.patch(op(vec![], vec![], vec![("k", 1)])).await), ErrorKind::NotFound);
    }
}

/// Items that are part of somebody else's transaction, against a server that gives DynamoDB's answers:
/// emulators don't produce them reliably.
#[cfg(test)]
mod transaction_tests {
    use super::*;
    use rondine::ErrorKind;
    use serde_json::json;
    use std::io::{BufRead, BufReader, Read, Write};

    const CONFLICT: &str = r#"{"__type":"com.amazonaws.dynamodb.v20120810#TransactionConflictException","message":"Transaction is ongoing for the item"}"#;

    fn canceled(second: &str) -> String {
        format!(r#"{{"__type":"com.amazonaws.dynamodb.v20120810#TransactionCanceledException","message":"Transaction cancelled","CancellationReasons":[{{"Code":"None"}},{{"Code":"{second}","Message":"m"}}]}}"#)
    }

    /// Gives `answers` in order (an error if it holds a `__type`), the last one again and again. Returns the
    /// store and the operations it was asked for.
    fn store(answers: Vec<String>) -> (DynamoDocStore, Arc<Mutex<Vec<String>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let (mut length, mut operation) = (0, String::new());
                for line in reader.by_ref().lines().map(Result::unwrap).take_while(|l| !l.is_empty()) {
                    let (name, value) = line.split_once(": ").unwrap_or_default();
                    match name.to_lowercase().as_str() {
                        "content-length" => length = value.parse().unwrap(),
                        "x-amz-target" => operation = value.rsplit('.').next().unwrap().to_owned(),
                        _ => {}
                    }
                }
                reader.read_exact(&mut vec![0; length]).unwrap();
                let n = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(operation);
                    seen.len() - 1
                };
                let body = &answers[n.min(answers.len() - 1)];
                let status = if body.contains("__type") { "400 Bad Request" } else { "200 OK" };
                let head = format!("HTTP/1.1 {status}\r\ncontent-type: application/x-amz-json-1.0\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                stream.write_all((head + body).as_bytes()).unwrap();
            }
        });
        let config = aws_sdk_dynamodb::Config::builder()
            .behavior_version(aws_sdk_dynamodb::config::BehaviorVersion::latest())
            .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_dynamodb::config::Credentials::new("test", "test", None, None, "test"))
            .endpoint_url(url)
            .build();
        (DynamoDocStore::new(Client::from_conf(config), Arc::new(Bindings::prefixed("test", "x-", &["t"], &[], &[]))), asked)
    }

    fn put(sk: &str) -> WriteOp {
        WriteOp {
            table: "t".into(),
            pk: "p".into(),
            sk: sk.into(),
            kind: WriteKind::Put(json!({"n": 1})),
            condition: Condition::NotExists,
            indexes: vec![],
            expires_at: None,
            trace: None,
        }
    }

    #[tokio::test]
    async fn a_batch_tries_again() {
        let (store, asked) = store(vec![canceled("TransactionConflict"), canceled("TransactionConflict"), "{}".into()]);
        assert_eq!(store.batch(vec![put("a"), put("b")]).await.unwrap().len(), 2);
        assert_eq!(*asked.lock().unwrap(), ["TransactWriteItems"; 3]);
    }

    #[tokio::test]
    async fn a_batch_gives_up_at_some_point() {
        let (store, asked) = store(vec![canceled("TransactionConflict")]);
        assert_eq!(store.batch(vec![put("a"), put("b")]).await.unwrap_err().kind(), ErrorKind::Unavailable);
        assert_eq!(asked.lock().unwrap().len(), WRITE_ATTEMPTS as usize);
    }

    #[tokio::test]
    async fn other_reasons_are_errors_at_once() {
        let (store, asked) = store(vec![canceled("ItemCollectionSizeLimitExceeded")]);
        store.batch(vec![put("a"), put("b")]).await.unwrap_err();
        assert_eq!(asked.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn single_writes_try_again() {
        let (s, asked) = store(vec![CONFLICT.into(), "{}".into()]);
        s.write(put("a")).await.unwrap();
        assert_eq!(*asked.lock().unwrap(), ["PutItem"; 2]);

        let (s, asked) = store(vec![CONFLICT.into(), "{}".into()]);
        let meta = s.next_meta(now(), false, &None);
        let write = ReplicatedWrite { table: "t".into(), pk: "p".into(), sk: "a".into(), body: Some(json!({})), meta, indexes: vec![], expires_at: None };
        assert!(s.apply_replicated(write).await.unwrap());
        assert_eq!(*asked.lock().unwrap(), ["PutItem"; 2]);
    }

    #[tokio::test]
    async fn patches_try_again() {
        let op = PatchOp { table: "t".into(), pk: "p".into(), sk: "a".into(), conditions: vec![], set: vec![], add: vec![("n".into(), 1)], trace: None };
        let (s, asked) = store(vec![CONFLICT.into()]);
        assert_eq!(s.patch(op.clone()).await.unwrap_err().kind(), ErrorKind::Unavailable);
        assert_eq!(asked.lock().unwrap().len(), PATCH_ATTEMPTS as usize);

        // the way over the etag reads first
        let meta = s.next_meta(now(), false, &None);
        let item = attr::build_item("p", "a", Some(&json!({"n": 1})), &meta, &[], None).unwrap();
        let json: serde_json::Map<String, Value> = item
            .iter()
            .map(|(k, v)| {
                let v = match v {
                    Av::S(s) => json!({ "S": s }),
                    Av::N(n) => json!({ "N": n }),
                    Av::Bool(b) => json!({ "BOOL": b }),
                    _ => json!({ "NULL": true }),
                };
                (k.clone(), v)
            })
            .collect();
        let found = json!({ "Item": json }).to_string();
        let (s, asked) = store(vec![found.clone(), CONFLICT.into(), found, json!({ "Attributes": json }).to_string()]);
        s.patch_by_etag(&op, "x-t").await.unwrap();
        assert_eq!(*asked.lock().unwrap(), ["GetItem", "UpdateItem", "GetItem", "UpdateItem"]);
    }
}
