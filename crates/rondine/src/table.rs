//! Typed access to one table: `ctx.table::<Order>()`.

use crate::encrypted::{check_fields, to_table_value};
use crate::entity::{Doc, Entity, IndexKey, Meta};
use crate::error::{Error, ErrorKind, Result};
use crate::key::{IndexPartition, Key, Partition, SortKey};
use crate::limits::{DEFAULT_QUERY_LIMIT, MAX_DOC_BYTES, MAX_GET_MANY, MAX_PATCH_OPS, MAX_QUERY_LIMIT, UPDATE_RETRIES};
use crate::patch::{CanPatch, Cond, Counter, Field, FieldTest};
use crate::names::validate_key_value;
use crate::store::{BatchSize, Condition, DocStore, PatchOp, QueryRequest, StoredDoc, WriteKind, WriteOp};
use crate::BoxFuture;
use futures::stream::{self, BoxStream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::future::IntoFuture;
use std::marker::PhantomData;
use std::sync::Arc;

/// Field names starting with this prefix are reserved for adapters.
pub const RESERVED_PREFIX: &str = "_rn";

pub struct Table<T> {
    store: Arc<dyn DocStore>,
    /// The `traceparent` its writes carry.
    trace: Option<String>,
    _t: PhantomData<fn() -> T>,
}

impl<T> Clone for Table<T> {
    fn clone(&self) -> Self {
        Table { store: self.store.clone(), trace: self.trace.clone(), _t: PhantomData }
    }
}

/// A page of query results with an opaque continuation cursor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub cursor: Option<String>,
}

impl<T> Page<T> {
    pub fn map<U>(self, f: impl FnMut(T) -> U) -> Page<U> {
        Page { items: self.items.into_iter().map(f).collect(), cursor: self.cursor }
    }
}

/// `?limit=20&cursor=...` query parameters; use with `Query<PageParams>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct PageParams {
    /// At most this many.
    pub limit: Option<usize>,
    /// The `cursor` of the last answer, for the next page.
    pub cursor: Option<String>,
}

/// Return type of an `update` closure: `()` or `Result<(), E>`.
pub trait UpdateOutcome {
    fn into_result(self) -> Result<()>;
}
impl UpdateOutcome for () {
    fn into_result(self) -> Result<()> {
        Ok(())
    }
}
impl<E: Into<Error>> UpdateOutcome for std::result::Result<(), E> {
    fn into_result(self) -> Result<()> {
        self.map_err(Into::into)
    }
}

/// Where a query reads from: a table partition or an index partition.
pub enum QueryTarget<T> {
    Partition(Partition<T>),
    Index(IndexPartition<T>),
}
impl<T> From<Partition<T>> for QueryTarget<T> {
    fn from(p: Partition<T>) -> Self {
        QueryTarget::Partition(p)
    }
}
impl<T> From<IndexPartition<T>> for QueryTarget<T> {
    fn from(p: IndexPartition<T>) -> Self {
        QueryTarget::Index(p)
    }
}

pub(crate) fn encode<T: Entity>(value: &T) -> Result<(String, String, Value, Vec<IndexKey>)> {
    let pk = value.partition_key();
    let sk = value.sort_key();
    if pk.is_empty() {
        return Err(Error::invalid(format!("{}: partition key must not be empty", T::TABLE)));
    }
    validate_key_value("partition key", &pk).map_err(Error::invalid)?;
    validate_key_value("sort key", &sk).map_err(Error::invalid)?;
    let (body, encrypted) = to_table_value(value);
    let body = body?;
    let Value::Object(map) = &body else {
        return Err(Error::invalid(format!("{}: an entity must serialize to a JSON object", T::TABLE)));
    };
    check_fields(T::TABLE, map, T::ENCRYPTED, encrypted)?;
    if let Some(k) = map.keys().find(|k| k.starts_with(RESERVED_PREFIX)) {
        return Err(Error::invalid(format!("{}: field `{k}` uses the reserved prefix `{RESERVED_PREFIX}`", T::TABLE)));
    }
    let size = serde_json::to_vec(&body)?.len() + pk.len() + sk.len();
    if size > MAX_DOC_BYTES {
        return Err(Error::limit_exceeded(format!(
            "{}: document is {size} bytes, the portable limit is {MAX_DOC_BYTES}",
            T::TABLE
        )));
    }
    let mut indexes = Vec::new();
    for ik in value.index_keys() {
        // an empty index partition key means "not indexed" (sparse index)
        if ik.pk.is_empty() {
            continue;
        }
        validate_key_value("index key", &ik.pk).map_err(Error::invalid)?;
        validate_key_value("index sort key", &ik.sk).map_err(Error::invalid)?;
        indexes.push(ik);
    }
    Ok((pk, sk, body, indexes))
}

pub(crate) fn decode<T: Entity>(d: StoredDoc) -> Result<Doc<T>> {
    let body = d
        .body
        .ok_or_else(|| Error::internal(format!("{}: store returned a tombstone", T::TABLE)))?;
    let value = serde_json::from_value(body)
        .map_err(|e| Error::internal(format!("{}: stored document does not match the type: {e}", T::TABLE)))?;
    Ok(Doc { value, meta: d.meta })
}

fn put_op<T: Entity>(value: &T, condition: Condition, trace: &Option<String>) -> Result<WriteOp> {
    let (pk, sk, body, indexes) = encode(value)?;
    Ok(WriteOp {
        table: T::TABLE.to_owned(),
        pk,
        sk,
        kind: WriteKind::Put(body),
        condition,
        indexes,
        expires_at: value.expires_at(),
        trace: trace.clone(),
    })
}

fn delete_op<T: Entity>(key: &Key<T>, condition: Condition, trace: &Option<String>) -> WriteOp {
    WriteOp {
        table: T::TABLE.to_owned(),
        pk: key.partition_key().to_owned(),
        sk: key.sort_key().to_owned(),
        kind: WriteKind::Delete,
        condition,
        indexes: Vec::new(),
        expires_at: None,
        trace: trace.clone(),
    }
}

impl<T: Entity> Table<T> {
    #[doc(hidden)]
    pub fn new(store: Arc<dyn DocStore>, trace: Option<String>) -> Self {
        Table { store, trace, _t: PhantomData }
    }

    pub async fn get(&self, key: &Key<T>) -> Result<Option<Doc<T>>> {
        match self.store.get(T::TABLE, key.partition_key(), key.sort_key()).await? {
            Some(d) => Ok(Some(decode(d)?)),
            None => Ok(None),
        }
    }

    /// Creates the document; fails with `Conflict` if it already exists.
    pub async fn insert(&self, value: &T) -> Result<Meta> {
        self.store.write(put_op(value, Condition::NotExists, &self.trace)?).await
    }

    /// Creates or replaces the document.
    pub async fn put(&self, value: &T) -> Result<Meta> {
        self.store.write(put_op(value, Condition::None, &self.trace)?).await
    }

    /// Replaces the document only if it has not changed since it was read.
    pub async fn replace(&self, doc: &Doc<T>) -> Result<Meta> {
        self.store.write(put_op(&doc.value, Condition::Etag(doc.meta.etag.clone()), &self.trace)?).await
    }

    /// Read-modify-write with optimistic concurrency: reads the document, applies `f`
    /// and writes it back if nobody else changed it meanwhile, retrying otherwise.
    /// `f` may run more than once. Fails with `NotFound` if the document is missing.
    pub async fn update<F, R>(&self, key: &Key<T>, mut f: F) -> Result<Doc<T>>
    where
        F: FnMut(&mut T) -> R + Send,
        R: UpdateOutcome,
    {
        for _ in 0..UPDATE_RETRIES {
            let current = self
                .get(key)
                .await?
                .ok_or_else(|| Error::not_found(format!("{} {key} not found", T::TABLE)))?;
            let Doc { mut value, meta } = current;
            f(&mut value).into_result()?;
            if value.partition_key() != key.partition_key() || value.sort_key() != key.sort_key() {
                return Err(Error::invalid(format!("{}: update must not change the key", T::TABLE)));
            }
            match self.store.write(put_op(&value, Condition::Etag(meta.etag), &self.trace)?).await {
                Ok(meta) => return Ok(Doc { value, meta }),
                Err(e) if e.kind() == ErrorKind::PreconditionFailed => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::conflict(format!("{} {key}: too many concurrent updates", T::TABLE)))
    }

    /// Deletes the document if it exists. Idempotent.
    pub async fn delete(&self, key: &Key<T>) -> Result<()> {
        self.store.write(delete_op(key, Condition::None, &self.trace)).await.map(|_| ())
    }

    /// Deletes the document only if it has not changed since it was read; fails with `PreconditionFailed` otherwise.
    pub async fn delete_unchanged(&self, doc: &Doc<T>) -> Result<()> {
        self.store.write(delete_op(&doc.value.key(), Condition::Etag(doc.meta.etag.clone()), &self.trace)).await.map(|_| ())
    }

    /// Queries one partition of the table or of a declared index.
    pub fn query(&self, target: impl Into<QueryTarget<T>>) -> Query<T> {
        let (index, pk) = match target.into() {
            QueryTarget::Partition(p) => (None, p.partition_key().to_owned()),
            QueryTarget::Index(i) => (Some(i.index().to_owned()), i.partition_key().to_owned()),
        };
        Query {
            store: self.store.clone(),
            req: QueryRequest {
                table: T::TABLE.to_owned(),
                index,
                pk,
                sort: None,
                descending: false,
                limit: DEFAULT_QUERY_LIMIT,
                cursor: None,
            },
            _t: PhantomData,
        }
    }

    /// Several documents by key, in the same order (`None` where missing), at most
    /// [`MAX_GET_MANY`]. One round trip where the store supports it.
    pub async fn get_many(&self, keys: &[Key<T>]) -> Result<Vec<Option<Doc<T>>>> {
        if keys.len() > MAX_GET_MANY {
            return Err(Error::limit_exceeded(format!(
                "{}: get_many of {} keys, the portable limit is {MAX_GET_MANY}",
                T::TABLE,
                keys.len()
            )));
        }
        let raw: Vec<(String, String)> = keys.iter().map(|k| (k.partition_key().to_owned(), k.sort_key().to_owned())).collect();
        let docs = self.store.get_many(T::TABLE, &raw).await?;
        if docs.len() != keys.len() {
            return Err(Error::internal(format!("{}: get_many returned {} results for {} keys", T::TABLE, docs.len(), keys.len())));
        }
        docs.into_iter().map(|d| d.map(decode).transpose()).collect()
    }

    /// A server-side update of fields, without reading the document first: conditions with
    /// [`Patch::when`], [`Patch::set`] and atomic [`Patch::add`]. Resolves to the new version;
    /// fails with `NotFound` if the document is missing (see [`Patch::or_insert`]) and with
    /// `PreconditionFailed` if a condition does not hold.
    pub fn patch(&self, key: &Key<T>) -> Patch<T> {
        Patch {
            store: self.store.clone(),
            op: PatchOp {
                table: T::TABLE.to_owned(),
                pk: key.partition_key().to_owned(),
                sk: key.sort_key().to_owned(),
                conditions: Vec::new(),
                set: Vec::new(),
                add: Vec::new(),
                trace: self.trace.clone(),
            },
            insert: None,
            error: None,
            _t: PhantomData,
        }
    }

    /// Starts an atomic batch of writes within one partition.
    pub fn batch(&self, partition: Partition<T>) -> Batch<T> {
        Batch { store: self.store.clone(), pk: partition.partition_key().to_owned(), ops: Vec::new(), trace: self.trace.clone(), error: None, _t: PhantomData }
    }
}

/// A patch builder from [`Table::patch`]; `.await` it to run.
pub struct Patch<T> {
    store: Arc<dyn DocStore>,
    op: PatchOp,
    insert: Option<WriteOp>,
    error: Option<Error>,
    _t: PhantomData<fn() -> T>,
}

impl<T: Entity> Patch<T> {
    fn fail(mut self, e: Error) -> Self {
        self.error.get_or_insert(e);
        self
    }

    /// In a table with several kinds of documents, refuses a field of another kind than the document's.
    fn of_kind(self, field: &str, kind: Option<&str>) -> Self {
        match kind {
            Some(k) if !self.op.sk.starts_with(k) => {
                let e = Error::invalid(format!("{}: `{field}` is a field of `{}`, but the document is `{}`", T::TABLE, k.trim_end_matches('#'), self.op.sk));
                self.fail(e)
            }
            _ => self,
        }
    }

    /// Runs the patch only if `cond` holds; several conditions must all hold.
    pub fn when(mut self, cond: Cond<T>) -> Self {
        let kind = cond.kind;
        let c = cond.into_inner();
        if let FieldTest::Invalid(msg) = &c.test {
            let e = Error::invalid(msg.clone());
            return self.fail(e);
        }
        let field = c.field.clone();
        self.op.conditions.push(c);
        self.of_kind(&field, kind)
    }

    /// Sets a field.
    pub fn set<V: Serialize, K>(mut self, field: Field<T, V, K>, value: &V) -> Self
    where
        Field<T, V, K>: CanPatch,
    {
        let (value, encrypted) = to_table_value(value);
        match value {
            Ok(_) if encrypted > usize::from(T::ENCRYPTED.contains(&field.name())) => {
                self.fail(Error::invalid(format!("{}: `{}` contains an encrypted value, but is not an encrypted field", T::TABLE, field.name())))
            }
            Ok(v) => {
                self.op.set.push((field.name().to_owned(), v));
                self.of_kind(field.name(), field.kind())
            }
            Err(e) => self.fail(Error::invalid(format!("{}: value does not serialize: {e}", field.name()))),
        }
    }

    /// Adds `n` (which may be negative) to an integer field atomically; a missing field counts as 0.
    pub fn add<V: Counter, K>(mut self, field: Field<T, V, K>, n: i64) -> Self
    where
        Field<T, V, K>: CanPatch,
    {
        self.op.add.push((field.name().to_owned(), n));
        self.of_kind(field.name(), field.kind())
    }

    /// Creates the document as `value` first if it does not exist, then applies the patch.
    /// Handy for counters: `.or_insert(&Quota::new(id)).add(field!(Quota::used), 1)`.
    pub fn or_insert(mut self, value: &T) -> Self {
        if value.partition_key() != self.op.pk || value.sort_key() != self.op.sk {
            return self.fail(Error::invalid(format!("{}: or_insert value has a different key than the patch", T::TABLE)));
        }
        match put_op(value, Condition::NotExists, &self.op.trace) {
            Ok(op) => {
                self.insert = Some(op);
                self
            }
            Err(e) => self.fail(e),
        }
    }
}

impl<T> Patch<T>
where
    T: Entity,
{
    /// The finished patch, or why it is not valid.
    fn checked(self) -> Result<(PatchOp, Option<WriteOp>)> {
        if let Some(e) = self.error {
            return Err(e);
        }
        let ops = self.op.set.len() + self.op.add.len();
        if ops == 0 {
            return Err(Error::invalid(format!("{}: a patch needs at least one `set` or `add`", T::TABLE)));
        }
        if ops > MAX_PATCH_OPS {
            return Err(Error::limit_exceeded(format!("{}: patch has {ops} changes, the portable limit is {MAX_PATCH_OPS}", T::TABLE)));
        }
        Ok((self.op, self.insert))
    }
}

impl<T: Entity> IntoFuture for Patch<T> {
    type Output = Result<Doc<T>>;
    type IntoFuture = BoxFuture<'static, Result<Doc<T>>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let store = self.store.clone();
            let (op, insert) = self.checked()?;
            match (store.patch(op.clone()).await, insert) {
                (Err(e), Some(insert)) if e.kind() == ErrorKind::NotFound => {
                    match store.write(insert).await {
                        Ok(_) => {}
                        Err(e) if e.kind() == ErrorKind::Conflict => {} // someone else created it
                        Err(e) => return Err(e),
                    }
                    decode(store.patch(op).await?)
                }
                (other, _) => decode(other?),
            }
        })
    }
}

/// A query builder. `.await` it for one page, or call [`Query::stream`] for all results.
pub struct Query<T> {
    store: Arc<dyn DocStore>,
    req: QueryRequest,
    _t: PhantomData<fn() -> T>,
}

impl<T: Entity> Query<T> {
    pub fn sort_key(mut self, cond: SortKey) -> Self {
        self.req.sort = Some(cond);
        self
    }
    pub fn desc(mut self) -> Self {
        self.req.descending = true;
        self
    }
    pub fn limit(mut self, limit: usize) -> Self {
        self.req.limit = limit.clamp(1, MAX_QUERY_LIMIT);
        self
    }
    pub fn cursor(mut self, cursor: impl Into<Option<String>>) -> Self {
        self.req.cursor = cursor.into();
        self
    }
    /// Applies `?limit=&cursor=` parameters.
    pub fn page(mut self, p: PageParams) -> Self {
        if let Some(l) = p.limit {
            self = self.limit(l);
        }
        self.cursor(p.cursor)
    }

    /// All matching documents, fetched page by page.
    pub fn stream(self) -> BoxStream<'static, Result<Doc<T>>> {
        struct State {
            store: Arc<dyn DocStore>,
            req: QueryRequest,
            done: bool,
        }
        let state = State { store: self.store, req: self.req, done: false };
        stream::unfold(state, |mut st| async move {
            if st.done {
                return None;
            }
            match st.store.query(st.req.clone()).await {
                Ok(page) => {
                    st.done = page.cursor.is_none();
                    st.req.cursor = page.cursor;
                    let items: Vec<Result<Doc<T>>> = page.items.into_iter().map(decode).collect();
                    Some((stream::iter(items), st))
                }
                Err(e) => {
                    st.done = true;
                    Some((stream::iter(vec![Err(e)]), st))
                }
            }
        })
        .flatten()
        .boxed()
    }
}

impl<T: Entity> IntoFuture for Query<T> {
    type Output = Result<Page<Doc<T>>>;
    type IntoFuture = BoxFuture<'static, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let page = self.store.query(self.req).await?;
            let items = page.items.into_iter().map(decode).collect::<Result<Vec<_>>>()?;
            Ok(Page { items, cursor: page.cursor })
        })
    }
}

/// Atomic writes within one partition: all of them happen, or none. At most [`MAX_BATCH_OPS`](crate::limits::MAX_BATCH_OPS) operations, and
/// [`MAX_BATCH_BYTES`](crate::limits::MAX_BATCH_BYTES) for all documents together.
/// Each document can be in it once.
pub struct Batch<T> {
    store: Arc<dyn DocStore>,
    pk: String,
    ops: Vec<WriteOp>,
    trace: Option<String>,
    error: Option<Error>,
    _t: PhantomData<fn() -> T>,
}

impl<T: Entity> Batch<T> {
    fn push(mut self, op: Result<WriteOp>) -> Self {
        match op {
            Ok(op) if op.pk != self.pk => {
                self.error.get_or_insert(Error::invalid(format!(
                    "{}: batch for partition `{}` cannot write to partition `{}`",
                    T::TABLE,
                    self.pk,
                    op.pk
                )));
            }
            Ok(op) => self.ops.push(op),
            Err(e) => {
                self.error.get_or_insert(e);
            }
        }
        self
    }
    pub fn put(self, value: &T) -> Self {
        let op = put_op(value, Condition::None, &self.trace);
        self.push(op)
    }
    pub fn insert(self, value: &T) -> Self {
        let op = put_op(value, Condition::NotExists, &self.trace);
        self.push(op)
    }
    pub fn replace(self, doc: &Doc<T>) -> Self {
        let op = put_op(&doc.value, Condition::Etag(doc.meta.etag.clone()), &self.trace);
        self.push(op)
    }
    pub fn delete(self, key: &Key<T>) -> Self {
        let op = Ok(delete_op(key, Condition::None, &self.trace));
        self.push(op)
    }
    /// Deletes the document only if it has not changed since it was read; otherwise the batch fails with
    /// `PreconditionFailed`.
    pub fn delete_unchanged(self, doc: &Doc<T>) -> Self {
        let op = Ok(delete_op(&doc.value.key(), Condition::Etag(doc.meta.etag.clone()), &self.trace));
        self.push(op)
    }
    /// Changes fields as [`Table::patch`] does. If a condition doesn't hold, the batch fails with
    /// `PreconditionFailed`, and with `NotFound` if the document is missing:
    /// `.patch(&key, |p| p.when(field!(Account::balance).ge(&50)).add(field!(Account::balance), -50))`.
    pub fn patch(self, key: &Key<T>, change: impl FnOnce(Patch<T>) -> Patch<T>) -> Self {
        let table = Table::<T>::new(self.store.clone(), self.trace.clone());
        let op = change(table.patch(key)).checked().map(|(patch, insert)| {
            let (or_insert, indexes, expires_at) = match insert {
                Some(WriteOp { kind: WriteKind::Put(body), indexes, expires_at, .. }) => (Some(body), indexes, expires_at),
                _ => (None, Vec::new(), None),
            };
            let (table, pk, sk, trace) = (patch.table.clone(), patch.pk.clone(), patch.sk.clone(), patch.trace.clone());
            WriteOp { table, pk, sk, kind: WriteKind::Patch { patch, or_insert }, condition: Condition::None, indexes, expires_at, trace }
        });
        self.push(op)
    }
    pub async fn commit(self) -> Result<Vec<Meta>> {
        if let Some(e) = self.error {
            return Err(e);
        }
        let mut size = BatchSize::default();
        self.ops.iter().try_for_each(|op| size.add(op))?;
        if let Some(twice) = self.ops.iter().enumerate().find(|(i, op)| self.ops[..*i].iter().any(|o| o.sk == op.sk)) {
            return Err(Error::invalid(format!("{}: the batch writes `{}/{}` twice, put all its changes in one operation", T::TABLE, twice.1.pk, twice.1.sk)));
        }
        if self.ops.is_empty() {
            return Ok(Vec::new());
        }
        self.store.batch(self.ops).await
    }
}
