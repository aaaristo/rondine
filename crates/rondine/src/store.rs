//! The provider-facing document store contract. Application code uses
//! [`crate::table::Table`]; adapters implement [`DocStore`].

use crate::entity::{IndexKey, Meta};
use serde::{Deserialize, Serialize};
use crate::error::{Error, Result};
use crate::limits::{MAX_BATCH_BYTES, MAX_BATCH_OPS, MAX_DOC_BYTES};
pub use crate::patch::{FieldCondition, FieldTest, PatchOp};
use crate::key::SortKey;
use crate::time::Timestamp;
use async_trait::async_trait;
use serde_json::Value;

/// A document as stored: keys, JSON body and metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredDoc {
    pub pk: String,
    pub sk: String,
    /// `None` for a tombstone (deleted document).
    pub body: Option<Value>,
    pub meta: Meta,
}

/// The precondition of a write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Condition {
    None,
    /// Fails with `Conflict` if a live document exists.
    NotExists,
    /// Fails with `NotFound` if no live document exists.
    Exists,
    /// Fails with `PreconditionFailed` unless the live document has this etag.
    Etag(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum WriteKind {
    Put(Value),
    Delete,
    /// Only in a batch. Without a live document, the patch applies to `or_insert`, which the op's `indexes` and
    /// `expires_at` belong to, or fails with `NotFound`. See [`WriteOp::resolve`].
    Patch { patch: PatchOp, or_insert: Option<Value> },
}

/// A live document as an adapter has read it, for [`WriteOp::resolve`].
#[derive(Debug, Clone, PartialEq)]
pub struct Live {
    pub body: Value,
    pub indexes: Vec<IndexKey>,
    pub expires_at: Option<Timestamp>,
}

/// One write. A `Put` replaces the whole document and its index entries.
/// A `Delete` leaves a tombstone for [`crate::limits::TOMBSTONE_TTL`] so the delete can replicate.
#[derive(Debug, Clone, PartialEq)]
pub struct WriteOp {
    pub table: String,
    pub pk: String,
    pub sk: String,
    pub kind: WriteKind,
    pub condition: Condition,
    pub indexes: Vec<IndexKey>,
    pub expires_at: Option<Timestamp>,
    /// Goes into the new version's [`Meta::trace`].
    pub trace: Option<String>,
}

impl WriteOp {
    /// The put that a [`WriteKind::Patch`] amounts to over the `live` document. The adapter has to make sure that
    /// the document is still the one it has read when it stores the result, and start again otherwise.
    pub fn resolve(&self, live: Option<Live>) -> Result<WriteOp> {
        let WriteKind::Patch { patch, or_insert } = &self.kind else { return Ok(self.clone()) };
        let inserted = || or_insert.clone().map(|body| Live { body, indexes: self.indexes.clone(), expires_at: self.expires_at });
        let base = live.or_else(inserted).ok_or_else(|| Error::not_found(format!("{} {}/{} not found", self.table, self.pk, self.sk)))?;
        let body = patch.apply(&base.body)?;
        let size = serde_json::to_vec(&body)?.len() + self.pk.len() + self.sk.len();
        if size > MAX_DOC_BYTES {
            return Err(Error::limit_exceeded(format!("{}: patched document is {size} bytes, the portable limit is {MAX_DOC_BYTES}", self.table)));
        }
        // patched fields never feed indexes or the expiry, so both carry over unchanged
        Ok(WriteOp { kind: WriteKind::Put(body), condition: Condition::None, indexes: base.indexes, expires_at: base.expires_at, ..self.clone() })
    }
}

/// Adds up what a batch writes, for [`MAX_BATCH_OPS`] and [`MAX_BATCH_BYTES`]. The core counts what it knows; the
/// final size of patched and of encrypted documents is only known to the adapter, so it counts all of them again.
///
/// The size is that of the largest form a target stores, Cosmos DB's, so a batch fits everywhere or nowhere.
#[derive(Debug, Clone, Copy, Default)]
pub struct BatchSize {
    ops: usize,
    bytes: usize,
}

impl BatchSize {
    /// Metadata, field names and what surrounds a write in the request.
    const WRITE: usize = 512;
    const INDEX: usize = 64;

    /// Adds one write. A patch that isn't resolved yet counts without its document.
    pub fn add(&mut self, op: &WriteOp) -> Result<()> {
        match &op.kind {
            WriteKind::Put(body) => self.add_doc(&op.table, &op.pk, &op.sk, Some(body), &op.indexes),
            WriteKind::Delete | WriteKind::Patch { .. } => self.add_doc(&op.table, &op.pk, &op.sk, None, &[]),
        }
    }

    pub fn add_doc(&mut self, table: &str, pk: &str, sk: &str, body: Option<&Value>, indexes: &[IndexKey]) -> Result<()> {
        let json = |s: &str| serde_json::to_string(s).map(|s| s.len());
        let (pk, sk) = (json(pk)?, json(sk)?);
        // the sort key is there a second time as the ID, in which some characters take three bytes
        self.bytes += Self::WRITE + pk + sk + (3 * sk).min(1023);
        if let Some(body) = body {
            self.bytes += serde_json::to_vec(body)?.len();
        }
        for i in indexes {
            // its sort key is there a second time, with the document's keys
            self.bytes += Self::INDEX + json(&i.index)? + json(&i.pk)? + 2 * json(&i.sk)? + pk + sk;
        }
        self.ops += 1;
        if self.ops > MAX_BATCH_OPS {
            return Err(Error::limit_exceeded(format!("{table}: a batch has at most {MAX_BATCH_OPS} operations")));
        }
        if self.bytes > MAX_BATCH_BYTES {
            return Err(Error::limit_exceeded(format!(
                "{table}: the documents of one batch have at most {MAX_BATCH_BYTES} bytes together, with their keys and index entries"
            )));
        }
        Ok(())
    }
}

/// A write replicated from another region, applied with last-writer-wins.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplicatedWrite {
    pub table: String,
    pub pk: String,
    pub sk: String,
    /// `None` for a delete.
    pub body: Option<Value>,
    /// Carries the origin region and HLC version of the original write.
    pub meta: Meta,
    pub indexes: Vec<IndexKey>,
    pub expires_at: Option<Timestamp>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryRequest {
    pub table: String,
    /// Query a declared index instead of the table.
    pub index: Option<String>,
    pub pk: String,
    pub sort: Option<SortKey>,
    pub descending: bool,
    pub limit: usize,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryPage {
    pub items: Vec<StoredDoc>,
    pub cursor: Option<String>,
}

/// One page of a whole table, for [`DocStore::scan`].
#[derive(Debug, Clone, PartialEq)]
pub struct ScanRequest {
    pub table: String,
    /// The cursor of the page before; `None` starts at the beginning.
    pub cursor: Option<String>,
    /// The most items in the page.
    pub limit: usize,
    /// The page also ends once its documents have about this many bytes, though it has at least one document: a
    /// page of 500 documents of 400 KB doesn't fit into every runtime's memory. Stores that limit the size of a
    /// page themselves (DynamoDB at 1 MB, Cosmos DB at 4 MB) ignore it.
    pub max_bytes: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScanPage {
    /// Live documents, and tombstones (`body: None`) of deleted ones.
    pub items: Vec<StoredDoc>,
    /// `None` at the end of the table. A page can be empty and still have one.
    pub cursor: Option<String>,
}

/// Contract every document store adapter must satisfy (checked by `rondine-conformance`):
///
/// - `get` and `query` never return tombstones or expired documents.
/// - The change feed delivers, at least once and in order per partition, the latest version of
///   every changed document (deletes included). Intermediate versions of the same document may
///   be skipped when it changes quickly (Cosmos DB's change feed works this way).
/// - A change carries the [`Meta::trace`] of the write that made that version.
/// - `batch` is atomic, only touches one partition, writes each document once and keeps to [`BatchSize`].
/// - `scan` reads a whole table in pages, for `rondine export`; apps can't call it. Followed from the first page
///   to the one without a cursor, it returns every document that was in the table all that time, and none twice
///   if the table didn't change. A document written or deleted meanwhile is there in its old version, in its new
///   one, or not at all. Deleted documents come as tombstones for as long as the store keeps them
///   ([`crate::limits::TOMBSTONE_TTL`]); expired ones never come. The metadata has the stored version, origin and
///   time. A cursor is valid in another process and days later, and the order is the store's own.
/// - `apply_replicated` applies a write only if its `(version, origin)` is newer than the
///   stored one, keeps the write's origin (so it is never relayed again) and appends a change.
///   It also advances the local clock past the remote version.
#[async_trait]
pub trait DocStore: Send + Sync {
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>>;
    async fn write(&self, op: WriteOp) -> Result<Meta>;
    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>>;
    async fn query(&self, q: QueryRequest) -> Result<QueryPage>;
    /// Returns whether the write was applied (`false` when the stored version is newer).
    async fn apply_replicated(&self, write: ReplicatedWrite) -> Result<bool>;
    /// One page of the whole table; see the contract above.
    async fn scan(&self, _req: ScanRequest) -> Result<ScanPage> {
        Err(Error::unavailable("this document store can't read whole tables"))
    }
    /// A server-side update; see [`PatchOp`] for the contract. Returns the new version.
    async fn patch(&self, op: PatchOp) -> Result<StoredDoc>;
    /// Several documents of one table, in the order of `keys` (`None` where missing). At most
    /// [`crate::limits::MAX_GET_MANY`] keys. The default reads them concurrently; adapters with
    /// a native multi-get override it.
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        let reads = keys.iter().map(|(pk, sk)| self.get(table, pk, sk));
        futures::future::try_join_all(reads).await
    }
}
