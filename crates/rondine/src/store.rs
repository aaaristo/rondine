//! The provider-facing document store contract. Application code uses
//! [`crate::table::Table`]; adapters implement [`DocStore`].

use crate::entity::{IndexKey, Meta};
use serde::{Deserialize, Serialize};
use crate::error::Result;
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

/// Contract every document store adapter must satisfy (checked by `rondine-conformance`):
///
/// - `get` and `query` never return tombstones or expired documents.
/// - The change feed delivers, at least once and in order per partition, the latest version of
///   every changed document (deletes included). Intermediate versions of the same document may
///   be skipped when it changes quickly (Cosmos DB's change feed works this way).
/// - A change carries the [`Meta::trace`] of the write that made that version.
/// - `batch` is atomic and only touches one partition.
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
