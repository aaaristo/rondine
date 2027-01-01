use crate::key::Key;
use crate::time::Timestamp;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::ops::{Deref, DerefMut};

/// How a table behaves when the app runs in several regions at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Replicate {
    /// Replicated to every linked region; the write with the newest HLC wins.
    Lww,
    /// Stays in the region where it was written.
    None,
}

/// A document type stored in a table. Implement it with `#[derive(Entity)]`:
///
/// ```ignore
/// #[derive(Entity, Serialize, Deserialize)]
/// #[entity(table = "orders", partition_key = customer_id, sort_key = order_id,
///          index(name = by_status, partition_key = status, sort_key = created_at))]
/// pub struct Order { /* ... */ }
/// ```
///
/// An enum puts several kinds of documents in one table, so that one batch can change them together:
///
/// ```ignore
/// #[derive(Entity, Serialize, Deserialize)]
/// #[serde(tag = "kind", rename_all = "snake_case")]
/// #[entity(table = "bank", partition_key = bank, sort_key = id)]
/// pub enum Bank {
///     Account { bank: BankId, id: AccountId, balance: i64 },
///     Transfer { bank: BankId, id: TransferId, from: AccountId, to: AccountId, amount: i64 },
/// }
/// ```
///
/// Each kind gets its own helpers: `Bank::account_key(&bank, &id)`, `Bank::account_keys()` for the
/// `sort_key` of a query, and `field!(Bank::Account.balance)`. The sort key in the table starts with the kind's
/// serialized name (`account#..`), so renaming a kind changes its keys. A kind without the sort key field exists
/// once per partition, and one without the fields of an index is not in that index.
pub trait Entity: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Logical table name.
    const TABLE: &'static str;
    /// Fields that are stored encrypted, by their serialized name; see [`crate::encrypted`].
    const ENCRYPTED: &'static [&'static str] = &[];
    fn descriptor() -> TableDescriptor;
    fn partition_key(&self) -> String;
    /// Empty when the table has no sort key.
    fn sort_key(&self) -> String;
    fn index_keys(&self) -> Vec<IndexKey>;
    fn expires_at(&self) -> Option<Timestamp> {
        None
    }
    /// The key of this document.
    fn key(&self) -> Key<Self>
    where
        Self: Sized,
    {
        Key::from_parts(self.partition_key(), self.sort_key())
    }
}

/// The key of a document in one secondary index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexKey {
    pub index: String,
    pub pk: String,
    pub sk: String,
}

/// What the generator needs to create a table on any target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableDescriptor {
    pub name: &'static str,
    pub partition_key: &'static str,
    pub sort_key: Option<&'static str>,
    pub indexes: Vec<IndexDescriptor>,
    pub ttl: Option<&'static str>,
    pub replicate: Replicate,
    /// See [`Entity::ENCRYPTED`].
    pub encrypted: &'static [&'static str],
    /// The keys of a document, from its body.
    #[serde(skip)]
    pub keys: KeysFn,
}

/// What an entity's code says about one document: where it is stored, under which index entries, and until when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocKeys {
    pub pk: String,
    pub sk: String,
    pub indexes: Vec<IndexKey>,
    pub expires_at: Option<Timestamp>,
}

/// Reads a body as the table's entity and returns its [`DocKeys`]. `rondine import` uses it, which has documents
/// and not their type. Encrypted fields have to be decrypted before.
#[derive(Clone, Copy)]
pub struct KeysFn(pub fn(&serde_json::Value) -> crate::Result<DocKeys>);

impl KeysFn {
    pub fn of<T: Entity>() -> Self {
        fn keys<T: Entity>(body: &serde_json::Value) -> crate::Result<DocKeys> {
            let doc = T::deserialize(body).map_err(|e| crate::Error::invalid(format!("not a document of `{}`: {e}", T::TABLE)))?;
            Ok(DocKeys { pk: doc.partition_key(), sk: doc.sort_key(), indexes: doc.index_keys(), expires_at: doc.expires_at() })
        }
        KeysFn(keys::<T>)
    }
}

impl std::fmt::Debug for KeysFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeysFn")
    }
}
/// Two descriptors are the same if what they describe is.
impl PartialEq for KeysFn {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for KeysFn {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IndexDescriptor {
    pub name: &'static str,
    pub partition_key: &'static str,
    pub sort_key: Option<&'static str>,
}

/// A hybrid logical clock value: wall-clock milliseconds plus a counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct Hlc {
    pub millis: i64,
    pub counter: u32,
}

impl Hlc {
    /// Advances past a version seen from another region.
    pub fn observe(self, remote: Hlc) -> Hlc {
        self.max(remote)
    }

    /// The next value after `self`, given the current wall clock.
    pub fn tick(self, now: Timestamp) -> Hlc {
        if now.as_millis() > self.millis {
            Hlc { millis: now.as_millis(), counter: 0 }
        } else {
            Hlc { millis: self.millis, counter: self.counter + 1 }
        }
    }
}

/// Framework-owned metadata stored with every document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Meta {
    /// Opaque version for conditional writes.
    pub etag: String,
    /// Replication version; the higher `(version, origin)` wins a conflict.
    pub version: Hlc,
    /// Region where this version was written.
    pub origin: String,
    pub updated_at: Timestamp,
    pub deleted: bool,
    /// The `traceparent` of the work that made this version, for its change handlers. Only the
    /// change feed must deliver it; reads may leave it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<String>,
}

impl Meta {
    /// Last-writer-wins comparison used by replication.
    pub fn wins_over(&self, other: &Meta) -> bool {
        (self.version, &self.origin) > (other.version, &other.origin)
    }
}

/// A document read from a table: the value plus its [`Meta`].
/// Derefs to the value, so `doc.status` works. The fields are private so they never
/// hide an entity field of the same name; use [`Doc::meta`] and [`Doc::into_inner`].
#[derive(Debug, Clone)]
pub struct Doc<T> {
    pub(crate) value: T,
    pub(crate) meta: Meta,
}

impl<T> Doc<T> {
    #[doc(hidden)]
    pub fn new(value: T, meta: Meta) -> Self {
        Doc { value, meta }
    }
    pub fn into_inner(self) -> T {
        self.value
    }
    pub fn meta(&self) -> &Meta {
        &self.meta
    }
}

impl<T> Deref for Doc<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}
impl<T> DerefMut for Doc<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

/// Field types allowed as `ttl = field`.
#[doc(hidden)]
pub trait TtlField {
    fn ttl(&self) -> Option<Timestamp>;
}
impl TtlField for Timestamp {
    fn ttl(&self) -> Option<Timestamp> {
        Some(*self)
    }
}
impl TtlField for Option<Timestamp> {
    fn ttl(&self) -> Option<Timestamp> {
        *self
    }
}
