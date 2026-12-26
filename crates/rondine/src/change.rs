use crate::entity::{Doc, Entity};
use crate::error::Result;
use crate::key::Key;
use crate::store::StoredDoc;
use serde::{Deserialize, Serialize};

/// A change delivered to an `#[on_change]` handler.
///
/// Guarantees on every target: at least once, ordered per partition, new image only, and the
/// latest version of every changed document is delivered. Intermediate versions of a document
/// that changes quickly may be skipped, so handlers should act on the current state.
#[derive(Debug, Clone)]
pub enum Change<T> {
    Upsert(Doc<T>),
    Delete(Key<T>),
}

impl<T: Entity> Change<T> {
    #[doc(hidden)]
    pub fn from_raw(raw: &RawChange) -> Result<Self> {
        match &raw.doc.body {
            Some(_) => Ok(Change::Upsert(crate::table::decode(raw.doc.clone())?)),
            None => Ok(Change::Delete(Key::from_parts(raw.doc.pk.clone(), raw.doc.sk.clone()))),
        }
    }
}

/// A change as adapters deliver it.
#[derive(Debug, Clone, PartialEq)]
pub struct RawChange {
    pub table: String,
    pub doc: StoredDoc,
}

/// Which changes a handler sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeOrigin {
    /// Only writes made in this region (the default), so side effects happen once globally.
    Local,
    /// Also writes replicated from other regions, for per-region work like cache invalidation.
    Any,
}
