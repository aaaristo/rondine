//! Server-side field updates: conditions, `set` and atomic `add`, without reading the document
//! first. `Table::patch` builds them; adapters run them natively (DynamoDB update expressions,
//! Cosmos DB partial updates, a Durable Object or SQLite transaction, ...).
//!
//! ```ignore
//! ctx.table::<Account>()
//!     .patch(&Account::key(&id))
//!     .when(field!(Account::status).eq(&Status::Active))
//!     .add(field!(Account::credits), -5)
//!     .set(field!(Account::last_charge), &ctx.now())
//!     .await?;   // Err(PreconditionFailed) if the account is not active
//! ```
//!
//! Only top-level fields that are not part of a key, an index or the TTL can be patched, so a
//! patch never moves a document or its index entries. Use `Table::update` for those.

use crate::error::{Error, Result};
use serde::Serialize;
use serde_json::Value;
use std::cmp::Ordering;
use std::marker::PhantomData;

/// A top-level field of entity `T` with type `V`, by its serialized name. Get one with
/// `field!(Order::status)`; `#[derive(Entity)]` generates them.
pub struct Field<T, V, K = Patchable> {
    name: &'static str,
    /// The start of the sort key of documents that have the field, in a table with several kinds.
    kind: Option<&'static str>,
    _t: PhantomData<FieldMarker<T, V, K>>,
}

/// Keeps `Field` `Send`, `Sync` and covariant whatever `T`, `V` and `K` are.
type FieldMarker<T, V, K> = fn() -> (T, V, K);

impl<T, V, K> Clone for Field<T, V, K> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<T, V, K> Copy for Field<T, V, K> {}

/// Marks fields a patch may change.
pub struct Patchable;
/// Marks key, index and TTL fields: usable in conditions, never changed by a patch.
pub struct KeyField;

/// Marks encrypted fields: a patch can set them, and check whether they exist.
pub struct EncryptedField;

/// Implemented for fields that a condition can compare.
#[diagnostic::on_unimplemented(
    message = "an encrypted field can't be compared",
    note = "the table only has its ciphertext, which is different every time"
)]
pub trait Comparable {}
impl Comparable for Patchable {}
impl Comparable for KeyField {}

/// Implemented for fields a patch may change.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is a key, index or TTL field, which a patch can't change",
    label = "a patch only changes plain fields",
    note = "use `Table::update` to change key, index or TTL fields"
)]
pub trait CanPatch {}
impl<T, V> CanPatch for Field<T, V, Patchable> {}
impl<T, V> CanPatch for Field<T, V, EncryptedField> {}

impl<T, V, K> Field<T, V, K> {
    #[doc(hidden)]
    pub const fn new(name: &'static str) -> Self {
        Field { name, kind: None, _t: PhantomData }
    }
    #[doc(hidden)]
    pub const fn of_kind(name: &'static str, kind: &'static str) -> Self {
        Field { name, kind: Some(kind), _t: PhantomData }
    }

    pub(crate) fn kind(&self) -> Option<&'static str> {
        self.kind
    }

    /// The serialized (JSON) field name.
    pub fn name(&self) -> &'static str {
        self.name
    }

    fn test(self, test: FieldTest) -> Cond<T> {
        Cond { cond: FieldCondition { field: self.name.to_owned(), test }, kind: self.kind, _t: PhantomData }
    }

    /// The field exists (and may be `null`).
    pub fn exists(self) -> Cond<T> {
        self.test(FieldTest::Exists)
    }
    /// The field is absent.
    pub fn missing(self) -> Cond<T> {
        self.test(FieldTest::Missing)
    }
}

impl<T, V: Serialize, K: Comparable> Field<T, V, K> {
    fn cmp(self, value: &V, make: fn(Value) -> FieldTest) -> Cond<T> {
        match serde_json::to_value(value) {
            Ok(v) => self.test(make(v)),
            Err(e) => Cond::invalid(format!("{}: value does not serialize: {e}", self.name)),
        }
    }
    pub fn eq(self, value: &V) -> Cond<T> {
        self.cmp(value, FieldTest::Eq)
    }
    pub fn ne(self, value: &V) -> Cond<T> {
        self.cmp(value, FieldTest::Ne)
    }
    pub fn lt(self, value: &V) -> Cond<T> {
        self.cmp(value, FieldTest::Lt)
    }
    pub fn le(self, value: &V) -> Cond<T> {
        self.cmp(value, FieldTest::Le)
    }
    pub fn gt(self, value: &V) -> Cond<T> {
        self.cmp(value, FieldTest::Gt)
    }
    pub fn ge(self, value: &V) -> Cond<T> {
        self.cmp(value, FieldTest::Ge)
    }
}

/// A condition on a document of type `T`, for [`crate::table::Patch::when`].
pub struct Cond<T> {
    cond: FieldCondition,
    pub(crate) kind: Option<&'static str>,
    _t: PhantomData<fn() -> T>,
}

impl<T> Cond<T> {
    fn invalid(msg: String) -> Self {
        Cond { cond: FieldCondition { field: String::new(), test: FieldTest::Invalid(msg) }, kind: None, _t: PhantomData }
    }
    #[doc(hidden)]
    pub fn into_inner(self) -> FieldCondition {
        self.cond
    }
}

/// Integer field types `add` works on. Values are stored as JSON numbers.
pub trait Counter {}
impl Counter for i64 {}
impl Counter for i32 {}
impl Counter for u64 {}
impl Counter for u32 {}
impl Counter for Option<i64> {}
impl Counter for Option<i32> {}
impl Counter for Option<u64> {}
impl Counter for Option<u32> {}

// ------------------------------------------------------------------------- store side

/// A condition as adapters receive it.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldCondition {
    pub field: String,
    pub test: FieldTest,
}

/// What a condition tests. Every comparison with a missing field is false (as in DynamoDB and
/// Cosmos DB); test absence with `Missing`. `Lt`/`Le`/`Gt`/`Ge` compare two numbers or two
/// strings (by UTF-8 bytes); any other pair is false.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldTest {
    Eq(Value),
    Ne(Value),
    Lt(Value),
    Le(Value),
    Gt(Value),
    Ge(Value),
    Exists,
    Missing,
    #[doc(hidden)]
    Invalid(String),
}

/// A server-side update of one live document, as adapters receive it.
///
/// Contract (checked by `rondine-conformance`):
/// - fails with `NotFound` if no live document exists
/// - fails with `PreconditionFailed`, changing nothing, unless every condition holds
/// - `set` replaces a top-level field; `add` adds to an integer field, a missing field counting
///   as 0; `add` on a field that holds anything but an integer fails with `Invalid`
/// - the whole patch is atomic, and concurrent patches never lose an `add`
/// - the new version gets fresh metadata (etag, HLC version, origin) and reaches the change feed
///   like any write; index entries and the expiry are unchanged (patched fields never feed them)
/// - the patched document must stay within [`crate::limits::MAX_DOC_BYTES`] (`LimitExceeded`)
#[derive(Debug, Clone, PartialEq)]
pub struct PatchOp {
    pub table: String,
    pub pk: String,
    pub sk: String,
    pub conditions: Vec<FieldCondition>,
    pub set: Vec<(String, Value)>,
    pub add: Vec<(String, i64)>,
    /// Goes into the new version's [`crate::entity::Meta::trace`].
    pub trace: Option<String>,
}

impl PatchOp {
    /// Whether every condition holds for `body`.
    pub fn check(&self, body: &Value) -> bool {
        self.conditions.iter().all(|c| holds(body.get(&c.field), &c.test))
    }

    /// Checks the conditions and applies the changes to `body`, for adapters that run patches
    /// in a transaction (or under an etag) rather than natively.
    pub fn apply(&self, body: &Value) -> Result<Value> {
        if !self.check(body) {
            return Err(Error::precondition_failed(format!("{}: patch condition failed", self.table)));
        }
        let mut out = body.clone();
        let map = out
            .as_object_mut()
            .ok_or_else(|| Error::internal(format!("{}: stored document is not an object", self.table)))?;
        for (field, value) in &self.set {
            map.insert(field.clone(), value.clone());
        }
        for (field, n) in &self.add {
            let current = match map.get(field) {
                None | Some(Value::Null) => 0,
                Some(v) => v.as_i64().ok_or_else(|| {
                    Error::invalid(format!("{}: `{field}` is not an integer, so `add` can't change it", self.table))
                })?,
            };
            let next = current
                .checked_add(*n)
                .ok_or_else(|| Error::invalid(format!("{}: `{field}` would overflow", self.table)))?;
            map.insert(field.clone(), Value::from(next));
        }
        Ok(out)
    }
}

fn holds(value: Option<&Value>, test: &FieldTest) -> bool {
    match (test, value) {
        (FieldTest::Exists, v) => v.is_some(),
        (FieldTest::Missing, v) => v.is_none(),
        (FieldTest::Invalid(_), _) => false,
        (_, None) => false,
        (FieldTest::Eq(want), Some(v)) => json_eq(v, want),
        (FieldTest::Ne(want), Some(v)) => !json_eq(v, want),
        (FieldTest::Lt(w), Some(v)) => order(v, w) == Some(Ordering::Less),
        (FieldTest::Le(w), Some(v)) => matches!(order(v, w), Some(Ordering::Less | Ordering::Equal)),
        (FieldTest::Gt(w), Some(v)) => order(v, w) == Some(Ordering::Greater),
        (FieldTest::Ge(w), Some(v)) => matches!(order(v, w), Some(Ordering::Greater | Ordering::Equal)),
    }
}

/// JSON equality with numbers compared by value (`1` equals `1.0`).
fn json_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        _ => a == b,
    }
}

fn order(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64()?.partial_cmp(&y.as_f64()?),
        (Value::String(x), Value::String(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn op(conditions: Vec<FieldCondition>, set: Vec<(&str, Value)>, add: Vec<(&str, i64)>) -> PatchOp {
        PatchOp {
            table: "t".into(),
            pk: "p".into(),
            sk: String::new(),
            conditions,
            set: set.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            add: add.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            trace: None,
        }
    }
    fn c(field: &str, test: FieldTest) -> FieldCondition {
        FieldCondition { field: field.into(), test }
    }

    #[test]
    fn conditions() {
        let body = json!({"n": 3, "s": "b", "z": null});
        let ok = |t: FieldCondition| op(vec![t], vec![], vec![]).check(&body);
        assert!(ok(c("n", FieldTest::Eq(json!(3.0)))));
        assert!(ok(c("n", FieldTest::Lt(json!(4)))));
        assert!(ok(c("s", FieldTest::Gt(json!("a")))));
        assert!(!ok(c("s", FieldTest::Gt(json!(1)))), "string vs number is false");
        assert!(!ok(c("gone", FieldTest::Ne(json!(1)))), "comparisons with a missing field are false");
        assert!(ok(c("gone", FieldTest::Missing)));
        assert!(ok(c("z", FieldTest::Exists)), "null counts as present");
    }

    #[test]
    fn apply() {
        let body = json!({"n": 3, "s": "b"});
        let out = op(vec![], vec![("s", json!("c"))], vec![("n", 2), ("m", -1)]).apply(&body).unwrap();
        assert_eq!(out, json!({"n": 5, "s": "c", "m": -1}));
        let e = op(vec![c("n", FieldTest::Eq(json!(9)))], vec![], vec![]).apply(&body).unwrap_err();
        assert_eq!(e.kind(), crate::ErrorKind::PreconditionFailed);
        let e = op(vec![], vec![], vec![("s", 1)]).apply(&body).unwrap_err();
        assert_eq!(e.kind(), crate::ErrorKind::Invalid);
    }
}
