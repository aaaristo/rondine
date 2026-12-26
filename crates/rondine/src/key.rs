use crate::{id::Ulid, time::Timestamp};
use std::fmt;
use std::marker::PhantomData;

/// A value that can be part of a partition key, sort key or index key.
///
/// The encoding preserves order: if `a < b` then `a.key_part() < b.key_part()`
/// as strings, so sort-key range queries behave the same on every store.
/// Derive it for newtypes and unit enums with `#[derive(KeyPart)]`.
pub trait KeyPart {
    fn key_part(&self) -> String;
}

impl KeyPart for str {
    fn key_part(&self) -> String {
        self.to_owned()
    }
}
impl KeyPart for String {
    fn key_part(&self) -> String {
        self.clone()
    }
}
impl<T: KeyPart + ?Sized> KeyPart for &T {
    fn key_part(&self) -> String {
        (**self).key_part()
    }
}
impl KeyPart for Ulid {
    fn key_part(&self) -> String {
        self.to_string()
    }
}
impl KeyPart for bool {
    fn key_part(&self) -> String {
        if *self { "1" } else { "0" }.to_owned()
    }
}
impl KeyPart for u64 {
    fn key_part(&self) -> String {
        format!("{self:020}")
    }
}
impl KeyPart for u32 {
    fn key_part(&self) -> String {
        format!("{self:010}")
    }
}
impl KeyPart for i64 {
    fn key_part(&self) -> String {
        // flip the sign bit so negative numbers sort before positive ones
        format!("{:020}", (*self as u64) ^ (1u64 << 63))
    }
}
impl KeyPart for i32 {
    fn key_part(&self) -> String {
        format!("{:010}", (*self as u32) ^ (1u32 << 31))
    }
}
impl KeyPart for Timestamp {
    fn key_part(&self) -> String {
        self.as_millis().key_part()
    }
}

/// The full key of one document: partition key plus sort key.
/// Built by generated helpers such as `Order::key(&customer_id, &order_id)`.
pub struct Key<T> {
    pk: String,
    sk: String,
    _t: PhantomData<fn() -> T>,
}

impl<T> Key<T> {
    #[doc(hidden)]
    pub fn from_parts(pk: String, sk: String) -> Self {
        Key { pk, sk, _t: PhantomData }
    }
    pub fn partition_key(&self) -> &str {
        &self.pk
    }
    pub fn sort_key(&self) -> &str {
        &self.sk
    }
}

impl<T> Clone for Key<T> {
    fn clone(&self) -> Self {
        Key::from_parts(self.pk.clone(), self.sk.clone())
    }
}
impl<T> PartialEq for Key<T> {
    fn eq(&self, o: &Self) -> bool {
        self.pk == o.pk && self.sk == o.sk
    }
}
impl<T> Eq for Key<T> {}
impl<T> fmt::Debug for Key<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Key({:?}, {:?})", self.pk, self.sk)
    }
}
impl<T> fmt::Display for Key<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.sk.is_empty() {
            write!(f, "{}", self.pk)
        } else {
            write!(f, "{}/{}", self.pk, self.sk)
        }
    }
}

/// One partition of a table, for queries and atomic batches: `Order::partition(&cid)`.
pub struct Partition<T> {
    pk: String,
    _t: PhantomData<fn() -> T>,
}

impl<T> Partition<T> {
    #[doc(hidden)]
    pub fn from_key(pk: String) -> Self {
        Partition { pk, _t: PhantomData }
    }
    pub fn partition_key(&self) -> &str {
        &self.pk
    }
}
impl<T> Clone for Partition<T> {
    fn clone(&self) -> Self {
        Partition::from_key(self.pk.clone())
    }
}
impl<T> fmt::Debug for Partition<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Partition({:?})", self.pk)
    }
}

/// One partition of a declared secondary index: `Order::by_status(&OrderStatus::Pending)`.
/// Index queries are eventually consistent on every target.
pub struct IndexPartition<T> {
    index: &'static str,
    pk: String,
    _t: PhantomData<fn() -> T>,
}

impl<T> IndexPartition<T> {
    #[doc(hidden)]
    pub fn from_key(index: &'static str, pk: String) -> Self {
        IndexPartition { index, pk, _t: PhantomData }
    }
    pub fn index(&self) -> &'static str {
        self.index
    }
    pub fn partition_key(&self) -> &str {
        &self.pk
    }
}
impl<T> Clone for IndexPartition<T> {
    fn clone(&self) -> Self {
        IndexPartition::from_key(self.index, self.pk.clone())
    }
}

/// A condition on the sort key (or index sort key) of a query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SortKey {
    Eq(String),
    Lt(String),
    Le(String),
    Gt(String),
    Ge(String),
    /// Inclusive on both ends.
    Between(String, String),
    BeginsWith(String),
}

impl SortKey {
    pub fn eq(v: &(impl KeyPart + ?Sized)) -> Self {
        SortKey::Eq(v.key_part())
    }
    pub fn lt(v: &(impl KeyPart + ?Sized)) -> Self {
        SortKey::Lt(v.key_part())
    }
    pub fn le(v: &(impl KeyPart + ?Sized)) -> Self {
        SortKey::Le(v.key_part())
    }
    pub fn gt(v: &(impl KeyPart + ?Sized)) -> Self {
        SortKey::Gt(v.key_part())
    }
    pub fn ge(v: &(impl KeyPart + ?Sized)) -> Self {
        SortKey::Ge(v.key_part())
    }
    pub fn between(low: &(impl KeyPart + ?Sized), high: &(impl KeyPart + ?Sized)) -> Self {
        SortKey::Between(low.key_part(), high.key_part())
    }
    pub fn begins_with(prefix: &(impl KeyPart + ?Sized)) -> Self {
        SortKey::BeginsWith(prefix.key_part())
    }

    /// Reference semantics, used by adapters without native support and by tests.
    pub fn matches(&self, sk: &str) -> bool {
        match self {
            SortKey::Eq(v) => sk == v,
            SortKey::Lt(v) => sk < v.as_str(),
            SortKey::Le(v) => sk <= v.as_str(),
            SortKey::Gt(v) => sk > v.as_str(),
            SortKey::Ge(v) => sk >= v.as_str(),
            SortKey::Between(a, b) => sk >= a.as_str() && sk <= b.as_str(),
            SortKey::BeginsWith(p) => sk.starts_with(p.as_str()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_encoding_preserves_order() {
        let vals = [i64::MIN, -5, -1, 0, 1, 42, i64::MAX];
        let enc: Vec<_> = vals.iter().map(|v| v.key_part()).collect();
        let mut sorted = enc.clone();
        sorted.sort();
        assert_eq!(enc, sorted);
        let t = [Timestamp::from_millis(-10), Timestamp::from_millis(5), Timestamp::from_millis(99_999)];
        let enc: Vec<_> = t.iter().map(|v| v.key_part()).collect();
        let mut sorted = enc.clone();
        sorted.sort();
        assert_eq!(enc, sorted);
    }
}
