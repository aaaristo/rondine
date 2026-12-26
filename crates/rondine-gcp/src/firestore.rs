//! Minimal Firestore REST client (v1): batchGet, commit and runQuery, plus the typed value
//! helpers rondine needs.

use crate::rest::{ApiError, ApiResult, Rest};
use rondine::Timestamp;
use serde_json::{json, Map, Value};
use std::collections::HashMap;

pub(crate) type Fields = Map<String, Value>;

/// A document as Firestore returns it.
#[derive(Debug, Clone)]
pub(crate) struct FsDoc {
    pub name: String,
    pub fields: Fields,
    pub update_time: String,
}

impl FsDoc {
    fn from_json(v: &Value) -> Option<FsDoc> {
        Some(FsDoc {
            name: v["name"].as_str()?.to_owned(),
            fields: v["fields"].as_object().cloned().unwrap_or_default(),
            update_time: v["updateTime"].as_str().unwrap_or_default().to_owned(),
        })
    }

    /// The last path segment.
    #[cfg(feature = "pump")]
    pub fn id(&self) -> &str {
        self.name.rsplit('/').next().unwrap_or_default()
    }
}

// ------------------------------------------------------------------ values

pub(crate) fn string(s: &str) -> Value {
    json!({ "stringValue": s })
}
pub(crate) fn int(n: i64) -> Value {
    json!({ "integerValue": n.to_string() })
}
pub(crate) fn boolean(b: bool) -> Value {
    json!({ "booleanValue": b })
}
pub(crate) fn timestamp(t: Timestamp) -> Value {
    json!({ "timestampValue": t.to_string() })
}
pub(crate) fn reference(name: &str) -> Value {
    json!({ "referenceValue": name })
}

pub(crate) fn get_str<'a>(f: &'a Fields, k: &str) -> Option<&'a str> {
    f.get(k)?["stringValue"].as_str()
}
pub(crate) fn get_int(f: &Fields, k: &str) -> Option<i64> {
    let v = &f.get(k)?["integerValue"];
    v.as_str().and_then(|s| s.parse().ok()).or_else(|| v.as_i64())
}
pub(crate) fn get_bool(f: &Fields, k: &str) -> Option<bool> {
    f.get(k)?["booleanValue"].as_bool()
}
#[cfg(test)]
pub(crate) fn get_timestamp(f: &Fields, k: &str) -> Option<Timestamp> {
    Timestamp::parse_rfc3339(f.get(k)?["timestampValue"].as_str()?)
}

/// A field filter for structured queries.
pub(crate) fn filter(field: &str, op: &str, value: Value) -> Value {
    json!({ "fieldFilter": { "field": { "fieldPath": field }, "op": op, "value": value } })
}

pub(crate) fn and(filters: Vec<Value>) -> Value {
    if filters.len() == 1 {
        return filters.into_iter().next().unwrap_or(Value::Null);
    }
    json!({ "compositeFilter": { "op": "AND", "filters": filters } })
}

pub(crate) fn order(field: &str, descending: bool) -> Value {
    json!({ "field": { "fieldPath": field }, "direction": if descending { "DESCENDING" } else { "ASCENDING" } })
}

/// Whether a commit failed because a precondition no longer holds (someone else wrote
/// first, or a transaction was aborted by contention). The write should be re-evaluated.
pub(crate) fn is_contention(e: &ApiError) -> bool {
    match e.code.as_str() {
        "FAILED_PRECONDITION" | "ALREADY_EXISTS" | "ABORTED" => true,
        // a precondition on a document that is gone; a missing database is not contention
        "NOT_FOUND" => !e.message.to_lowercase().contains("database"),
        _ => e.status == 409,
    }
}

// ------------------------------------------------------------------ client

#[derive(Clone)]
pub(crate) struct Firestore {
    rest: Rest,
    /// `https://firestore.googleapis.com/v1/projects/p/databases/(default)/documents`
    url: String,
    /// `projects/p/databases/(default)/documents`
    root: String,
}

impl Firestore {
    pub fn new(rest: Rest, endpoint: &str, root: String) -> Self {
        Firestore { rest, url: format!("{endpoint}/v1/{root}"), root }
    }

    /// The full resource name of a document.
    pub fn name(&self, collection: &str, id: &str) -> String {
        format!("{}/{collection}/{id}", self.root)
    }

    /// Reads documents by name; missing ones are absent from the map.
    pub async fn batch_get(&self, names: &[String]) -> ApiResult<HashMap<String, FsDoc>> {
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let out = self.rest.post(&format!("{}:batchGet", self.url), &json!({ "documents": names })).await?;
        let mut docs = HashMap::new();
        for item in out.as_array().into_iter().flatten() {
            if let Some(d) = FsDoc::from_json(&item["found"]) {
                docs.insert(d.name.clone(), d);
            }
        }
        Ok(docs)
    }

    pub async fn get(&self, collection: &str, id: &str) -> ApiResult<Option<FsDoc>> {
        let name = self.name(collection, id);
        Ok(self.batch_get(std::slice::from_ref(&name)).await?.remove(&name))
    }

    /// Applies writes atomically. Returns the `writeResults`.
    pub async fn commit(&self, writes: Vec<Value>) -> ApiResult<Vec<Value>> {
        let out = self.rest.post(&format!("{}:commit", self.url), &json!({ "writes": writes })).await?;
        Ok(out["writeResults"].as_array().cloned().unwrap_or_default())
    }

    /// Runs a structured query against one collection.
    pub async fn run_query(&self, structured: Value) -> ApiResult<Vec<FsDoc>> {
        let out = self.rest.post(&format!("{}:runQuery", self.url), &json!({ "structuredQuery": structured })).await?;
        Ok(out.as_array().into_iter().flatten().filter_map(|r| FsDoc::from_json(&r["document"])).collect())
    }
}

/// An `update` write that replaces the whole document.
pub(crate) fn set_write(name: &str, fields: Fields, precondition: Precondition) -> Value {
    let mut w = json!({ "update": { "name": name, "fields": fields } });
    precondition.apply(&mut w);
    w
}

pub(crate) fn delete_write(name: &str, precondition: Precondition) -> Value {
    let mut w = json!({ "delete": name });
    precondition.apply(&mut w);
    w
}

/// What must hold for a write to apply.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Precondition {
    None,
    /// The document must not exist.
    Missing,
    /// The document must be unchanged since this update time.
    UpdatedAt(String),
}

impl Precondition {
    pub fn of(doc: Option<&FsDoc>) -> Self {
        match doc {
            Some(d) => Precondition::UpdatedAt(d.update_time.clone()),
            None => Precondition::Missing,
        }
    }

    fn apply(&self, w: &mut Value) {
        match self {
            Precondition::None => {}
            Precondition::Missing => w["currentDocument"] = json!({ "exists": false }),
            Precondition::UpdatedAt(t) => w["currentDocument"] = json!({ "updateTime": t }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_and_writes() {
        let mut f = Fields::new();
        f.insert("s".into(), string("x"));
        f.insert("n".into(), int(-42));
        f.insert("b".into(), boolean(true));
        f.insert("t".into(), timestamp(Timestamp::from_millis(1_766_534_400_123)));
        assert_eq!(get_str(&f, "s"), Some("x"));
        assert_eq!(get_int(&f, "n"), Some(-42));
        assert_eq!(get_bool(&f, "b"), Some(true));
        assert_eq!(get_timestamp(&f, "t"), Some(Timestamp::from_millis(1_766_534_400_123)));
        assert_eq!(f["t"]["timestampValue"], "2025-12-24T00:00:00.123Z");
        let w = set_write("projects/p/databases/(default)/documents/c/d", f, Precondition::Missing);
        assert_eq!(w["currentDocument"]["exists"], false);
        let w = delete_write("n", Precondition::UpdatedAt("2026-01-01T00:00:00.000001Z".into()));
        assert_eq!(w["currentDocument"]["updateTime"], "2026-01-01T00:00:00.000001Z");
        assert_eq!(and(vec![filter("a", "EQUAL", int(1))])["fieldFilter"]["op"], "EQUAL");
        assert_eq!(and(vec![filter("a", "EQUAL", int(1)), filter("b", "EQUAL", int(2))])["compositeFilter"]["filters"].as_array().map(Vec::len), Some(2));
    }
}
