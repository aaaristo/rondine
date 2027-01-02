//! What applying an object would change.

use serde_json::{Map, Value};

/// Fields that the API server writes on its own.
const VOLATILE: [&str; 5] = ["managedFields", "resourceVersion", "generation", "creationTimestamp", "uid"];

/// What differs between the object in the cluster and what it would become: `spec.replicas: 1 → 2`.
pub(super) fn changes(live: &Value, next: &Value) -> Vec<String> {
    let mut out = Vec::new();
    walk("", &strip(live), &strip(next), &mut out);
    out
}

fn strip(v: &Value) -> Value {
    let mut v = v.clone();
    if let Some(top) = v.as_object_mut() {
        top.remove("status");
        if let Some(meta) = top.get_mut("metadata").and_then(Value::as_object_mut) {
            VOLATILE.iter().for_each(|k| drop(meta.remove(*k)));
        }
    }
    v
}

fn walk(path: &str, a: &Value, b: &Value, out: &mut Vec<String>) {
    if a == b {
        return;
    }
    let at = |k: &str| if path.is_empty() { k.to_owned() } else { format!("{path}.{k}") };
    let empty = Map::new();
    match (a, b) {
        (Value::Object(x), Value::Object(_)) | (Value::Object(x), Value::Null) => {
            let y = b.as_object().unwrap_or(&empty);
            for k in x.keys().chain(y.keys().filter(|k| !x.contains_key(*k))) {
                walk(&at(k), x.get(k).unwrap_or(&Value::Null), y.get(k).unwrap_or(&Value::Null), out);
            }
        }
        (Value::Null, Value::Object(y)) if !y.is_empty() => y.iter().for_each(|(k, v)| walk(&at(k), &Value::Null, v, out)),
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
            x.iter().zip(y).enumerate().for_each(|(i, (x, y))| walk(&format!("{path}[{i}]"), x, y, out));
        }
        _ => out.push(format!("{path}: {} → {}", short(a), short(b))),
    }
}

fn short(v: &Value) -> String {
    let text = match v {
        Value::Null => "none".to_owned(),
        // what a certificate says can't be read
        Value::String(s) if s.contains("-----BEGIN CERTIFICATE") => return "a certificate".to_owned(),
        Value::String(s) => s.replace('\n', " "),
        v => v.to_string(),
    };
    if text.chars().count() <= 40 { text } else { text.chars().take(39).chain(['…']).collect() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn names_the_fields_that_change() {
        let live = json!({ "metadata": { "uid": "1", "labels": { "a": "1" } }, "spec": { "replicas": 1, "list": [{ "x": 1 }, { "x": 2 }] }, "status": { "ready": 1 } });
        assert!(changes(&live, &live).is_empty());
        let next = json!({ "metadata": { "uid": "2", "labels": { "a": "1", "b": "2" } }, "spec": { "replicas": 2, "list": [{ "x": 1 }, { "x": 3 }] } });
        assert_eq!(changes(&live, &next), ["metadata.labels.b: none → 2", "spec.list[1].x: 2 → 3", "spec.replicas: 1 → 2"]);
        assert_eq!(changes(&json!({ "data": { "k": "v" } }), &json!({})), ["data.k: v → none"]);
        let pem = json!({ "data": { "k": "\n-----BEGIN CERTIFICATE-----\nabc" } });
        assert_eq!(changes(&json!({}), &pem), ["data.k: none → a certificate"]);
    }
}
