//! What version 2026-07-28 wants repeated as headers: the tool's name, and inputs that its schema marks with
//! `x-mcp-header`.

use base64::prelude::{Engine, BASE64_STANDARD};
use rondine::{Error, Result};
use serde_json::Value;

const MARK: &str = "x-mcp-header";
/// The largest integer that JavaScript can hold exactly.
const SAFE: i64 = (1 << 53) - 1;

/// An input that is also a header: `Mcp-Param-<name>`, and where it is.
#[derive(Debug, PartialEq)]
pub(crate) struct Param {
    pub name: String,
    path: Vec<String>,
}

/// The marked inputs of a schema, or why the tool must not be used.
pub(crate) fn params(schema: &Value) -> std::result::Result<Vec<Param>, String> {
    let mut found = Vec::new();
    walk(schema, Some(&mut Vec::new()), &mut found)?;
    Ok(found)
}

/// `path` is `None` where a property can't be reached through `properties` alone.
fn walk(v: &Value, mut path: Option<&mut Vec<String>>, found: &mut Vec<Param>) -> std::result::Result<(), String> {
    let o = match v {
        Value::Object(o) => o,
        Value::Array(a) => return a.iter().try_for_each(|v| walk(v, None, found)),
        _ => return Ok(()),
    };
    if let Some(name) = o.get(MARK) {
        let name = name.as_str().filter(|n| !n.is_empty() && n.bytes().all(token)).ok_or(format!("a `{MARK}` is not a header name"))?;
        let path = path.as_deref().filter(|p| !p.is_empty()).ok_or(format!("`{MARK}: {name}` is at a place where it isn't allowed"))?;
        let primitive = |t: &Value| matches!(t.as_str(), Some("string" | "integer" | "boolean"));
        let fits = match o.get("type") {
            Some(Value::Array(types)) => types.iter().any(primitive) && types.iter().all(|t| primitive(t) || t == "null"),
            Some(t) => primitive(t),
            None => false,
        };
        if !fits {
            return Err(format!("`{MARK}: {name}` is not a string, an integer or a boolean"));
        }
        if found.iter().any(|p| p.name.eq_ignore_ascii_case(name)) {
            return Err(format!("`{MARK}: {name}` is there twice"));
        }
        found.push(Param { name: name.to_owned(), path: path.clone() });
    }
    for (k, v) in o {
        match (k.as_str(), v) {
            ("properties", Value::Object(all)) => {
                for (name, v) in all {
                    match path.as_deref_mut() {
                        Some(p) => {
                            p.push(name.clone());
                            walk(v, Some(p), found)?;
                            p.pop();
                        }
                        None => walk(v, None, found)?,
                    }
                }
            }
            // values, not schemas
            (MARK | "default" | "const" | "enum" | "examples", _) => {}
            _ => walk(v, None, found)?,
        }
    }
    Ok(())
}

fn token(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

impl Param {
    /// The header's value for this input; `None` if it isn't there.
    pub fn value(&self, input: &Value) -> Result<Option<String>> {
        let found = self.path.iter().try_fold(input, |v, name| v.get(name));
        let text = match found {
            None | Some(Value::Null) => return Ok(None),
            Some(Value::String(s)) => s.clone(),
            Some(Value::Bool(b)) => b.to_string(),
            Some(Value::Number(n)) => match n.as_i64().or_else(|| n.as_f64().filter(|f| f.fract() == 0.0 && f.abs() <= SAFE as f64).map(|f| f as i64)) {
                Some(i) if (-SAFE..=SAFE).contains(&i) => i.to_string(),
                _ => return Err(self.wrong()),
            },
            Some(_) => return Err(self.wrong()),
        };
        Ok(Some(encode(&text)))
    }

    fn wrong(&self) -> Error {
        Error::invalid(format!("the input `{}` has to be a string, an integer up to 2^53 or a boolean", self.path.join(".")))
    }
}

/// As it is if a header can hold it, or else in Base64.
pub(crate) fn encode(text: &str) -> String {
    let plain = text.bytes().all(|b| (0x20..0x7f).contains(&b) || b == b'\t') && text.trim() == text && !(text.starts_with("=?base64?") && text.ends_with("?="));
    if plain { text.to_owned() } else { format!("=?base64?{}?=", BASE64_STANDARD.encode(text)) }
}

/// The opposite. `None` if it isn't valid.
#[cfg(feature = "server")]
pub(crate) fn decode(value: &str) -> Option<String> {
    match value.strip_prefix("=?base64?").and_then(|v| v.strip_suffix("?=")) {
        Some(coded) => String::from_utf8(BASE64_STANDARD.decode(coded).ok()?).ok(),
        None => Some(value.to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn values() {
        // the examples of the specification
        for (text, want) in [
            ("us-west1", "us-west1"),
            ("Hello, 世界", "=?base64?SGVsbG8sIOS4lueVjA==?="),
            (" padded ", "=?base64?IHBhZGRlZCA=?="),
            ("line1\nline2", "=?base64?bGluZTEKbGluZTI=?="),
            ("=?base64?literal?=", "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?="),
        ] {
            assert_eq!(encode(text), want);
        }
    }

    #[test]
    fn marked_inputs() {
        let schema = json!({"type": "object", "properties": {
            "region": {"type": "string", "x-mcp-header": "Region"},
            "at": {"type": "object", "properties": {"line": {"type": ["integer", "null"], "x-mcp-header": "Line"}}},
            "properties": {"type": "boolean", "x-mcp-header": "Flag", "default": {"x-mcp-header": 1}},
        }});
        let all = params(&schema).unwrap();
        let get = |input: Value| {
            let mut v: Vec<_> = all.iter().filter_map(|p| Some((p.name.as_str(), p.value(&input).unwrap()?))).collect();
            v.sort();
            v
        };
        assert_eq!(get(json!({"region": "eu", "at": {"line": 42.0}, "properties": false})), [("Flag", "false".into()), ("Line", "42".into()), ("Region", "eu".to_owned())]);
        assert_eq!(get(json!({"region": null, "at": 3})), []);
        let region = all.iter().find(|p| p.name == "Region").unwrap();
        for wrong in [json!(1.5), json!(9_007_199_254_740_992_i64), json!(1e300), json!(["a"])] {
            assert!(region.value(&json!({ "region": wrong })).is_err());
        }
    }

    #[test]
    fn marks_that_make_a_tool_invalid() {
        let p = |v: Value| json!({"type": "object", "properties": v});
        for wrong in [
            p(json!({"a": {"type": "string", "x-mcp-header": ""}})),
            p(json!({"a": {"type": "string", "x-mcp-header": "A\r\nB"}})),
            p(json!({"a": {"type": "string", "x-mcp-header": 1}})),
            p(json!({"a": {"type": "number", "x-mcp-header": "A"}})),
            p(json!({"a": {"x-mcp-header": "A"}})),
            p(json!({"a": {"type": "string", "x-mcp-header": "A"}, "b": {"type": "string", "x-mcp-header": "a"}})),
            p(json!({"a": {"type": "array", "items": {"type": "string", "x-mcp-header": "A"}}})),
            json!({"type": "object", "x-mcp-header": "A"}),
            json!({"type": "object", "anyOf": [p(json!({"a": {"type": "string", "x-mcp-header": "A"}}))]}),
            json!({"type": "object", "$defs": {"a": {"type": "string", "x-mcp-header": "A"}}}),
        ] {
            assert!(params(&wrong).is_err(), "{wrong}");
        }
    }
}
