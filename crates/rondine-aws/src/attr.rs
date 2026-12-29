//! Item layout in DynamoDB and conversions between JSON, SDK attribute values and the
//! DynamoDB JSON that Lambda stream events carry.

use aws_sdk_dynamodb::types::AttributeValue as Av;
use base64::Engine;
use rondine::entity::{Hlc, IndexKey, Meta};
use rondine::store::StoredDoc;
use rondine::{Error, Result, Timestamp};
use serde_json::{Map, Value};
use std::collections::HashMap;

pub type Item = HashMap<String, Av>;

pub const PK: &str = "_rn_pk";
pub const SK: &str = "_rn_sk";
pub const ETAG: &str = "_rn_etag";
pub const HLC_MS: &str = "_rn_hlc_ms";
pub const HLC_C: &str = "_rn_hlc_c";
pub const ORIGIN: &str = "_rn_origin";
pub const UPDATED: &str = "_rn_upd";
pub const TRACE: &str = "_rn_trace";
pub const DELETED: &str = "_rn_del";
/// Epoch seconds, the attribute DynamoDB TTL deletes on (eventually).
pub const EXP: &str = "_rn_exp";
/// Epoch milliseconds, used to hide expired items immediately.
pub const EXP_MS: &str = "_rn_exp_ms";

pub fn idx_pk(index: &str) -> String {
    format!("_rn_i_{index}_pk")
}
pub fn idx_sk(index: &str) -> String {
    format!("_rn_i_{index}_sk")
}
/// GSI name for a logical index (DynamoDB index names need at least 3 characters).
pub fn gsi_name(index: &str) -> String {
    format!("rn_{index}")
}
/// DynamoDB key attributes cannot be empty strings, so sort keys get a `#` prefix.
/// It is the same for every value, so ordering is unchanged.
pub fn sk_value(sk: &str) -> String {
    format!("#{sk}")
}

pub fn json_to_av(v: &Value) -> Av {
    match v {
        Value::Null => Av::Null(true),
        Value::Bool(b) => Av::Bool(*b),
        Value::Number(n) => Av::N(n.to_string()),
        Value::String(s) => Av::S(s.clone()),
        Value::Array(a) => Av::L(a.iter().map(json_to_av).collect()),
        Value::Object(o) => Av::M(o.iter().map(|(k, v)| (k.clone(), json_to_av(v))).collect()),
    }
}

fn number(n: &str) -> Result<Value> {
    serde_json::from_str::<serde_json::Number>(n)
        .map(Value::Number)
        .map_err(|_| Error::internal(format!("DynamoDB number `{n}` does not fit JSON")))
}

pub fn av_to_json(a: &Av) -> Result<Value> {
    Ok(match a {
        Av::S(s) => Value::String(s.clone()),
        Av::N(n) => number(n)?,
        Av::Bool(b) => Value::Bool(*b),
        Av::Null(_) => Value::Null,
        Av::L(l) => Value::Array(l.iter().map(av_to_json).collect::<Result<_>>()?),
        Av::M(m) => Value::Object(m.iter().map(|(k, v)| Ok((k.clone(), av_to_json(v)?))).collect::<Result<Map<_, _>>>()?),
        Av::Ss(ss) => Value::Array(ss.iter().cloned().map(Value::String).collect()),
        Av::Ns(ns) => Value::Array(ns.iter().map(|n| number(n)).collect::<Result<_>>()?),
        Av::B(b) => Value::String(base64::engine::general_purpose::STANDARD.encode(b.as_ref())),
        Av::Bs(bs) => Value::Array(
            bs.iter().map(|b| Value::String(base64::engine::general_purpose::STANDARD.encode(b.as_ref()))).collect(),
        ),
        _ => return Err(Error::internal("unsupported DynamoDB attribute type")),
    })
}

/// DynamoDB JSON (`{"S": "x"}`, `{"N": "1"}`, ...) as found in Lambda stream events.
pub fn ddb_json_to_av(v: &Value) -> Result<Av> {
    let bad = || Error::internal(format!("malformed DynamoDB JSON: {v}"));
    let obj = v.as_object().ok_or_else(bad)?;
    let (k, inner) = obj.iter().next().ok_or_else(bad)?;
    let strings = |x: &Value| -> Result<Vec<String>> {
        x.as_array().ok_or_else(bad)?.iter().map(|s| s.as_str().map(str::to_owned).ok_or_else(bad)).collect()
    };
    let b64 = |s: &str| -> Result<aws_sdk_dynamodb::primitives::Blob> {
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .map(aws_sdk_dynamodb::primitives::Blob::new)
            .map_err(|_| bad())
    };
    Ok(match k.as_str() {
        "S" => Av::S(inner.as_str().ok_or_else(bad)?.to_owned()),
        "N" => Av::N(inner.as_str().ok_or_else(bad)?.to_owned()),
        "BOOL" => Av::Bool(inner.as_bool().ok_or_else(bad)?),
        "NULL" => Av::Null(true),
        "L" => Av::L(inner.as_array().ok_or_else(bad)?.iter().map(ddb_json_to_av).collect::<Result<_>>()?),
        "M" => Av::M(
            inner
                .as_object()
                .ok_or_else(bad)?
                .iter()
                .map(|(k, v)| Ok((k.clone(), ddb_json_to_av(v)?)))
                .collect::<Result<_>>()?,
        ),
        "SS" => Av::Ss(strings(inner)?),
        "NS" => Av::Ns(strings(inner)?),
        "B" => Av::B(b64(inner.as_str().ok_or_else(bad)?)?),
        "BS" => Av::Bs(strings(inner)?.iter().map(|s| b64(s)).collect::<Result<_>>()?),
        _ => return Err(bad()),
    })
}

pub fn ddb_json_to_item(v: &Value) -> Result<Item> {
    v.as_object()
        .ok_or_else(|| Error::internal("stream image is not an object"))?
        .iter()
        .map(|(k, v)| Ok((k.clone(), ddb_json_to_av(v)?)))
        .collect()
}

/// The full item for a document version. `body: None` writes a tombstone.
pub fn build_item(
    pk: &str,
    sk: &str,
    body: Option<&Value>,
    meta: &Meta,
    indexes: &[IndexKey],
    expires_at: Option<Timestamp>,
) -> Result<Item> {
    let mut item = Item::new();
    if let Some(body) = body {
        let Value::Object(fields) = body else { return Err(Error::internal("document body is not an object")) };
        for (k, v) in fields {
            item.insert(k.clone(), json_to_av(v));
        }
        for ik in indexes {
            item.insert(idx_pk(&ik.index), Av::S(ik.pk.clone()));
            item.insert(idx_sk(&ik.index), Av::S(sk_value(&ik.sk)));
        }
    }
    item.insert(PK.into(), Av::S(pk.to_owned()));
    item.insert(SK.into(), Av::S(sk_value(sk)));
    item.insert(ETAG.into(), Av::S(meta.etag.clone()));
    item.insert(HLC_MS.into(), Av::N(meta.version.millis.to_string()));
    item.insert(HLC_C.into(), Av::N(meta.version.counter.to_string()));
    item.insert(ORIGIN.into(), Av::S(meta.origin.clone()));
    item.insert(UPDATED.into(), Av::N(meta.updated_at.as_millis().to_string()));
    item.insert(DELETED.into(), Av::Bool(meta.deleted));
    if let Some(t) = &meta.trace {
        item.insert(TRACE.into(), Av::S(t.clone()));
    }
    if let Some(exp) = expires_at {
        item.insert(EXP.into(), Av::N((exp.as_millis().div_euclid(1000)).to_string()));
        item.insert(EXP_MS.into(), Av::N(exp.as_millis().to_string()));
    }
    Ok(item)
}

fn s<'a>(item: &'a Item, k: &str) -> Result<&'a str> {
    match item.get(k) {
        Some(Av::S(v)) => Ok(v),
        _ => Err(Error::internal(format!("item is missing `{k}`"))),
    }
}

fn n(item: &Item, k: &str) -> Result<i64> {
    match item.get(k) {
        Some(Av::N(v)) => v.parse().map_err(|_| Error::internal(format!("`{k}` is not an integer"))),
        _ => Err(Error::internal(format!("item is missing `{k}`"))),
    }
}

pub fn is_live(item: &Item, now: Timestamp) -> bool {
    let deleted = matches!(item.get(DELETED), Some(Av::Bool(true)));
    let expired = n(item, EXP_MS).is_ok_and(|e| e <= now.as_millis());
    !deleted && !expired
}

#[allow(dead_code)] // for relaying stream records to other clouds (cross-cloud replicator)
pub fn expires_at(item: &Item) -> Option<Timestamp> {
    n(item, EXP_MS).ok().map(Timestamp::from_millis)
}

#[allow(dead_code)] // for relaying stream records to other clouds (cross-cloud replicator)
pub fn index_keys(item: &Item) -> Vec<IndexKey> {
    let mut out = Vec::new();
    for (k, v) in item {
        if let (Some(name), Av::S(pk)) = (k.strip_prefix("_rn_i_").and_then(|r| r.strip_suffix("_pk")), v) {
            if let Ok(sk) = s(item, &idx_sk(name)) {
                out.push(IndexKey { index: name.to_owned(), pk: pk.clone(), sk: sk.trim_start_matches('#').to_owned() });
            }
        }
    }
    out
}

pub fn doc_from_item(item: &Item) -> Result<StoredDoc> {
    let deleted = matches!(item.get(DELETED), Some(Av::Bool(true)));
    let meta = Meta {
        etag: s(item, ETAG)?.to_owned(),
        version: Hlc { millis: n(item, HLC_MS)?, counter: n(item, HLC_C)? as u32 },
        origin: s(item, ORIGIN)?.to_owned(),
        updated_at: Timestamp::from_millis(n(item, UPDATED)?),
        deleted,
        trace: s(item, TRACE).ok().map(str::to_owned),
    };
    let body = if deleted {
        None
    } else {
        let mut fields = Map::new();
        for (k, v) in item {
            if !k.starts_with("_rn_") {
                fields.insert(k.clone(), av_to_json(v)?);
            }
        }
        Some(Value::Object(fields))
    };
    let sk = s(item, SK)?;
    Ok(StoredDoc { pk: s(item, PK)?.to_owned(), sk: sk.strip_prefix('#').unwrap_or(sk).to_owned(), body, meta })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn roundtrip() {
        let body = json!({"a": 1, "b": 2.5, "c": "x", "d": [true, null], "e": {"f": -3}});
        let meta = Meta {
            etag: "e1".into(),
            version: Hlc { millis: 10, counter: 2 },
            origin: "aws-eu".into(),
            updated_at: Timestamp::from_millis(10),
            deleted: false,
            trace: Some("t".into()),
        };
        let ix = vec![IndexKey { index: "by_x".into(), pk: "p".into(), sk: "".into() }];
        let item = build_item("pk1", "", Some(&body), &meta, &ix, None).unwrap();
        let doc = doc_from_item(&item).unwrap();
        assert_eq!(doc.body, Some(body));
        assert_eq!(doc.sk, "");
        assert_eq!(doc.meta, meta);
        assert_eq!(index_keys(&item), ix);

        // Lambda's DynamoDB JSON
        let ddb = json!({"S": "x"});
        assert_eq!(ddb_json_to_av(&ddb).unwrap(), Av::S("x".into()));
        let m = json!({"M": {"n": {"N": "1"}, "l": {"L": [{"BOOL": true}, {"NULL": true}]}}});
        assert!(matches!(ddb_json_to_av(&m).unwrap(), Av::M(_)));
    }
}
