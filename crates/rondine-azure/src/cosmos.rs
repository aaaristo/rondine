//! A thin client for the Cosmos DB for NoSQL REST API: point reads and writes, queries,
//! transactional batches, partition key ranges and the change feed. Authenticates with an
//! Entra ID token (deployed apps) or the account key (emulators).

use crate::util::{pause, retry_after};
use rondine::pauses::Pauses;
use crate::auth::{Credential, COSMOS_SCOPE};
use crate::util::{b64, hmac_sha256, now, pct, rfc1123, transport, unb64};
use rondine::{Error, Result};
use reqwest::header::HeaderMap;
use reqwest::Method;
use serde_json::{json, Value};
use std::time::Duration;

const API_VERSION: &str = "2020-07-15";

pub enum CosmosAuth {
    /// The account key (emulators, or accounts with local auth enabled).
    Key(Vec<u8>),
    /// Entra ID (managed identity); needs a Cosmos DB data-plane role assignment.
    Token(Credential),
}

impl CosmosAuth {
    pub fn key(base64_key: &str) -> Result<Self> {
        unb64(base64_key).map(CosmosAuth::Key).ok_or_else(|| Error::internal("the Cosmos DB key is not base64"))
    }
}

pub struct Cosmos {
    http: reqwest::Client,
    endpoint: String,
    auth: CosmosAuth,
}

/// A response with its status, headers and JSON body (`Null` when empty).
pub struct Response {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: Value,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
    fn error(&self, what: &str) -> Error {
        let msg = self.body["message"].as_str().map(str::to_owned).unwrap_or_else(|| self.body.to_string());
        let msg = msg.lines().next().unwrap_or_default().to_owned();
        match self.status {
            400 | 413 => Error::invalid(format!("Cosmos DB {what}: {msg}")),
            401 | 403 => Error::internal(format!("Cosmos DB {what}: access denied (HTTP {}): {msg}", self.status)),
            408 | 429 | 449 | 500.. => Error::unavailable(format!("Cosmos DB {what}: HTTP {}: {msg}", self.status)),
            _ => Error::internal(format!("Cosmos DB {what}: HTTP {}: {msg}", self.status)),
        }
    }
}

/// Where a query runs.
pub enum Scope<'a> {
    Partition(&'a str),
    Range(&'a str),
}

/// The result of a conditional write.
pub enum Written {
    Ok(Value),
    /// 409: the id exists (create).
    Conflict,
    /// 412: the etag did not match (replace).
    Changed,
    /// 404: nothing to replace.
    Missing,
}

/// JSON for the `x-ms-documentdb-partitionkey` header, ASCII-only (`["value"]`).
pub fn partition_header(pk: &str) -> String {
    let json = Value::Array(vec![Value::String(pk.to_owned())]).to_string();
    let mut out = String::with_capacity(json.len());
    for c in json.chars() {
        if c.is_ascii() {
            out.push(c);
        } else {
            let mut buf = [0u16; 2];
            for unit in c.encode_utf16(&mut buf) {
                out.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    out
}

/// The `Authorization` header value for the account key.
pub fn key_signature(key: &[u8], verb: &str, resource_type: &str, resource_link: &str, date: &str) -> String {
    let text = format!("{}\n{}\n{}\n{}\n\n", verb.to_lowercase(), resource_type.to_lowercase(), resource_link, date.to_lowercase());
    let sig = b64(&hmac_sha256(key, text.as_bytes()));
    pct(&format!("type=master&ver=1.0&sig={sig}"), false)
}

impl Cosmos {
    pub fn new(http: reqwest::Client, endpoint: &str, auth: CosmosAuth) -> Self {
        Cosmos { http, endpoint: endpoint.trim_end_matches('/').to_owned(), auth }
    }

    async fn authorization(&self, verb: &str, resource_type: &str, link: &str, date: &str) -> Result<String> {
        Ok(match &self.auth {
            CosmosAuth::Key(k) => key_signature(k, verb, resource_type, link, date),
            CosmosAuth::Token(c) => pct(&format!("type=aad&ver=1.0&sig={}", c.token(COSMOS_SCOPE).await?.token), false),
        })
    }

    /// One request. `path` and `link` use raw (unencoded) ids; throttling (429) is retried.
    #[allow(clippy::too_many_arguments)]
    pub async fn send(
        &self,
        method: Method,
        path: &str,
        resource_type: &str,
        link: &str,
        headers: &[(&str, String)],
        body: Option<Vec<u8>>,
        what: &str,
    ) -> Result<Response> {
        let url = format!(
            "{}/{}",
            self.endpoint,
            path.split('/').map(|seg| pct(seg, false)).collect::<Vec<_>>().join("/")
        );
        let service = format!("Cosmos DB {what}");
        let mut pauses = Pauses::new(Duration::from_millis(100), Duration::from_secs(1), 10);
        loop {
            let date = rfc1123(now());
            let auth = self.authorization(method.as_str(), resource_type, link, &date).await?;
            let mut req = self
                .http
                .request(method.clone(), &url)
                .header("x-ms-date", &date)
                .header("x-ms-version", API_VERSION)
                .header("authorization", auth)
                .timeout(Duration::from_secs(30));
            for (k, v) in headers {
                req = req.header(*k, v);
            }
            if let Some(b) = &body {
                req = req.body(b.clone());
            }
            let res = req.send().await.map_err(transport(&service))?;
            let status = res.status().as_u16();
            let headers = res.headers().clone();
            let text = res.bytes().await.map_err(transport(&service))?;
            let body = if text.is_empty() { Value::Null } else { serde_json::from_slice(&text).unwrap_or(Value::Null) };
            // the emulator's word for 449: PostgreSQL rolled the transaction back
            let rolled_back = status == 500 && String::from_utf8_lossy(&text).contains("SqlState(E25P02)");
            if (status == 429 || status == 449 || rolled_back) && pause(&mut pauses, retry_after(&headers)).await {
                continue;
            }
            return Ok(Response { status, headers, body });
        }
    }

    fn coll(db: &str, coll: &str) -> String {
        format!("dbs/{db}/colls/{coll}")
    }

    pub async fn read(&self, db: &str, coll: &str, pk: &str, id: &str) -> Result<Option<Value>> {
        let link = format!("{}/docs/{id}", Self::coll(db, coll));
        let r = self
            .send(Method::GET, &link, "docs", &link, &[("x-ms-documentdb-partitionkey", partition_header(pk))], None, "read")
            .await?;
        match r.status {
            200 => Ok(Some(r.body)),
            404 => Ok(None),
            _ => Err(r.error("read")),
        }
    }

    /// Creates a document; [`Written::Conflict`] if the id exists. With `upsert`, replaces it instead.
    pub async fn create(&self, db: &str, coll: &str, pk: &str, doc: &Value, upsert: bool) -> Result<Written> {
        let link = Self::coll(db, coll);
        let r = self
            .send(
                Method::POST,
                &format!("{link}/docs"),
                "docs",
                &link,
                &[
                    ("x-ms-documentdb-partitionkey", partition_header(pk)),
                    ("content-type", "application/json".into()),
                    ("x-ms-documentdb-is-upsert", if upsert { "True" } else { "False" }.into()),
                ],
                Some(serde_json::to_vec(doc)?),
                "create",
            )
            .await?;
        match r.status {
            200 | 201 => Ok(Written::Ok(r.body)),
            409 => Ok(Written::Conflict),
            _ => Err(r.error("create")),
        }
    }

    /// Replaces a document if its `_etag` is still `etag`.
    pub async fn replace(&self, db: &str, coll: &str, pk: &str, id: &str, etag: &str, doc: &Value) -> Result<Written> {
        let link = format!("{}/docs/{id}", Self::coll(db, coll));
        let r = self
            .send(
                Method::PUT,
                &link,
                "docs",
                &link,
                &[
                    ("x-ms-documentdb-partitionkey", partition_header(pk)),
                    ("content-type", "application/json".into()),
                    ("if-match", etag.to_owned()),
                ],
                Some(serde_json::to_vec(doc)?),
                "replace",
            )
            .await?;
        match r.status {
            200 | 201 => Ok(Written::Ok(r.body)),
            412 => Ok(Written::Changed),
            404 => Ok(Written::Missing),
            _ => Err(r.error("replace")),
        }
    }

    /// A partial document update: `operations` (at most 10) applied atomically if the item
    /// matches `condition` (`FROM c WHERE ...`). [`Written::Changed`] when the condition does
    /// not hold (412), [`Written::Missing`] when there is no such item (404).
    pub async fn patch(&self, db: &str, coll: &str, pk: &str, id: &str, condition: &str, operations: &[Value]) -> Result<Written> {
        let link = format!("{}/docs/{id}", Self::coll(db, coll));
        let body = json!({ "condition": condition, "operations": operations });
        let r = self
            .send(
                Method::PATCH,
                &link,
                "docs",
                &link,
                &[
                    ("x-ms-documentdb-partitionkey", partition_header(pk)),
                    ("content-type", "application/json_patch+json".into()),
                ],
                Some(serde_json::to_vec(&body)?),
                "patch",
            )
            .await?;
        match r.status {
            200 | 201 => Ok(Written::Ok(r.body)),
            412 => Ok(Written::Changed),
            404 => Ok(Written::Missing),
            413 => Err(Error::limit_exceeded("Cosmos DB patch: the patched document is too large")),
            _ => Err(r.error("patch")),
        }
    }

    /// One page of a query. Returns the documents and the continuation token.
    pub async fn query_page(
        &self,
        db: &str,
        coll: &str,
        scope: &Scope<'_>,
        query: &str,
        params: &[(&str, Value)],
        continuation: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>)> {
        self.query_page_of(db, coll, scope, query, params, continuation, 1000).await
    }

    /// The same with at most `max_items` documents.
    #[allow(clippy::too_many_arguments)]
    pub async fn query_page_of(
        &self,
        db: &str,
        coll: &str,
        scope: &Scope<'_>,
        query: &str,
        params: &[(&str, Value)],
        continuation: Option<&str>,
        max_items: usize,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let link = Self::coll(db, coll);
        let mut headers = vec![
            ("content-type", "application/query+json".to_owned()),
            ("x-ms-documentdb-isquery", "True".to_owned()),
            ("x-ms-max-item-count", max_items.to_string()),
        ];
        match scope {
            Scope::Partition(pk) => headers.push(("x-ms-documentdb-partitionkey", partition_header(pk))),
            Scope::Range(id) => {
                headers.push(("x-ms-documentdb-partitionkeyrangeid", (*id).to_owned()));
                headers.push(("x-ms-documentdb-query-enablecrosspartition", "True".to_owned()));
            }
        }
        if let Some(c) = continuation {
            headers.push(("x-ms-continuation", c.to_owned()));
        }
        let body = json!({
            "query": query,
            "parameters": params.iter().map(|(n, v)| json!({ "name": n, "value": v })).collect::<Vec<_>>(),
        });
        let r = self
            .send(Method::POST, &format!("{link}/docs"), "docs", &link, &headers, Some(serde_json::to_vec(&body)?), "query")
            .await?;
        if r.status != 200 {
            return Err(r.error("query"));
        }
        let docs = r.body["Documents"].as_array().cloned().unwrap_or_default();
        Ok((docs, r.header("x-ms-continuation").map(str::to_owned)))
    }

    /// Runs a query to completion (callers bound the result with `TOP`).
    pub async fn query_all(&self, db: &str, coll: &str, scope: &Scope<'_>, query: &str, params: &[(&str, Value)]) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        let mut continuation: Option<String> = None;
        loop {
            let (docs, next) = self.query_page(db, coll, scope, query, params, continuation.as_deref()).await?;
            out.extend(docs);
            match next {
                Some(c) if !c.is_empty() => continuation = Some(c),
                _ => return Ok(out),
            }
        }
    }

    /// An atomic transactional batch in one partition. Returns one result per operation
    /// (`statusCode`, `eTag`, `resourceBody`); on failure the failing operation has its own
    /// status and the others 424.
    pub async fn batch(&self, db: &str, coll: &str, pk: &str, ops: &[Value]) -> Result<Vec<Value>> {
        let link = Self::coll(db, coll);
        let r = self
            .send(
                Method::POST,
                &format!("{link}/docs"),
                "docs",
                &link,
                &[
                    ("x-ms-documentdb-partitionkey", partition_header(pk)),
                    ("content-type", "application/json".into()),
                    ("x-ms-cosmos-is-batch-request", "True".into()),
                    ("x-ms-cosmos-batch-atomic", "True".into()),
                    ("x-ms-cosmos-batch-continue-on-error", "False".into()),
                ],
                Some(serde_json::to_vec(ops)?),
                "batch",
            )
            .await?;
        match r.status {
            200 | 207 => Ok(r.body.as_array().cloned().unwrap_or_default()),
            _ => Err(r.error("batch")),
        }
    }

    /// The ids of the current (leaf) partition key ranges.
    pub async fn ranges(&self, db: &str, coll: &str) -> Result<Vec<String>> {
        let link = Self::coll(db, coll);
        let r = self.send(Method::GET, &format!("{link}/pkranges"), "pkranges", &link, &[], None, "partition key ranges").await?;
        if r.status != 200 {
            return Err(r.error("partition key ranges"));
        }
        let ranges = r.body["PartitionKeyRanges"].as_array().cloned().unwrap_or_default();
        let parents: Vec<String> =
            ranges.iter().flat_map(|r| r["parents"].as_array().cloned().unwrap_or_default()).filter_map(|p| p.as_str().map(str::to_owned)).collect();
        Ok(ranges
            .iter()
            .filter_map(|r| r["id"].as_str().map(str::to_owned))
            .filter(|id| !parents.contains(id))
            .collect())
    }

    /// One read of the latest-version change feed of a range, from `etag` (the start when
    /// `None`). Returns the changed documents and the etag to continue from.
    pub async fn change_feed(&self, db: &str, coll: &str, range: &str, etag: Option<&str>) -> Result<(Vec<Value>, Option<String>)> {
        let link = Self::coll(db, coll);
        let mut headers = vec![
            ("a-im", "Incremental feed".to_owned()),
            ("x-ms-documentdb-partitionkeyrangeid", range.to_owned()),
            ("x-ms-max-item-count", "100".to_owned()),
        ];
        if let Some(e) = etag {
            headers.push(("if-none-match", e.to_owned()));
        }
        let r = self.send(Method::GET, &format!("{link}/docs"), "docs", &link, &headers, None, "change feed").await?;
        let next = r.header("etag").map(str::to_owned).or_else(|| etag.map(str::to_owned));
        match r.status {
            200 => Ok((r.body["Documents"].as_array().cloned().unwrap_or_default(), next)),
            304 => Ok((Vec::new(), next)),
            _ => Err(r.error("change feed")),
        }
    }

    /// Creates a database if missing (key auth only; deployed apps get theirs from ARM).
    pub async fn ensure_database(&self, db: &str) -> Result<()> {
        let r = self
            .send(Method::POST, "dbs", "dbs", "", &[("content-type", "application/json".into())], Some(serde_json::to_vec(&json!({ "id": db }))?), "create database")
            .await?;
        match r.status {
            200 | 201 | 409 => Ok(()),
            _ => Err(r.error("create database")),
        }
    }

    /// Creates a container partitioned on `/pk` with TTL enabled (no default expiry).
    pub async fn ensure_container(&self, db: &str, coll: &str) -> Result<()> {
        let link = format!("dbs/{db}");
        let body = json!({
            "id": coll,
            "partitionKey": { "paths": [crate::docs::PK_PATH], "kind": "Hash", "version": 2 },
            "defaultTtl": -1,
        });
        let r = self
            .send(Method::POST, &format!("{link}/colls"), "colls", &link, &[("content-type", "application/json".into())], Some(serde_json::to_vec(&body)?), "create container")
            .await?;
        match r.status {
            200 | 201 | 409 => Ok(()),
            _ => Err(r.error("create container")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_header_is_ascii() {
        assert_eq!(partition_header("g"), r#"["g"]"#);
        assert_eq!(partition_header("\u{e9}\"\u{1f600}"), "[\"\\u00e9\\\"\\ud83d\\ude00\"]");
    }

    #[test]
    fn key_signature_matches_the_documented_example() {
        // from the Cosmos DB REST documentation ("Access control on Cosmos DB resources")
        let key = unb64("dsZQi3KtZmCv1ljt3VNWNm7sQUF1y5rJfC6kv5JiwvW0EndXdDku/dkKBp8/ufDToSxLzR4y+O/0H/t4bQtVNw==").unwrap();
        let sig = key_signature(&key, "GET", "dbs", "dbs/ToDoList", "Thu, 27 Apr 2017 00:51:12 GMT");
        assert_eq!(sig.to_lowercase(), "type%3dmaster%26ver%3d1.0%26sig%3dc09pevjrgp2uqrkr934kfbtqhbyc7tvr3ohyqlu%2bc%2bc%3d");
    }
}
