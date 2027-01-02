//! Requests to a provider's API, which are JSON both ways.

use super::super::Result;
use reqwest::{Method, StatusCode};
use serde_json::Value;
use std::time::Duration;

/// How often a request is sent at most.
const TRIES: u32 = 5;

pub(super) struct Http {
    client: reqwest::Client,
    base: String,
    token: String,
    title: &'static str,
    /// Finds the provider's words in the body of an error.
    explain: fn(&Value) -> Option<String>,
    /// Shorter in tests.
    pause: Duration,
}

impl Http {
    pub(super) fn new(base: &str, token: &str, title: &'static str, explain: fn(&Value) -> Option<String>, pause: Option<Duration>) -> Result<Http> {
        let client = reqwest::Client::builder().connect_timeout(Duration::from_secs(10)).timeout(Duration::from_secs(60)).user_agent(concat!("rondine/", env!("CARGO_PKG_VERSION"))).build().map_err(|e| e.to_string())?;
        Ok(Http { client, base: base.trim_end_matches('/').to_owned(), token: token.to_owned(), title, explain, pause: pause.unwrap_or(Duration::from_secs(1)) })
    }

    pub(super) async fn get(&self, path: &str) -> Result<Value> {
        self.send(Method::GET, path, None).await?.ok_or_else(|| format!("{}: {path} doesn't exist", self.title))
    }

    /// `None`: there is no such thing.
    pub(super) async fn find(&self, path: &str) -> Result<Option<Value>> {
        self.send(Method::GET, path, None).await
    }

    pub(super) async fn post(&self, path: &str, body: &Value) -> Result<Value> {
        self.changed(Method::POST, path, body).await
    }

    pub(super) async fn put(&self, path: &str, body: &Value) -> Result<Value> {
        self.changed(Method::PUT, path, body).await
    }

    pub(super) async fn patch(&self, path: &str, body: &Value) -> Result<Value> {
        self.changed(Method::PATCH, path, body).await
    }

    async fn changed(&self, method: Method, path: &str, body: &Value) -> Result<Value> {
        self.send(method, path, Some(body)).await?.ok_or_else(|| format!("{}: {path} doesn't exist", self.title))
    }

    /// Also fine if there is nothing to delete.
    pub(super) async fn delete(&self, path: &str, body: Option<&Value>) -> Result<()> {
        self.send(Method::DELETE, path, body).await.map(drop)
    }

    /// A page that isn't JSON comes as a string.
    async fn send(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Option<Value>> {
        let mut tries = 0;
        loop {
            tries += 1;
            let mut r = self.client.request(method.clone(), format!("{}{path}", self.base)).bearer_auth(&self.token);
            if let Some(b) = body {
                r = r.json(b);
            }
            // without an answer, or with one that says nothing, a POST may have worked: sent again, it could order something twice
            let again = tries < TRIES && method != Method::POST;
            let answer = match r.send().await {
                Ok(a) => a,
                Err(_) if again => {
                    tokio::time::sleep(self.pause * 2u32.pow(tries - 1)).await;
                    continue;
                }
                Err(e) => return Err(format!("cannot reach {}: {}", self.title, cause(&e))),
            };
            let status = answer.status();
            if (status == StatusCode::TOO_MANY_REQUESTS && tries < TRIES) || (status.is_server_error() && again) {
                let asked = answer.headers().get("retry-after").and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<u64>().ok()).map(Duration::from_secs);
                tokio::time::sleep(asked.unwrap_or(self.pause * 2u32.pow(tries - 1)).min(Duration::from_secs(60))).await;
                continue;
            }
            let text = match answer.text().await {
                Ok(t) => t,
                Err(_) if again => continue,
                Err(e) => return Err(format!("{}: the answer broke off: {}", self.title, cause(&e))),
            };
            let value = serde_json::from_str(&text).unwrap_or(Value::String(text));
            if status == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            // Infomaniak may say `error` with a status that sounds fine
            if status.is_success() && value["result"] != "error" {
                return Ok(Some(value));
            }
            let why = (self.explain)(&value).unwrap_or_else(|| status.to_string());
            let hint = match status {
                StatusCode::UNAUTHORIZED => ". Is the API token still valid?",
                StatusCode::FORBIDDEN => ". Does the API token have the rights for this?",
                _ => "",
            };
            return Err(format!("{} refused {method} {path}: {why}{hint}", self.title));
        }
    }
}

/// reqwest's own text leaves out the cause.
fn cause(e: &reqwest::Error) -> String {
    let mut out = e.to_string();
    let mut next = std::error::Error::source(e);
    while let Some(c) = next {
        out = format!("{out}: {c}");
        next = c.source();
    }
    out
}
