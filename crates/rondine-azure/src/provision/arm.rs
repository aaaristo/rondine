//! A thin Azure Resource Manager REST client: GET / PUT / PATCH / POST / DELETE with bearer
//! tokens, waiting for long-running operations.

use crate::auth::{Credential, ARM_SCOPE};
use crate::util::transport;
use rondine::{Error, Result};
use reqwest::Method;
use serde_json::Value;
use std::time::{Duration, Instant};

pub const ARM_ENDPOINT: &str = "https://management.azure.com";

pub struct Arm {
    http: reqwest::Client,
    credential: Credential,
    endpoint: String,
    /// Longest wait for one long-running operation.
    pub timeout: Duration,
}

/// A response with its status and JSON body (`Null` when empty).
#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub body: Value,
    pub async_operation: Option<String>,
    pub location: Option<String>,
    pub retry_after: Option<u64>,
}

impl Response {
    /// The ARM error code and message, if the body carries one.
    pub fn error_text(&self) -> String {
        let e = &self.body["error"];
        if e.is_object() {
            format!("{}: {}", e["code"].as_str().unwrap_or("error"), e["message"].as_str().unwrap_or_default())
        } else {
            self.body.to_string()
        }
    }
    pub fn error_code(&self) -> &str {
        self.body["error"]["code"].as_str().unwrap_or_default()
    }
}

/// Sending the request twice does the same as sending it once.
fn repeatable(method: &Method) -> bool {
    *method != Method::POST
}

fn arm_error(what: &str, r: &Response) -> Error {
    let msg = format!("{what}: HTTP {}: {}", r.status, r.error_text());
    match r.status {
        400 | 404 | 409 => Error::invalid(msg),
        401 | 403 => Error::internal(format!("{msg} (does the signed-in identity have Owner or Contributor + User Access Administrator?)")),
        _ => Error::unavailable(msg),
    }
}

impl Arm {
    pub fn new(http: reqwest::Client, credential: Credential) -> Self {
        Arm { http, credential, endpoint: ARM_ENDPOINT.into(), timeout: Duration::from_secs(1200) }
    }

    /// Points at another endpoint (sovereign clouds, tests).
    pub fn with_endpoint(mut self, endpoint: &str) -> Self {
        self.endpoint = endpoint.trim_end_matches('/').to_owned();
        self
    }

    pub fn credential(&self) -> &Credential {
        &self.credential
    }

    fn url(&self, path: &str, api: &str) -> String {
        if path.starts_with("https://") || path.starts_with(&self.endpoint) {
            return path.to_owned();
        }
        let sep = if path.contains('?') { '&' } else { '?' };
        format!("{}{path}{sep}api-version={api}", self.endpoint)
    }

    /// One request. `path` starts with `/subscriptions/...` (or is an absolute URL).
    pub async fn send(&self, method: Method, path: &str, api: &str, body: Option<&Value>) -> Result<Response> {
        let url = self.url(path, api);
        for attempt in 0..6u32 {
            let token = self.credential.token(ARM_SCOPE).await?.token;
            let mut req = self.http.request(method.clone(), &url).bearer_auth(token).timeout(Duration::from_secs(120));
            if let Some(b) = body {
                req = req.header("content-type", "application/json").body(b.to_string());
            } else if method == Method::POST {
                // hyper leaves the length out when there is no body, and Azure answers 411
                req = req.header("content-length", "0");
            }
            let res = match req.send().await {
                Ok(res) => res,
                // a deletion is polled for many minutes: one lost connection must not end it
                Err(e) if attempt < 5 && (e.is_connect() || repeatable(&method)) => {
                    tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
                    continue;
                }
                Err(e) => return Err(transport("Azure Resource Manager")(e)),
            };
            let status = res.status().as_u16();
            let header = |n: &str| res.headers().get(n).and_then(|v| v.to_str().ok()).map(str::to_owned);
            let (async_operation, location) = (header("azure-asyncoperation"), header("location"));
            let retry_after = header("retry-after").and_then(|v| v.parse().ok());
            let text = res.text().await.map_err(transport("Azure Resource Manager"))?;
            let body = if text.is_empty() { Value::Null } else { serde_json::from_str(&text).unwrap_or(Value::String(text)) };
            if (status == 429 || status >= 500) && attempt < 5 {
                tokio::time::sleep(Duration::from_secs(retry_after.unwrap_or(2u64.pow(attempt)).min(30))).await;
                continue;
            }
            return Ok(Response { status, body, async_operation, location, retry_after });
        }
        Err(Error::unavailable("Azure Resource Manager kept failing"))
    }

    /// The resource, or `None` if it does not exist.
    pub async fn get(&self, path: &str, api: &str) -> Result<Option<Value>> {
        let r = self.send(Method::GET, path, api, None).await?;
        match r.status {
            200 => Ok(Some(r.body)),
            404 => Ok(None),
            _ => Err(arm_error(&format!("GET {path}"), &r)),
        }
    }

    /// Every item of a list operation, following `nextLink`.
    pub async fn list(&self, path: &str, api: &str) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        let mut next = Some(self.url(path, api));
        while let Some(url) = next.take() {
            let r = self.send(Method::GET, &url, api, None).await?;
            match r.status {
                200 => {}
                404 => return Ok(out),
                _ => return Err(arm_error(&format!("GET {path}"), &r)),
            }
            out.extend(r.body["value"].as_array().cloned().unwrap_or_default());
            next = r.body["nextLink"].as_str().map(str::to_owned);
        }
        Ok(out)
    }

    async fn wait(&self, what: &str, r: &Response) -> Result<()> {
        let started = Instant::now();
        // with 201 it is only the address of the new resource
        let location = r.location.clone().filter(|_| r.status == 202);
        let poll = r.async_operation.clone().or(location);
        let Some(url) = poll else { return Ok(()) };
        let by_status = r.async_operation.is_some();
        let mut delay = r.retry_after.unwrap_or(2).clamp(1, 15);
        while started.elapsed() < self.timeout {
            tokio::time::sleep(Duration::from_secs(delay)).await;
            let p = self.send(Method::GET, &url, "", None).await?;
            if by_status {
                match p.body["status"].as_str().unwrap_or_default() {
                    "Succeeded" => return Ok(()),
                    "Failed" | "Canceled" => {
                        return Err(Error::unavailable(format!("{what} failed: {}", p.body["error"])));
                    }
                    _ => {}
                }
            } else if p.status != 202 {
                return if (200..300).contains(&p.status) { Ok(()) } else { Err(arm_error(what, &p)) };
            }
            delay = p.retry_after.unwrap_or(delay + 1).clamp(1, 15);
        }
        Err(Error::unavailable(format!("{what} did not finish within {} minutes; Azure goes on with it", self.timeout.as_secs() / 60)))
    }

    /// Waits until the resource's `provisioningState` is final.
    async fn settle(&self, what: &str, path: &str, api: &str) -> Result<Value> {
        let started = Instant::now();
        loop {
            let v = self.get(path, api).await?.ok_or_else(|| Error::unavailable(format!("{what}: resource disappeared")))?;
            let state = v["properties"]["provisioningState"].as_str().unwrap_or("Succeeded").to_owned();
            match state.as_str() {
                "Succeeded" => return Ok(v),
                "Failed" | "Canceled" => return Err(Error::unavailable(format!("{what}: provisioning {state}"))),
                _ if started.elapsed() > self.timeout => return Err(Error::unavailable(format!("{what}: still {state}"))),
                _ => tokio::time::sleep(Duration::from_secs(5)).await,
            }
        }
    }

    /// Creates or updates a resource and waits until it is ready. Returns the resource.
    pub async fn put(&self, path: &str, api: &str, body: &Value) -> Result<Value> {
        let what = format!("PUT {path}");
        let r = self.send(Method::PUT, path, api, Some(body)).await?;
        if !(200..300).contains(&r.status) {
            return Err(arm_error(&what, &r));
        }
        self.wait(&what, &r).await?;
        self.settle(&what, path, api).await
    }

    /// A PUT whose response is the result (child settings such as `config/appsettings`).
    pub async fn put_plain(&self, path: &str, api: &str, body: &Value) -> Result<Value> {
        let r = self.send(Method::PUT, path, api, Some(body)).await?;
        if !(200..300).contains(&r.status) {
            return Err(arm_error(&format!("PUT {path}"), &r));
        }
        Ok(r.body)
    }

    /// Changes some properties of a resource and waits until that is done.
    pub async fn patch(&self, path: &str, api: &str, body: &Value) -> Result<()> {
        let what = format!("PATCH {path}");
        let r = self.send(Method::PATCH, path, api, Some(body)).await?;
        if !(200..300).contains(&r.status) {
            return Err(arm_error(&what, &r));
        }
        self.wait(&what, &r).await
    }

    /// A PUT that may fail with a status the caller handles (role assignments: 409 = exists).
    pub async fn put_raw(&self, path: &str, api: &str, body: &Value) -> Result<Response> {
        self.send(Method::PUT, path, api, Some(body)).await
    }

    pub async fn post(&self, path: &str, api: &str, body: Option<&Value>) -> Result<Value> {
        let what = format!("POST {path}");
        let r = self.send(Method::POST, path, api, body).await?;
        if !(200..300).contains(&r.status) {
            return Err(arm_error(&what, &r));
        }
        self.wait(&what, &r).await?;
        Ok(r.body)
    }

    /// Deletes a resource and waits; a missing resource counts as deleted.
    pub async fn delete(&self, path: &str, api: &str) -> Result<()> {
        let what = format!("DELETE {path}");
        let r = self.send(Method::DELETE, path, api, None).await?;
        match r.status {
            404 | 204 => Ok(()),
            200..=299 => self.wait(&what, &r).await,
            _ => Err(arm_error(&what, &r)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::StaticToken;
    use std::io::{BufRead, BufReader, Write};
    use std::sync::{Arc, Mutex};

    /// Closes the first connection without an answer, then answers every request. Notes the methods.
    fn unreliable() -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (base, seen) = (format!("http://{}", listener.local_addr().unwrap()), Arc::new(Mutex::new(vec![])));
        let log = seen.clone();
        std::thread::spawn(move || {
            for s in listener.incoming() {
                let mut s = s.unwrap();
                let head: Vec<String> =
                    BufReader::new(s.try_clone().unwrap()).lines().map_while(std::result::Result::ok).take_while(|l| !l.is_empty()).collect();
                let mut log = log.lock().unwrap();
                log.push(head[0].split(' ').next().unwrap().to_owned());
                if log.len() > 1 {
                    write!(s, "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 2\r\n\r\n{{}}").unwrap();
                }
            }
        });
        (base, seen)
    }

    #[tokio::test]
    async fn a_lost_connection_is_not_the_end() {
        let arm = |base: &str| Arm::new(reqwest::Client::new(), Arc::new(StaticToken("t".into()))).with_endpoint(base);
        let (base, seen) = unreliable();
        assert!(arm(&base).get("/x", "1").await.unwrap().is_some());
        assert_eq!(*seen.lock().unwrap(), ["GET", "GET"]);

        // a POST may have been carried out: it isn't sent again
        let (base, seen) = unreliable();
        let failed = arm(&base).send(Method::POST, "/secret-part", "1", None).await.unwrap_err();
        assert!(!failed.message().contains("secret-part"), "{failed}");
        assert_eq!(*seen.lock().unwrap(), ["POST"]);
    }

    #[tokio::test]
    async fn the_address_of_a_new_resource_is_not_polled() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let plain = format!("{base}/identity");
        std::thread::spawn(move || {
            for s in listener.incoming() {
                let mut s = s.unwrap();
                let head: Vec<String> =
                    BufReader::new(s.try_clone().unwrap()).lines().map_while(std::result::Result::ok).take_while(|l| !l.is_empty()).collect();
                let (status, body) = match (head[0].contains("api-version="), head[0].starts_with("PUT")) {
                    (false, _) => ("400 Bad Request", "{}"),
                    (_, true) => ("201 Created", "{}"),
                    _ => ("200 OK", r#"{"id":"x"}"#),
                };
                let _ = write!(s, "HTTP/1.1 {status}\r\nlocation: {plain}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            }
        });
        let arm = Arm::new(reqwest::Client::new(), Arc::new(StaticToken("t".into()))).with_endpoint(&base);
        assert_eq!(arm.put("/identity", "2023-01-31", &serde_json::json!({})).await.unwrap()["id"], "x");
    }
}
