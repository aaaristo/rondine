//! JSON-RPC over HTTP, in the new version of the protocol and the older ones.

use crate::header::{self, encode};
use crate::list::{Collected, List};
use crate::server::Spec;
use crate::{clean, McpTool, MAX_RESPONSE_BYTES};
use futures::future::{select, Either};
use futures::lock::Mutex;
use futures::StreamExt;
use rondine::fetch::{FetchRequest, FetchStream};
use rondine::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use rondine::public_address::{NOT_PUBLIC, PROXY_IGNORED};
use rondine::{Ctx, Error, ErrorKind, Result};
use rondine_models::sse::Reader;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// The version without a handshake.
pub(crate) const MODERN: &str = "2026-07-28";
/// Versions that begin with `initialize`, the newest one first.
const OLDER: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

pub(crate) const HEADER_MISMATCH: i64 = -32020;
const MISSING_CAPABILITY: i64 = -32021;
/// How many questions of a server are answered while it answers one of ours.
const MAX_REPLIES: u32 = 10;
pub(crate) const UNSUPPORTED_VERSION: i64 = -32022;
pub(crate) const INVALID_PARAMS: i64 = -32602;

/// The list of tools is asked for this often; a call only once.
const ATTEMPTS: u32 = 3;
const MAX_PAGES: usize = 100;

/// Which kind of server it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Era {
    Modern,
    Older,
}

/// What an older server agreed to.
#[derive(Debug, Clone, PartialEq)]
struct Session {
    version: &'static str,
    id: Option<HeaderValue>,
    /// Two sessions of a server without IDs are different too.
    number: u64,
}

enum Reply {
    Result(Value),
    Error { code: i64, message: String, supported: Vec<String> },
    /// An error status without an error of the protocol.
    Refused,
}

struct Got {
    status: StatusCode,
    session: Option<HeaderValue>,
    reply: Reply,
}

/// How a call went.
pub(crate) enum Called {
    Done(Value),
    /// The server didn't run it, because what is known about the server is out of date.
    OutOfDate(Error),
}

/// The connection to one server.
pub(crate) struct Link {
    pub ctx: Ctx,
    pub server: Arc<Spec>,
    session: Mutex<Option<Arc<Session>>>,
    next: AtomicU64,
    /// The server refused the user's token, and a new one too. A new list changes nothing then.
    refused: AtomicBool,
}

impl Link {
    pub fn new(ctx: Ctx, server: Arc<Spec>) -> Self {
        Link { ctx, server, session: Mutex::new(None), next: AtomicU64::new(1), refused: AtomicBool::new(false) }
    }

    pub fn url(&self) -> Result<String> {
        self.server.url(&self.ctx)
    }

    fn unavailable(&self, why: impl std::fmt::Display) -> Error {
        Error::unavailable(format!("MCP server `{}` {why}", self.server.name))
    }
    /// For mistakes in the settings of the server.
    fn misfit(&self, why: impl std::fmt::Display) -> Error {
        Error::new(self.server.fault(), format!("MCP server `{}` {why}", self.server.name))
    }

    /// Sends one message and reads the answer to `id`, all within the server's time limit.
    async fn exchange(&self, headers: HeaderMap, message: &Value, id: Option<u64>) -> Result<Got> {
        let sleep = self.ctx.platform().sleep(self.server.timeout);
        match select(Box::pin(self.send(headers, message, id)), sleep).await {
            Either::Left((got, _)) => got,
            Either::Right(_) => Err(self.unavailable(format!("gave no complete answer within {} ms", self.server.timeout.as_millis()))),
        }
    }

    async fn post(&self, mut headers: HeaderMap, message: &Value, key: Option<&str>) -> Result<FetchStream> {
        let url = self.url()?;
        headers.insert("content-type", HeaderValue::from_static("application/json"));
        headers.insert("accept", HeaderValue::from_static("application/json, text/event-stream"));
        if let Some(key) = key {
            let (name, value) = match self.server.header() {
                Some(h) => (HeaderName::from_bytes(h.as_bytes()).ok(), key.to_owned()),
                None => (Some(HeaderName::from_static("authorization")), format!("Bearer {key}")),
            };
            let (Some(name), Ok(mut value)) = (name, HeaderValue::from_str(&value)) else {
                let from = self.server.key.as_ref().filter(|_| self.server.user.is_none()).map_or("the user's token".to_owned(), |(_, k)| k.to_string());
                return Err(self.misfit(format!("needs a key, and {from} can't be one")));
            };
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        // not with `ctx.fetch`: that follows redirects, and would take the key along
        let req = FetchRequest { method: Method::POST, url, headers, body: message.to_string().into(), timeout: self.server.timeout, follow_redirects: false, service: None, confidential: false, public_only: self.server.is_added() && !self.server.is_here(&self.ctx) };
        // the reason may repeat the address, and is in the log of the request
        self.ctx.platform().fetch_stream(req).await.map_err(|e| match e.kind() {
            ErrorKind::Unavailable if e.message().contains(PROXY_IGNORED) => self.unavailable(format!("can't be reached: {PROXY_IGNORED}")),
            ErrorKind::Unavailable => self.unavailable("can't be reached"),
            _ if e.message() == NOT_PUBLIC => self.misfit(format!("can't be used: {NOT_PUBLIC}")),
            kind => Error::new(kind, format!("the request to MCP server `{}` failed", self.server.name)),
        })
    }

    async fn send(&self, headers: HeaderMap, message: &Value, id: Option<u64>) -> Result<Got> {
        let mut key = self.server.key(&self.ctx, false).await?;
        let mut res = self.post(headers.clone(), message, key.as_deref()).await?;
        if res.status == StatusCode::UNAUTHORIZED && self.server.user.is_some() {
            // a token that was kept may have been revoked. The server didn't run anything
            key = self.server.key(&self.ctx, true).await?;
            res = self.post(headers.clone(), message, key.as_deref()).await?;
        }
        let key = key.as_deref();
        self.refused.store(res.status == StatusCode::UNAUTHORIZED && self.server.user.is_some(), Ordering::Relaxed);
        let (status, session) = (res.status, res.headers.get("mcp-session-id").cloned());
        match status.as_u16() {
            300..=399 => return Err(self.misfit("answers with a redirect, which is not followed because of the key: use the new address")),
            401 if self.server.user.is_some() => return Err(self.misfit("doesn't accept the user's token (HTTP 401): it has to trust the same sign-in service, and the audience in `.mcp(..)` has to be its own")),
            403 if self.server.user.is_some() => return Err(Error::precondition_failed(format!("MCP server `{}` doesn't allow this user to do that (HTTP 403)", self.server.name))),
            401 | 403 => {
                return Err(self.misfit(match &self.server.key {
                    Some((_, key)) => format!("refuses {key} (HTTP {})", status.as_u16()),
                    None => format!("wants a key (HTTP {})", status.as_u16()),
                }));
            }
            _ => {}
        }
        if status.is_success() && id.is_none() {
            return Ok(Got { status, session, reply: Reply::Result(Value::Null) });
        }
        let events = res.header_str("content-type").is_some_and(|t| t.trim_start().to_ascii_lowercase().starts_with("text/event-stream"));
        let found = if events && status.is_success() { self.events(res, headers, id, key).await? } else { self.whole(res, id, status, key).await? };
        let reply = match found {
            Some(mut m) if m["error"].is_object() => {
                let supported = m["error"]["data"]["supported"].as_array().into_iter().flatten().filter_map(|v| v.as_str().map(str::to_owned)).collect();
                let message = clean::short(m["error"]["message"].take().as_str().unwrap_or("no reason"), 500);
                Reply::Error { code: m["error"]["code"].as_i64().unwrap_or_default(), message, supported }
            }
            Some(mut m) if status.is_success() => Reply::Result(m["result"].take()),
            _ => Reply::Refused,
        };
        if status.is_server_error() || [StatusCode::TOO_MANY_REQUESTS, StatusCode::REQUEST_TIMEOUT].contains(&status) {
            let why = if let Reply::Error { message, .. } = &reply { format!(": {message}") } else { String::new() };
            return Err(self.unavailable(format!("answered HTTP {}{why}", status.as_u16())));
        }
        if status.is_success() && matches!(reply, Reply::Refused) {
            return Err(self.unavailable("ended its answer early, or it is not one of MCP"));
        }
        Ok(Got { status, session, reply })
    }

    fn too_large(&self) -> Error {
        Error::limit_exceeded(format!("MCP server `{}` sent more than {} MB", self.server.name, MAX_RESPONSE_BYTES / 1024 / 1024))
    }

    /// A body with one message.
    async fn whole(&self, mut res: FetchStream, id: Option<u64>, status: StatusCode, key: Option<&str>) -> Result<Option<Value>> {
        let mut body = Vec::new();
        while let Some(chunk) = res.body.next().await {
            let chunk = chunk.map_err(|_| self.unavailable("broke off its answer"))?;
            if body.len() + chunk.len() > MAX_RESPONSE_BYTES {
                return Err(self.too_large());
            }
            body.extend_from_slice(&chunk);
        }
        // the error of a refused request often has no ID
        let any = !status.is_success();
        Ok(messages(&body).find(|m| answers(m, id) || (any && m["error"].is_object())).map(|m| hide(m, key)))
    }

    /// Events until the one with the answer. An older server may ask something in between.
    async fn events(&self, mut res: FetchStream, headers: HeaderMap, id: Option<u64>, key: Option<&str>) -> Result<Option<Value>> {
        let (mut reader, mut size, mut replies) = (Reader::default(), 0, 0);
        loop {
            let (events, end) = match res.body.next().await {
                Some(chunk) => {
                    let chunk = chunk.map_err(|_| self.unavailable("broke off its answer"))?;
                    size += chunk.len();
                    if size > MAX_RESPONSE_BYTES {
                        return Err(self.too_large());
                    }
                    (reader.push(&chunk), false)
                }
                None => (reader.end(), true),
            };
            for m in events.iter().flat_map(|e| messages(e.as_bytes())) {
                if answers(&m, id) {
                    return Ok(Some(hide(m, key)));
                }
                // without the limit, one answer could make this app send thousands of requests
                if m["method"].is_string() && !m["id"].is_null() && replies < MAX_REPLIES {
                    replies += 1;
                    let mut reply = json!({ "jsonrpc": "2.0", "id": m["id"] });
                    match m["method"] == "ping" {
                        true => reply["result"] = json!({}),
                        false => reply["error"] = json!({ "code": -32601, "message": "not supported" }),
                    }
                    // if it doesn't arrive, the server's answer won't either
                    let _ = self.post(headers.clone(), &reply, key).await;
                }
            }
            if end {
                return Ok(None);
            }
        }
    }

    /// A request in the new version.
    async fn modern(&self, method: &'static str, mut params: Value, more: Vec<(String, String)>) -> Result<Got> {
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": MODERN,
            "io.modelcontextprotocol/clientInfo": info(),
            "io.modelcontextprotocol/clientCapabilities": {},
        });
        let mut headers = HeaderMap::new();
        headers.insert("mcp-protocol-version", HeaderValue::from_static(MODERN));
        headers.insert("mcp-method", HeaderValue::from_static(method));
        for (name, value) in more {
            match (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_str(&value)) {
                (Ok(n), Ok(v)) => headers.insert(n, v),
                _ => return Err(Error::invalid(format!("the header `{name}` is not valid"))),
            };
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.exchange(headers, &json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }), Some(id)).await
    }

    /// The same in an older one. A session that the server has forgotten is replaced once.
    async fn older(&self, method: &str, params: Value) -> Result<Got> {
        let mut session = self.session(None).await?;
        for last in [false, true] {
            let id = self.next.fetch_add(1, Ordering::Relaxed);
            let got = self.exchange(session.headers(), &json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }), Some(id)).await?;
            if last || got.status != StatusCode::NOT_FOUND || session.id.is_none() {
                return Ok(got);
            }
            session = self.session(Some(session)).await?;
        }
        unreachable!("the second round returns")
    }

    /// The session, or a new one if there is none or only `lost`.
    async fn session(&self, lost: Option<Arc<Session>>) -> Result<Arc<Session>> {
        // calls at the same time wait here for one handshake
        let mut current = self.session.lock().await;
        if let Some(s) = current.as_ref().filter(|s| lost.as_ref().is_none_or(|l| l.number != s.number)) {
            return Ok(s.clone());
        }
        *current = None;
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        let hello = json!({ "jsonrpc": "2.0", "id": number, "method": "initialize", "params": { "protocolVersion": OLDER[0], "capabilities": {}, "clientInfo": info() } });
        let got = self.exchange(HeaderMap::new(), &hello, Some(number)).await?;
        let version = match got.reply {
            Reply::Result(v) => OLDER.into_iter().find(|o| v["protocolVersion"] == *o),
            Reply::Error { message, .. } => return Err(self.misfit(format!("refuses to start a session: {message}"))),
            Reply::Refused => return Err(self.misfit(format!("doesn't answer like an MCP server with one address (HTTP {})", got.status.as_u16()))),
        };
        let version = version.ok_or_else(|| self.misfit("wants a version of the protocol that this client doesn't know"))?;
        let session = Arc::new(Session { version, id: got.session, number });
        let ready = self.exchange(session.headers(), &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }), None).await?;
        if !ready.status.is_success() {
            return Err(self.misfit(format!("broke off the start of a session (HTTP {})", ready.status.as_u16())));
        }
        *current = Some(session.clone());
        Ok(session)
    }

    /// All tools of the server, for how long it allows to keep them, and whether they are the same for all users.
    pub async fn list(&self) -> Result<(List, Option<Duration>, bool)> {
        let mut attempt = 1;
        loop {
            let started = self.ctx.now();
            let e = match self.pages().await {
                Ok(list) => return Ok(list),
                Err(e) => e,
            };
            // a whole time limit is long enough
            let slow = self.ctx.now().as_millis() - started.as_millis() >= self.server.timeout.as_millis() as i64;
            if e.kind() != ErrorKind::Unavailable || attempt == ATTEMPTS || slow {
                return Err(e);
            }
            let wait = Duration::from_millis(250 * (1 << attempt) + (self.ctx.platform().random_u128() % 250) as u64);
            rondine::warn!(self.ctx, "asking an MCP server for its tools again", server = self.server.name, attempt = attempt, error = e.to_string());
            attempt += 1;
            self.ctx.platform().pause(wait).await;
        }
    }

    async fn pages(&self) -> Result<(List, Option<Duration>, bool)> {
        let (mut all, mut keep, mut cursor) = (Collected::default(), None, None::<String>);
        let (mut era, mut shared) = (Era::Modern, true);
        for _ in 0..MAX_PAGES {
            let params = cursor.as_ref().map_or(json!({}), |c| json!({ "cursor": c }));
            let first = cursor.is_none();
            let mut got = if era == Era::Modern { self.modern("tools/list", params.clone(), Vec::new()).await? } else { self.older("tools/list", params.clone()).await? };
            if first && self.is_older(&got.reply)? {
                era = Era::Older;
                got = self.older("tools/list", params).await?;
            }
            let mut page = match got.reply {
                Reply::Result(v) => v,
                Reply::Error { code, message, .. } => return Err(self.misfit(format!("doesn't list its tools: {message} ({code})"))),
                Reply::Refused => return Err(self.misfit(format!("doesn't list its tools (HTTP {})", got.status.as_u16()))),
            };
            // negative counts as 0
            let ttl = page["ttlMs"].as_f64().map(|ms| Duration::from_millis(ms.max(0.0) as u64));
            keep = if first { ttl } else { keep.min(ttl) };
            shared &= page["cacheScope"] == "public";
            all.add(&self.ctx, &self.server, &mut page);
            // an empty cursor is one too
            cursor = page["nextCursor"].as_str().map(str::to_owned);
            if cursor.is_none() || all.full {
                return Ok((List { tools: all.tools, era, kept: false }, keep, shared));
            }
        }
        rondine::warn!(self.ctx, "an MCP server has too many pages of tools; the rest is left out", server = self.server.name, used = all.tools.len());
        Ok((List { tools: all.tools, era, kept: false }, keep, shared))
    }

    /// Whether this answer to a new request comes from an older server.
    fn is_older(&self, reply: &Reply) -> Result<bool> {
        Ok(match reply {
            // required since the new version
            Reply::Result(v) => !v["resultType"].is_string(),
            Reply::Error { code: UNSUPPORTED_VERSION, supported, .. } => {
                if !supported.iter().any(|v| OLDER.contains(&v.as_str())) {
                    return Err(self.misfit("speaks no version of the protocol that this client knows"));
                }
                true
            }
            Reply::Error { code: HEADER_MISMATCH | MISSING_CAPABILITY, .. } => false,
            Reply::Error { .. } | Reply::Refused => true,
        })
    }

    pub async fn call(&self, era: Era, tool: &McpTool, input: &Value) -> Result<Called> {
        let params = json!({ "name": tool.name, "arguments": input });
        let got = match era {
            Era::Modern => {
                let mut headers = vec![("mcp-name".to_owned(), encode(&tool.name))];
                for p in header::params(&tool.input).map_err(Error::internal)? {
                    headers.extend(p.value(input)?.map(|v| (format!("mcp-param-{}", p.name), v)));
                }
                self.modern("tools/call", params, headers).await?
            }
            Era::Older => {
                if let Err(e) = self.session(None).await {
                    // the server may have been updated; only the handshake was sent
                    return if e.kind() == self.server.fault() && !self.refused.load(Ordering::Relaxed) { Ok(Called::OutOfDate(e)) } else { Err(e) };
                }
                self.older("tools/call", params).await?
            }
        };
        let status = got.status.as_u16();
        match got.reply {
            Reply::Result(v) => Ok(Called::Done(v)),
            Reply::Error { code: HEADER_MISMATCH | UNSUPPORTED_VERSION, message, .. } => Ok(Called::OutOfDate(self.misfit(format!("refuses the call: {message}")))),
            Reply::Error { code: INVALID_PARAMS, message, .. } => Err(Error::invalid(message)),
            Reply::Error { code, message, .. } => {
                let e = self.unavailable(format!("couldn't run the tool: {message} ({code})"));
                // refused before it ran, for example by a server that now wants a session
                if got.status.is_success() { Err(e) } else { Ok(Called::OutOfDate(e)) }
            }
            Reply::Refused => Ok(Called::OutOfDate(self.misfit(format!("refuses the call (HTTP {status})")))),
        }
    }
}

impl Session {
    fn headers(&self) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("mcp-protocol-version", HeaderValue::from_static(self.version));
        if let Some(id) = &self.id {
            h.insert("mcp-session-id", id.clone());
        }
        h
    }
}

fn info() -> Value {
    json!({ "name": "rondine", "version": env!("CARGO_PKG_VERSION") })
}

/// One message, or several: version 2025-03-26 allowed that.
fn messages(text: &[u8]) -> impl Iterator<Item = Value> {
    let all = match serde_json::from_slice(text) {
        Ok(Value::Array(all)) => all,
        Ok(v) => vec![v],
        Err(_) => Vec::new(),
    };
    all.into_iter().filter(Value::is_object)
}

fn answers(m: &Value, id: Option<u64>) -> bool {
    m["method"].is_null() && id.is_some_and(|id| m["id"] == id) && (m["result"].is_object() || m["error"].is_object())
}

/// Takes the key out of everything the server sent.
fn hide(mut m: Value, key: Option<&str>) -> Value {
    fn walk(v: &mut Value, key: &str) {
        match v {
            Value::String(s) if s.contains(key) => *s = s.replace(key, "(hidden)"),
            Value::Array(a) => a.iter_mut().for_each(|v| walk(v, key)),
            Value::Object(o) => {
                if o.keys().any(|k| k.contains(key)) {
                    *o = std::mem::take(o).into_iter().map(|(k, v)| (k.replace(key, "(hidden)"), v)).collect();
                }
                o.values_mut().for_each(|v| walk(v, key));
            }
            _ => {}
        }
    }
    // a very short one would only damage the answer
    if let Some(key) = key.filter(|k| k.len() >= 8) {
        walk(&mut m, key);
    }
    m
}
