//! Debug lines about everything that goes in and out of a handler, on every target alike.
//!
//! With the log level `debug` every operation on a table, bucket or queue, every request sent and every
//! call to another app gets a line: what it was, on which key, how long it took and how it ended. The
//! contents are only added until the time in [`PAYLOADS_VAR`]; that also adds a line with the contents
//! of every request, message and change the app receives.
//!
//! Hidden in contents: values of the app's secrets; headers, fields and URL parameters with names such
//! as `authorization`, `password`, `token` or `signature`; and the fields the app names with
//! [`App::sensitive`](crate::App::sensitive). Contents are cut at [`MAX_CONTENTS`]; files that aren't
//! text, and streams, are only described.

use crate::app::percent_decode;
use crate::blob::{Blob, BlobInfo, BlobList, BlobRange, BlobStore, ByteRange, PresignMethod, PresignedRequest};
use crate::ctx::Platform;
use crate::entity::Meta;
use crate::error::{Error, Result};
use crate::fan_out::{Outcome, PieceCall};
use crate::fetch::{FetchRequest, FetchResponse, FetchStream};
use crate::http::{Body, HeaderMap, RawRequest, RawResponse};
use crate::log::{Level, Line, Trace, LEVEL_VAR};
use crate::otel::Otel;
use crate::patch::PatchOp;
use crate::queue::QueueStore;
use crate::store::{DocStore, QueryPage, QueryRequest, ReplicatedWrite, StoredDoc, WriteKind, WriteOp};
use crate::time::Timestamp;
use crate::hand_over::UploadLinks;
use crate::upload::{UploadAt, UploadPart};
use crate::BoxFuture;
use async_trait::async_trait;
use bytes::Bytes;
use serde_json::{json, Map, Value};
use std::sync::Arc;
use std::time::Duration;

/// Environment variable with the time (RFC 3339) until which contents are logged. While they are, the
/// log level is `debug`.
pub const PAYLOADS_VAR: &str = "RONDINE_LOG_PAYLOADS_UNTIL";
/// The most of one body, document or message that goes into a line, in bytes.
pub const MAX_CONTENTS: usize = 8 * 1024;
/// Contents larger than this are only described.
const MAX_READ: usize = 1024 * 1024;
const HIDDEN: &str = "(hidden)";

/// Whether contents are logged now.
pub(crate) fn payloads(platform: &dyn Platform) -> bool {
    platform.var(PAYLOADS_VAR).and_then(|v| Timestamp::parse_rfc3339(&v)).is_some_and(|until| platform.now() < until)
}

/// The lowest level that is written now.
pub(crate) fn lowest(platform: &dyn Platform) -> Level {
    if payloads(platform) {
        return Level::Debug;
    }
    platform.var(LEVEL_VAR).and_then(|v| Level::parse(&v)).unwrap_or(Level::Info)
}

/// What must not be in a log.
#[derive(Clone)]
pub(crate) struct Hide {
    names: Vec<String>,
    secrets: Vec<String>,
}

/// Parts of names that hide their value anywhere.
const NAME_PARTS: &[&str] = &[
    "password", "passwd", "passphrase", "secret", "token", "authorization", "cookie", "signature", "credential", "apikey", "privatekey", "accesskey",
    "functionskey", "sessionid",
];
/// Whole names that do.
const NAMES: &[&str] = &["auth", "pwd", "pin", "cvc", "cvv", "sig", "jwt"];
/// The same, for URL parameters only.
const PARAMS: &[&str] = &["key", "code", "state"];

fn plain(name: &str) -> String {
    name.chars().filter(|c| c.is_alphanumeric()).flat_map(char::to_lowercase).collect()
}

impl Hide {
    pub(crate) fn new(names: &[&str], secrets: Vec<String>) -> Self {
        let mut secrets: Vec<String> = secrets.into_iter().filter(|s| !s.trim().is_empty()).collect();
        // a secret that contains another one first
        secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
        Hide { names: names.iter().map(|n| plain(n)).collect(), secrets }
    }

    /// The same, and without the credentials in the headers of this request: an answer may repeat them, and a user's token or a
    /// key from a table is no secret that the app declared.
    fn with_credentials(&self, headers: &HeaderMap) -> Self {
        let mut all = self.secrets.clone();
        for v in headers.iter().filter(|(k, v)| v.is_sensitive() || self.name(k.as_str())).filter_map(|(_, v)| v.to_str().ok()) {
            // `Bearer <token>`; a very short one would only damage the log
            all.extend(v.split([' ', ';', ',']).filter(|part| part.len() >= 8).map(str::to_owned));
        }
        all.sort_by_key(|s| std::cmp::Reverse(s.len()));
        Hide { names: self.names.clone(), secrets: all }
    }

    fn name(&self, name: &str) -> bool {
        let n = plain(name);
        NAME_PARTS.iter().any(|p| n.contains(p)) || NAMES.contains(&n.as_str()) || self.names.contains(&n)
    }

    fn secret(&self, text: &str) -> bool {
        self.secrets.iter().any(|s| text.contains(s.as_str()))
    }

    fn value(&self, v: Value) -> Value {
        match v {
            Value::Object(o) => Value::Object(
                o.into_iter().map(|(k, v)| if self.name(&k) && !v.is_null() { (self.text(&k), HIDDEN.into()) } else { (self.text(&k), self.value(v)) }).collect(),
            ),
            Value::Array(a) => match &a[..] {
                // a header in a list of pairs
                [Value::String(k), Value::String(_)] if self.name(k) => json!([k, HIDDEN]),
                _ => a.into_iter().map(|v| self.value(v)).collect(),
            },
            Value::String(s) => match serde_json::from_str::<Value>(&s) {
                Ok(inner) if inner.is_object() || inner.is_array() => self.value(inner).to_string().into(),
                _ => self.text(&s).into(),
            },
            Value::Number(n) if self.secrets.contains(&n.to_string()) => HIDDEN.into(),
            v => v,
        }
    }

    /// Text without secrets, and without the credentials in any URL.
    fn text(&self, text: &str) -> String {
        let mut s = text.to_owned();
        for secret in &self.secrets {
            s = s.replace(secret.as_str(), HIDDEN);
        }
        let mut out = String::with_capacity(s.len());
        let mut rest = s.as_str();
        while let Some(at) = rest.find("://") {
            let (before, url) = rest.split_at(at + 3);
            let end = url.find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>' | '`')).unwrap_or(url.len());
            out.push_str(before);
            out.push_str(&self.after_scheme(&url[..end]));
            rest = &url[end..];
        }
        out + rest
    }

    /// `user:password@host/path?query#fragment`.
    fn after_scheme(&self, url: &str) -> String {
        let (url, fragment) = url.split_once('#').map_or((url, ""), |(u, f)| (u, f));
        let (place, query) = url.split_once('?').map_or((url, None), |(p, q)| (p, Some(q)));
        let (host, path) = place.split_at(place.find('/').unwrap_or(place.len()));
        let host = host.rsplit_once('@').map_or(host.to_owned(), |(_, h)| format!("{HIDDEN}@{h}"));
        let mut out = host + &self.path(path);
        if let Some(q) = query {
            out.push('?');
            out.push_str(&self.query(q));
        }
        if !fragment.is_empty() {
            // sign-in flows put tokens there
            out.push('#');
            out.push_str(HIDDEN);
        }
        out
    }

    fn path(&self, path: &str) -> String {
        let clean = |seg: &str| if percent_decode(seg).is_none_or(|s| self.secret(&s)) { HIDDEN.to_owned() } else { seg.to_owned() };
        path.split('/').map(clean).collect::<Vec<_>>().join("/")
    }

    /// A query string or a form.
    fn query(&self, query: &str) -> String {
        let clean = |pair: &str| {
            let Some((k, v)) = pair.split_once('=') else {
                return if percent_decode(pair).is_none_or(|p| self.secret(&p)) { HIDDEN.to_owned() } else { pair.to_owned() };
            };
            let decoded = |s: &str| percent_decode(&s.replace('+', " "));
            let hidden = match (decoded(k), decoded(v)) {
                (Some(k), Some(v)) => self.name(&k) || PARAMS.contains(&plain(&k).as_str()) || self.secret(&k) || self.secret(&v) || v.contains("://"),
                _ => true,
            };
            if hidden { format!("{k}={HIDDEN}") } else { pair.to_owned() }
        };
        query.split('&').map(clean).collect::<Vec<_>>().join("&")
    }

    fn headers(&self, headers: &HeaderMap) -> Value {
        let mut out = Map::new();
        for (k, v) in headers {
            let v = match v.to_str() {
                // a key from a table can be in a header of any name
                Ok(_) if v.is_sensitive() || self.name(k.as_str()) => HIDDEN.to_owned(),
                Ok(v) => self.text(v),
                Err(_) => "(not text)".to_owned(),
            };
            match out.get_mut(k.as_str()) {
                Some(Value::String(have)) => *have = format!("{have}, {v}"),
                _ => drop(out.insert(k.as_str().to_owned(), v.into())),
            }
        }
        fit(Value::Object(out))
    }

    fn body(&self, body: &[u8], content_type: Option<&str>) -> Value {
        if body.is_empty() {
            return Value::Null;
        }
        let kind = content_type.unwrap_or_default().split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
        let described = |what: &str| Value::from(format!("({what}{}{} bytes)", if what.is_empty() { "" } else { ", " }, body.len()));
        if body.len() > MAX_READ {
            return described(&kind);
        }
        let text = std::str::from_utf8(body);
        if kind.is_empty() || kind.ends_with("json") {
            return match serde_json::from_slice::<Value>(body) {
                Ok(v) => fit(self.value(v)),
                // names can't be found in it, so nothing can be hidden
                Err(_) => described(if kind.is_empty() { "" } else { "not valid JSON" }),
            };
        }
        match text {
            Ok(t) if kind == "application/x-www-form-urlencoded" => fit(self.query(t).into()),
            Ok(t) if kind.starts_with("text/") => fit(self.text(t).into()),
            _ => described(&kind),
        }
    }
}

/// Cuts a value that takes more than [`MAX_CONTENTS`] in the line.
fn fit(v: Value) -> Value {
    let whole = v.to_string();
    if whole.len() <= MAX_CONTENTS {
        return v;
    }
    let (text, size) = match v {
        Value::String(s) => {
            let size = s.len();
            (s, size)
        }
        _ => {
            let size = whole.len();
            (whole, size)
        }
    };
    let mut room = MAX_CONTENTS;
    let cut: String = text
        .chars()
        .take_while(|c| {
            // as it is escaped in JSON
            let takes = match c {
                '"' | '\\' | '\n' | '\r' | '\t' => 2,
                c if c.is_control() => 6,
                c => c.len_utf8(),
            };
            let fits = takes <= room;
            room = room.saturating_sub(takes);
            fits
        })
        .collect();
    format!("{cut}… ({size} bytes)").into()
}

/// Writes the lines of one piece of work.
#[derive(Clone)]
pub(crate) struct Watch {
    platform: Arc<dyn Platform>,
    trace: Trace,
    otel: Option<Arc<Otel>>,
    /// Whether to write lines.
    lines: bool,
    /// `None`: no contents.
    hide: Option<Arc<Hide>>,
}

impl Watch {
    pub(crate) fn new(platform: Arc<dyn Platform>, trace: Trace, otel: Option<Arc<Otel>>, lines: bool, hide: Option<Arc<Hide>>) -> Self {
        Watch { platform, trace, otel, lines, hide }
    }

    /// The platform, with a line for everything done with it.
    pub(crate) fn platform(self) -> Arc<dyn Platform> {
        Arc::new(self)
    }

    fn line(&self, message: String, kind: &str, started: Timestamp) -> Line {
        let now = self.platform.now();
        Line { time: now, level: Level::Debug, message, trace: self.trace.id(), fields: Map::new() }
            .field("kind", kind)
            .field("ms", &(now.as_millis() - started.as_millis()).max(0))
    }

    fn contents(&self, line: Line, name: &str, f: impl FnOnce(&Hide) -> Value) -> Line {
        match self.hide.as_deref().map(f) {
            Some(v) if !v.is_null() => line.field(name, &v),
            _ => line,
        }
    }

    /// Without contents only the kind of error: messages may repeat a URL or an answer.
    fn end<T>(&self, line: Line, done: &Result<T>) {
        if let Some(o) = &self.otel {
            o.operation(self.trace, self.platform.random_u128(), &line, done.as_ref().err());
        }
        if !self.lines {
            return;
        }
        let line = match (done, self.hide.as_deref()) {
            (Ok(_), _) => line,
            (Err(e), Some(h)) => line.field("error", &fit(h.text(&e.to_string()).into())),
            (Err(e), None) => line.field("error", &format!("{:?}", e.kind())),
        };
        self.platform.log(&line);
    }

    pub(crate) fn received(&self, req: &Request, res: &RawResponse) {
        let Some(h) = &self.hide.as_deref().map(|h| h.with_credentials(&req.headers)) else { return };
        let body = match &res.body {
            Body::Full(b) => h.body(b, res.headers.get("content-type").and_then(|v| v.to_str().ok())),
            Body::Stream(_) => "(stream)".into(),
        };
        let mut url = h.path(&req.path);
        if let Some(q) = &req.query {
            url = format!("{url}?{}", h.query(q));
        }
        let line = Line { time: self.platform.now(), level: Level::Debug, message: "contents of the request".into(), trace: self.trace.id(), fields: Map::new() }
            .field("url", &fit(url.into()))
            .field("headers", &h.headers(&req.headers))
            .field("body", &h.body(&req.body, req.headers.get("content-type").and_then(|v| v.to_str().ok())))
            .field("answer_headers", &h.headers(&res.headers))
            .field("answer", &body);
        self.platform.log(&line);
    }

    /// The contents of a message or a change, before its handler runs.
    pub(crate) fn delivered(&self, kind: &str, name: &str, body: impl FnOnce() -> Value) {
        let Some(h) = self.hide.as_deref() else { return };
        let line = Line { time: self.platform.now(), level: Level::Debug, message: format!("contents of the {kind}"), trace: self.trace.id(), fields: Map::new() }
            .field("name", name)
            .field("body", &fit(h.value(body())));
        self.platform.log(&line);
    }
}

/// What is needed of a request after its handler consumed it.
pub(crate) struct Request {
    path: String,
    query: Option<String>,
    headers: HeaderMap,
    body: Bytes,
}

impl Request {
    pub(crate) fn of(r: &RawRequest) -> Self {
        Request { path: r.path.clone(), query: r.query.clone(), headers: r.headers.clone(), body: r.body.clone() }
    }
}

/// `https://api.example.com`, without anything that could be confidential.
fn origin(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else { return String::new() };
    let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
    format!("{scheme}://{}", host.rsplit('@').next().unwrap_or_default())
}

/// A streamed answer that is still arriving: writes its line when it ends or the app stops reading.
struct Arriving {
    w: Watch,
    started: Timestamp,
    req: FetchRequest,
    done: Result<FetchResponse>,
    size: usize,
    /// The body, only if it is going to be logged.
    kept: Vec<u8>,
}

impl Arriving {
    fn chunk(&mut self, chunk: &Result<bytes::Bytes>) {
        match chunk {
            Ok(c) => {
                self.size += c.len();
                if self.w.hide.is_some() && self.size <= MAX_READ {
                    self.kept.extend_from_slice(c);
                }
            }
            Err(e) => self.done = Err(e.clone()),
        }
    }
}

impl Drop for Arriving {
    fn drop(&mut self) {
        if let Ok(res) = &mut self.done {
            res.body = std::mem::take(&mut self.kept).into();
        }
        let line = self.w.line(format!("fetch {} {}", self.req.method, origin(&self.req.url)), "fetch", self.started).field("streamed", &true);
        fetched(&self.w, line.field("bytes", &self.size), &self.req, &self.done);
    }
}

fn fetched(w: &Watch, line: Line, req: &FetchRequest, done: &Result<FetchResponse>) {
    let w = &if req.confidential { Watch { hide: None, ..w.clone() } } else { w.clone() };
    let kind = |h: &HeaderMap| h.get("content-type").and_then(|v| v.to_str().ok()).map(str::to_owned);
    let mut line = line.field("sent_bytes", &req.body.len());
    // an address that a user entered may have a key anywhere in it
    line = w.contents(line, "url", |h| fit(if req.public_only { format!("{}/{HIDDEN}", origin(&req.url)) } else if req.url.starts_with('/') { h.after_scheme(&req.url) } else { h.text(&req.url) }.into()));
    line = w.contents(line, "headers", |h| h.headers(&req.headers));
    line = w.contents(line, "body", |h| h.body(&req.body, kind(&req.headers).as_deref()));
    if let Ok(res) = done {
        line = line.field("status", &res.status.as_u16());
        if !line.fields.contains_key("bytes") {
            line = line.field("bytes", &res.body.len());
        }
        line = w.contents(line, "answer_headers", |h| h.with_credentials(&req.headers).headers(&res.headers));
        line = w.contents(line, "answer", |h| h.with_credentials(&req.headers).body(&res.body, kind(&res.headers).as_deref()));
    }
    w.end(line, done);
}

impl Platform for Watch {
    fn docs(&self) -> Arc<dyn DocStore> {
        Arc::new(Docs { inner: self.platform.docs(), w: self.clone() })
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        Arc::new(Blobs { inner: self.platform.blobs(), w: self.clone() })
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        Arc::new(Queues { inner: self.platform.queues(), w: self.clone() })
    }
    fn fetch(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        let (w, started, copy) = (self.clone(), self.platform.now(), req.clone());
        let sent = self.platform.fetch(req);
        Box::pin(async move {
            let done = sent.await;
            fetched(&w, w.line(format!("fetch {} {}", copy.method, origin(&copy.url)), "fetch", started), &copy, &done);
            done
        })
    }
    fn fetch_stream(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchStream>> {
        let (w, started, copy) = (self.clone(), self.platform.now(), req.clone());
        let sent = self.platform.fetch_stream(req);
        Box::pin(async move {
            let not_yet = Err(crate::Error::unavailable("no answer"));
            let mut arriving = Arriving { w, started, req: copy, done: not_yet, size: 0, kept: Vec::new() };
            let res = match sent.await {
                Ok(res) => res,
                Err(e) => {
                    arriving.done = Err(e.clone());
                    return Err(e);
                }
            };
            arriving.done = Ok(FetchResponse { status: res.status, headers: res.headers.clone(), body: Default::default() });
            let body = futures::StreamExt::map(res.body, move |chunk| {
                arriving.chunk(&chunk);
                chunk
            });
            Ok(FetchStream { status: res.status, headers: res.headers, body: Box::pin(body) })
        })
    }
    fn authorize(&self, service: &str, req: FetchRequest) -> BoxFuture<'static, Result<FetchRequest>> {
        self.platform.authorize(service, req)
    }
    fn call(&self, address: &str, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        let (w, started, copy, to) = (self.clone(), self.platform.now(), req.clone(), address.to_owned());
        let sent = self.platform.call(address, req);
        Box::pin(async move {
            let done = sent.await;
            fetched(&w, w.line(format!("call {} {to}", copy.method), "call", started), &copy, &done);
            done
        })
    }
    fn run_piece(&self, call: PieceCall) -> BoxFuture<'static, Outcome> {
        let (w, started) = (self.clone(), self.platform.now());
        let (name, sent) = (call.name, call.body.len());
        let run = self.platform.run_piece(call);
        Box::pin(async move {
            let outcome = run.await;
            let line = w.line(format!("fan_out {name}"), "fan_out", started).field("sent_bytes", &sent);
            match &outcome {
                Outcome::Answer(b) => w.end(line.field("bytes", &b.len()), &Ok(())),
                Outcome::Refused(why) => w.end(line.field("refused", &true), &Err::<(), _>(Error::unavailable(why.clone()))),
                Outcome::Failed(e) => w.end(line, &Err::<(), _>(e.clone())),
            }
            outcome
        })
    }
    fn jobs(&self) -> Option<Arc<dyn crate::jobs::JobRunner>> {
        self.platform.jobs()
    }
    fn outbox(&self) -> Option<Arc<dyn crate::email::Outbox>> {
        self.platform.outbox()
    }
    fn email_service(&self) -> Option<&'static str> {
        self.platform.email_service()
    }
    fn region(&self) -> &str {
        self.platform.region()
    }
    fn target(&self) -> &str {
        self.platform.target()
    }
    fn now(&self) -> Timestamp {
        self.platform.now()
    }
    fn random_u128(&self) -> u128 {
        self.platform.random_u128()
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        self.platform.sleep(d)
    }
    fn pause(&self, d: Duration) -> BoxFuture<'static, ()> {
        self.platform.pause(d)
    }
    fn allows_localhost(&self) -> bool {
        self.platform.allows_localhost()
    }
    fn log(&self, line: &Line) {
        self.platform.log(line)
    }
    fn var(&self, name: &str) -> Option<String> {
        self.platform.var(name)
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        self.platform.secret(name)
    }
}

struct Docs {
    inner: Arc<dyn DocStore>,
    w: Watch,
}

fn key(pk: &str, sk: &str) -> String {
    if sk.is_empty() { pk.to_owned() } else { format!("{pk}/{sk}") }
}

fn body_of(d: &StoredDoc) -> Value {
    d.body.clone().unwrap_or_default()
}

fn changes(op: &PatchOp) -> Value {
    let mut all: Map<String, Value> = op.set.iter().cloned().collect();
    all.extend(op.add.iter().map(|(k, n)| (k.clone(), json!({ "add": n }))));
    Value::Object(all)
}

fn written(op: &WriteOp) -> Value {
    match &op.kind {
        WriteKind::Put(v) => v.clone(),
        WriteKind::Delete => Value::Null,
        WriteKind::Patch { patch, .. } => changes(patch),
    }
}

impl Docs {
    fn line(&self, op: &str, table: &str, started: Timestamp) -> Line {
        self.w.line(format!("table {op} {table}"), "table", started)
    }
}

#[async_trait]
impl DocStore for Docs {
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        let started = self.w.platform.now();
        let done = self.inner.get(table, pk, sk).await;
        let mut line = self.line("get", table, started).field("key", &key(pk, sk));
        if let Ok(d) = &done {
            line = line.field("found", &d.is_some());
            line = self.w.contents(line, "document", |h| d.as_ref().map_or(Value::Null, |d| fit(h.value(body_of(d)))));
        }
        self.w.end(line, &done);
        done
    }
    async fn write(&self, op: WriteOp) -> Result<Meta> {
        let started = self.w.platform.now();
        let copy = op.clone();
        let done = self.inner.write(op).await;
        let name = if matches!(copy.kind, WriteKind::Delete) { "delete" } else { "put" };
        let line = self.line(name, &copy.table, started).field("key", &key(&copy.pk, &copy.sk));
        self.w.end(self.w.contents(line, "document", |h| fit(h.value(written(&copy)))), &done);
        done
    }
    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        let started = self.w.platform.now();
        let copy = ops.clone();
        let done = self.inner.batch(ops).await;
        let line = self
            .line("batch", copy.first().map_or("", |o| o.table.as_str()), started)
            .field("keys", &fit(copy.iter().map(|o| Value::from(key(&o.pk, &o.sk))).collect()));
        self.w.end(self.w.contents(line, "documents", |h| fit(copy.iter().map(|o| h.value(written(o))).collect())), &done);
        done
    }
    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        let started = self.w.platform.now();
        let copy = q.clone();
        let done = self.inner.query(q).await;
        let mut line = self.line("query", &copy.table, started).field("key", &copy.pk);
        if let Some(i) = &copy.index {
            line = line.field("index", i);
        }
        if let Ok(p) = &done {
            line = line.field("count", &p.items.len()).field("more", &p.cursor.is_some());
            line = self.w.contents(line, "documents", |h| fit(p.items.iter().map(|d| h.value(body_of(d))).collect()));
        }
        self.w.end(line, &done);
        done
    }
    async fn apply_replicated(&self, write: ReplicatedWrite) -> Result<bool> {
        self.inner.apply_replicated(write).await
    }
    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        let started = self.w.platform.now();
        let copy = op.clone();
        let done = self.inner.patch(op).await;
        let mut line = self.line("patch", &copy.table, started).field("key", &key(&copy.pk, &copy.sk));
        line = self.w.contents(line, "changes", |h| {
            fit(h.value(changes(&copy)))
        });
        if let Ok(d) = &done {
            line = self.w.contents(line, "document", |h| fit(h.value(body_of(d))));
        }
        self.w.end(line, &done);
        done
    }
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        let started = self.w.platform.now();
        let done = self.inner.get_many(table, keys).await;
        let mut line = self.line("get_many", table, started).field("keys", &fit(keys.iter().map(|(pk, sk)| Value::from(key(pk, sk))).collect()));
        if let Ok(all) = &done {
            line = line.field("found", &all.iter().flatten().count());
            line = self.w.contents(line, "documents", |h| fit(all.iter().map(|d| d.as_ref().map_or(Value::Null, |d| h.value(body_of(d)))).collect()));
        }
        self.w.end(line, &done);
        done
    }
}

struct Blobs {
    inner: Arc<dyn BlobStore>,
    w: Watch,
}

impl Blobs {
    /// The app's static files are left out: they are public, and many.
    fn end<T>(&self, op: &str, bucket: &str, key: &str, started: Timestamp, done: &Result<T>, more: impl FnOnce(Line) -> Line) {
        if bucket != crate::assets::BUCKET {
            self.w.end(more(self.w.line(format!("bucket {op} {bucket}"), "bucket", started).field("key", key)), done);
        }
    }
}

#[async_trait]
impl BlobStore for Blobs {
    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<BlobInfo> {
        let (started, copy, kind) = (self.w.platform.now(), bytes.clone(), content_type.clone());
        let done = self.inner.put(bucket, key, bytes, content_type).await;
        self.end("put", bucket, key, started, &done, |l| self.w.contents(l.field("bytes", &copy.len()), "contents", |h| h.body(&copy, kind.as_deref())));
        done
    }
    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>> {
        let started = self.w.platform.now();
        let done = self.inner.get(bucket, key).await;
        self.end("get", bucket, key, started, &done, |l| match &done {
            Ok(Some(b)) => self.w.contents(l.field("bytes", &b.bytes.len()), "contents", |h| h.body(&b.bytes, b.content_type.as_deref())),
            Ok(None) => l.field("found", &false),
            Err(_) => l,
        });
        done
    }
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        let started = self.w.platform.now();
        let done = self.inner.head(bucket, key).await;
        self.end("head", bucket, key, started, &done, |l| match &done {
            Ok(i) => l.field("found", &i.is_some()),
            Err(_) => l,
        });
        done
    }
    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>> {
        let started = self.w.platform.now();
        let done = self.inner.get_range(bucket, key, range).await;
        // part of a file can't be read as JSON, so nothing in it could be hidden
        self.end("get_range", bucket, key, started, &done, |l| match &done {
            Ok(Some(b)) => l.field("start", &b.start).field("bytes", &b.bytes.len()),
            Ok(None) => l.field("found", &false),
            Err(_) => l,
        });
        done
    }
    async fn delete(&self, bucket: &str, key: &str) -> Result<()> {
        let started = self.w.platform.now();
        let done = self.inner.delete(bucket, key).await;
        self.end("delete", bucket, key, started, &done, |l| l);
        done
    }
    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        let started = self.w.platform.now();
        let done = self.inner.list(bucket, prefix, cursor, limit).await;
        self.end("list", bucket, prefix, started, &done, |l| match &done {
            Ok(p) => l.field("count", &p.items.len()).field("more", &p.cursor.is_some()),
            Err(_) => l,
        });
        done
    }
    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest> {
        let started = self.w.platform.now();
        let done = self.inner.presign(bucket, key, method, expires_in).await;
        self.end("presign", bucket, key, started, &done, |l| l.field("method", &format!("{method:?}").to_uppercase()));
        done
    }
    async fn create_upload(&self, bucket: &str, key: &str, content_type: Option<String>) -> Result<String> {
        let started = self.w.platform.now();
        let done = self.inner.create_upload(bucket, key, content_type).await;
        self.end("create_upload", bucket, key, started, &done, |l| l);
        done
    }
    async fn put_part(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()> {
        let (started, size) = (self.w.platform.now(), bytes.len());
        let done = self.inner.put_part(at, number, bytes).await;
        self.end("put_part", at.bucket, at.key, started, &done, |l| l.field("part", &number).field("bytes", &size));
        done
    }
    async fn presign_part(&self, at: UploadAt<'_>, number: u32, expires_in: Duration) -> Result<PresignedRequest> {
        let started = self.w.platform.now();
        let done = self.inner.presign_part(at, number, expires_in).await;
        self.end("presign_part", at.bucket, at.key, started, &done, |l| l.field("part", &number));
        done
    }
    async fn parts(&self, at: UploadAt<'_>) -> Result<Vec<UploadPart>> {
        let started = self.w.platform.now();
        let done = self.inner.parts(at).await;
        self.end("parts", at.bucket, at.key, started, &done, |l| match &done {
            Ok(p) => l.field("count", &p.len()),
            Err(_) => l,
        });
        done
    }
    async fn complete_upload(&self, at: UploadAt<'_>, parts: &[UploadPart]) -> Result<()> {
        let started = self.w.platform.now();
        let done = self.inner.complete_upload(at, parts).await;
        self.end("complete_upload", at.bucket, at.key, started, &done, |l| l.field("count", &parts.len()).field("bytes", &parts.iter().map(|p| p.size).sum::<u64>()));
        done
    }
    async fn abort_upload(&self, at: UploadAt<'_>) -> Result<()> {
        let started = self.w.platform.now();
        let done = self.inner.abort_upload(at).await;
        self.end("abort_upload", at.bucket, at.key, started, &done, |l| l);
        done
    }
    async fn presign_end(&self, at: UploadAt<'_>, parts: u32, expires_in: Duration) -> Result<UploadLinks> {
        let started = self.w.platform.now();
        let done = self.inner.presign_end(at, parts, expires_in).await;
        self.end("presign_end", at.bucket, at.key, started, &done, |l| l);
        done
    }
}

struct Queues {
    inner: Arc<dyn QueueStore>,
    w: Watch,
}

#[async_trait]
impl QueueStore for Queues {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()> {
        let (started, copy) = (self.w.platform.now(), body.clone());
        let done = self.inner.send(queue, body, delay).await;
        let line = self.w.line(format!("queue send {queue}"), "queue", started).field("bytes", &copy.len()).field("delay_ms", &(delay.as_millis() as u64));
        self.w.end(self.w.contents(line, "message_body", |h| h.body(&crate::log::out_of_message(copy).1, None)), &done);
        done
    }
}

/// The secrets to hide; an error if one can't be read, as it couldn't be hidden then. One that has no
/// value yet can't be in any contents.
pub(crate) async fn secrets(platform: &dyn Platform, names: impl Iterator<Item = &'static str>) -> std::result::Result<Vec<String>, Error> {
    futures::future::try_join_all(names.map(|n| platform.secret(n))).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hide() -> Hide {
        Hide::new(&["iban", "home_address"], vec!["s3cr3t/+x".into(), "".into(), "4711".into()])
    }

    #[test]
    fn json_is_cleaned() {
        let v = json!({
            "id": 1, "password": "a", "apiKey": 5, "IBAN": "CH1", "homeAddress": {"street": "x"}, "refresh_token": null,
            "note": "uses s3cr3t/+x here", "n": 4711, "s3cr3t/+x": 1,
            "nested": [{"client_secret": ["a"], "ok": true}],
            "headers": [["authorization", "Bearer 1"], ["accept", "x"]],
            "body": "{\"pin\":\"1234\",\"ok\":1}",
        });
        assert_eq!(
            hide().value(v),
            json!({
                "id": 1, "password": HIDDEN, "apiKey": HIDDEN, "IBAN": HIDDEN, "homeAddress": HIDDEN, "refresh_token": null,
                "note": "uses (hidden) here", "n": HIDDEN, "(hidden)": 1,
                "nested": [{"client_secret": HIDDEN, "ok": true}],
                "headers": [["authorization", HIDDEN], ["accept", "x"]],
                "body": "{\"ok\":1,\"pin\":\"(hidden)\"}",
            })
        );
    }

    #[test]
    fn an_answer_may_repeat_credentials() {
        let mut m = HeaderMap::new();
        for (k, v) in [("authorization", "Bearer eyJhbGci.a.token"), ("x-api-key", "key-from-a-table"), ("accept", "application/json")] {
            m.insert(k, v.parse().unwrap());
        }
        let mut key: crate::http::HeaderValue = "8letters".parse().unwrap();
        key.set_sensitive(true);
        m.insert("x-crm-auth", key);
        let v = json!({ "a": "you sent eyJhbGci.a.token", "b": "key-from-a-table", "c": "Bearer application/json s3cr3t/+x", "d": "8letters" });
        assert_eq!(hide().with_credentials(&m).value(v), json!({ "a": "you sent (hidden)", "b": HIDDEN, "c": "Bearer application/json (hidden)", "d": HIDDEN }));
    }

    #[test]
    fn urls_are_cleaned() {
        let h = hide();
        for (url, clean) in [
            ("see https://b.s3.amazonaws.com/a%20b?X-Amz-Signature=1&X-Amz-Date=2 now", "see https://b.s3.amazonaws.com/a%20b?X-Amz-Signature=(hidden)&X-Amz-Date=2 now"),
            ("https://x.blob.core.windows.net/a?sv=1&sig=abc%3D", "https://x.blob.core.windows.net/a?sv=1&sig=(hidden)"),
            ("https://user:pw@host/p", "https://(hidden)@host/p"),
            ("https://hooks.example.com/s3cr3t%2F%2Bx/send", "https://hooks.example.com/(hidden)/send"),
            ("https://a.com/cb?code=1&q=s3cr3t%2F%2Bx&page=2#access=3", "https://a.com/cb?code=(hidden)&q=(hidden)&page=2#(hidden)"),
            ("https://a.com/?next=https%3A%2F%2Fb.com%2F%3Fsig%3D1", "https://a.com/?next=(hidden)"),
            ("no url: a://", "no url: a://"),
        ] {
            assert_eq!(h.text(url), clean);
        }
        assert_eq!(origin("https://user:pw@api.example.com:8443/bot123/send?x=1"), "https://api.example.com:8443");
    }

    #[test]
    fn bodies() {
        let h = hide();
        assert_eq!(h.body(b"{\"a\":1}", Some("application/json; charset=utf-8")), json!({ "a": 1 }));
        assert_eq!(h.body(b"{\"a\":1}", None), json!({ "a": 1 }));
        assert_eq!(h.body(b"{\"password\":\"x", Some("application/json")), "(not valid JSON, 14 bytes)");
        assert_eq!(h.body(b"password=x&a=1+2", Some("application/x-www-form-urlencoded")), "password=(hidden)&a=1+2");
        assert_eq!(h.body(b"\x89PNG", Some("image/png")), "(image/png, 4 bytes)");
        assert_eq!(h.body(b"hello", None), "(5 bytes)");
        assert_eq!(h.body(b"", None), Value::Null);
        assert_eq!(h.body(&vec![b' '; MAX_READ + 1], Some("text/plain")), format!("(text/plain, {} bytes)", MAX_READ + 1));
    }

    #[test]
    fn long_contents_are_cut() {
        let small = json!({ "a": "é" });
        assert_eq!(fit(small.clone()), small);
        for long in [json!({ "a": "é\"\n".repeat(MAX_CONTENTS) }), Value::from("\"".repeat(MAX_CONTENTS)), Value::from("\u{1}".repeat(MAX_CONTENTS))] {
            let cut = fit(long);
            assert!(cut.is_string() && cut.to_string().len() < MAX_CONTENTS + 40, "{}", cut.to_string().len());
            assert!(cut.as_str().unwrap().ends_with(" bytes)"));
        }
    }

    #[test]
    fn headers() {
        let mut m = HeaderMap::new();
        for (k, v) in [("authorization", "Bearer x"), ("x-functions-key", "k"), ("set-cookie", "a=1"), ("accept", "a"), ("referer", "https://a.com/?token=1")] {
            m.append(k, v.parse().unwrap());
        }
        m.append("accept", "b".parse().unwrap());
        let mut key: crate::http::HeaderValue = "k".parse().unwrap();
        key.set_sensitive(true);
        m.append("x-crm-auth", key);
        assert_eq!(
            hide().headers(&m),
            json!({ "x-crm-auth": HIDDEN, "authorization": HIDDEN, "x-functions-key": HIDDEN, "set-cookie": HIDDEN, "accept": "a, b", "referer": "https://a.com/?token=(hidden)" })
        );
    }
}
