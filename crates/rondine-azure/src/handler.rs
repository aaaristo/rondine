//! The Azure Functions custom handler: one HTTP server receives every event the app needs.
//!
//! - HTTP requests are reverse-proxied as they are (`enableProxyingHttpRequest`, route prefix `""`),
//!   so streaming responses (SSE) reach the client chunk by chunk.
//! - Cosmos DB change feed, queue and timer triggers arrive as `POST /<function name>` with the
//!   custom handler invocation payload (`{"Data": {...}, "Metadata": {...}}`). Function names are
//!   `rondine-change-<table>`, `rondine-queue-<queue>` and `rondine-tick-<schedule>`
//!   (see [`function_name`]), so the name alone says what to run.
//!
//! A failed invocation answers HTTP 500, so the Functions host retries it: change feed batches
//! through the function's retry policy, queue messages by making them visible again. The queue
//! extension's `maxDequeueCount` is app-wide, so per-queue `max_attempts` is enforced here: after
//! the last attempt fails, the message moves to `<queue>-poison` and the invocation succeeds.

use crate::docs::doc_from_item;
use crate::platform::AzurePlatform;
use crate::queues::poison_queue;
use bytes::Bytes;
use rondine::change::RawChange;
use rondine::http::{ApiError, IntoResponse, RawRequest, RawResponse, StatusCode};
use rondine::limits::MAX_BODY_BYTES;
use rondine::queue::RawMessage;
use rondine::schedule::Tick;
use rondine::{App, Ctx, Error, Result, Timestamp};
use http_body_util::{BodyExt, Full, Limited};
use serde_json::{json, Value};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Invocation payloads can carry a batch of up to 100 documents of 400 KB each.
const MAX_INVOCATION_BYTES: usize = 64 * 1024 * 1024;

pub const CHANGE_PREFIX: &str = "rondine-change-";
pub const QUEUE_PREFIX: &str = "rondine-queue-";
pub const TICK_PREFIX: &str = "rondine-tick-";
/// The HTTP-triggered function that receives every request.
pub const HTTP_FUNCTION: &str = "rondine-http";
/// The function for the pieces of fan-outs. Its caller needs no function key, because the app checks the signature.
pub const PIECE_FUNCTION: &str = "rondine-piece";

/// What a trigger function is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Trigger {
    Change(String),
    Queue(String),
    Tick(String),
}

/// The function name of a trigger (also the folder name in the deployment package).
pub fn function_name(t: &Trigger) -> String {
    match t {
        Trigger::Change(table) => format!("{CHANGE_PREFIX}{table}"),
        Trigger::Queue(queue) => format!("{QUEUE_PREFIX}{queue}"),
        Trigger::Tick(schedule) => format!("{TICK_PREFIX}{schedule}"),
    }
}

/// The trigger behind a function name, if it is one of ours.
pub fn parse_function(name: &str) -> Option<Trigger> {
    if let Some(t) = name.strip_prefix(CHANGE_PREFIX) {
        Some(Trigger::Change(t.to_owned()))
    } else if let Some(q) = name.strip_prefix(QUEUE_PREFIX) {
        Some(Trigger::Queue(q.to_owned()))
    } else {
        name.strip_prefix(TICK_PREFIX).map(|s| Trigger::Tick(s.to_owned()))
    }
}

/// The outcome of an invocation: HTTP status and response payload for the host.
#[derive(Debug, Clone)]
pub struct Invocation {
    pub status: u16,
    pub payload: Value,
}

impl Invocation {
    fn ok(logs: Vec<String>) -> Self {
        Invocation { status: 200, payload: json!({ "Outputs": {}, "Logs": logs, "ReturnValue": null }) }
    }
    fn failed(e: impl std::fmt::Display) -> Self {
        let msg = format!("rondine-azure: {e}");
        eprintln!("{msg}");
        Invocation { status: 500, payload: json!({ "Outputs": {}, "Logs": [msg], "ReturnValue": null }) }
    }
    pub fn succeeded(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// A trigger's JSON data. The host serializes what the trigger hands over, and the Cosmos DB
/// trigger hands over JSON text, so the documents arrive encoded twice: a string that holds a
/// JSON string that holds the array. Unwraps strings until something else is inside.
fn data_value(v: &Value) -> Value {
    let mut v = v.clone();
    while let Value::String(s) = &v {
        match serde_json::from_str(s) {
            Ok(inner) => v = inner,
            Err(_) => break,
        }
    }
    v
}

/// The text of a queue message, which the host passes as a JSON string inside a string. Only
/// that one layer is removed: the message itself may be a JSON string.
fn message_text(s: &str) -> String {
    serde_json::from_str::<String>(s).unwrap_or_else(|_| s.to_owned())
}

fn number(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str().and_then(|s| s.trim_matches('"').parse().ok()))
}

/// Azure's front end puts these on every request from outside, and a client can't take them away. The
/// host calls triggers directly, so an invocation has none of them.
const OUTSIDE: [&str; 7] = ["x-forwarded-for", "x-forwarded-host", "x-forwarded-proto", "x-arr-log-id", "x-arr-ssl", "client-ip", "disguised-host"];

/// The function a request from the host invokes. Requests from outside reach this server with their own
/// path, so without this check anyone could send queue messages, ticks and changes.
fn invoked<'a>(method: &rondine::http::Method, path: &'a str, headers: &rondine::http::HeaderMap) -> Option<&'a str> {
    let function = path.trim_start_matches('/');
    let ours = method == rondine::http::Method::POST && !OUTSIDE.iter().any(|h| headers.contains_key(*h)) && parse_function(function).is_some();
    ours.then_some(function)
}

/// The host that the client used, as far as the app can know it: the Functions host may put its own connection there, or nothing.
/// Then it is the app's own address.
fn restore_host(headers: &mut rondine::http::HeaderMap, own_url: Option<&str>) {
    let sent = headers.get("host").and_then(|v| v.to_str().ok()).unwrap_or_default();
    let local = matches!(sent.split(':').next(), Some("" | "localhost" | "127.0.0.1" | "0.0.0.0")) || sent.starts_with('[');
    let own = own_url.and_then(|u| u.split_once("://")).and_then(|(_, host)| host.trim_end_matches('/').parse().ok());
    if let Some(own) = own.filter(|_| local) {
        headers.insert("host", own);
    }
}

/// The app plus everything it runs with.
pub struct Handler {
    pub app: Arc<App>,
    pub ctx: Ctx,
    pub platform: Arc<AzurePlatform>,
    /// Whether telemetry is about to be sent.
    sending: Arc<AtomicBool>,
}

impl Handler {
    pub fn new(app: App, platform: Arc<AzurePlatform>) -> Self {
        let ctx = Ctx::new(platform.clone());
        Handler { app: Arc::new(app), ctx, platform, sending: Default::default() }
    }

    /// Sends telemetry shortly after the answer, for all requests of that time together. The process
    /// keeps running between requests.
    fn flush_soon(&self) {
        if self.sending.swap(true, Ordering::SeqCst) {
            return;
        }
        let (sending, flush) = (self.sending.clone(), self.app.flush(&self.ctx));
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            sending.store(false, Ordering::SeqCst);
            flush.await;
        });
    }

    /// Runs one trigger invocation.
    pub async fn invoke(&self, function: &str, payload: &Value) -> Invocation {
        match parse_function(function) {
            Some(Trigger::Change(table)) => self.changes(&table, payload).await,
            Some(Trigger::Queue(queue)) => self.message(&queue, payload).await,
            Some(Trigger::Tick(name)) => self.tick(&name, payload).await,
            None => Invocation::failed(format!("unknown function `{function}`")),
        }
    }

    async fn changes(&self, table: &str, payload: &Value) -> Invocation {
        let docs = match payload["Data"].as_object().and_then(|d| d.values().next()).map(data_value) {
            Some(Value::Array(docs)) => docs,
            Some(doc @ Value::Object(_)) => vec![doc],
            // never skip these: answering "ok" would drop the changes for good
            Some(_) => return Invocation::failed("change feed invocation whose documents are not readable"),
            None => return Invocation::failed("change feed invocation without documents"),
        };
        for item in &docs {
            let doc = match doc_from_item(item) {
                Ok(d) => d,
                Err(e) => {
                    eprintln!("rondine-azure: skipping a change that is not a rondine item: {e}");
                    continue;
                }
            };
            if let Err(e) = self.app.handle_change(&self.ctx, RawChange { table: table.to_owned(), doc }).await {
                // the whole batch is retried, keeping per-partition order
                return Invocation::failed(format!("change handler failed: {e}"));
            }
        }
        Invocation::ok(vec![format!("{} change(s) of {table}", docs.len())])
    }

    async fn message(&self, queue: &str, payload: &Value) -> Invocation {
        let body: Bytes = match payload["Data"].as_object().and_then(|d| d.values().next()) {
            Some(Value::String(s)) => Bytes::from(message_text(s)),
            Some(other) => Bytes::from(other.to_string()),
            None => return Invocation::failed("queue invocation without a message"),
        };
        let meta = &payload["Metadata"];
        let attempt = number(&meta["DequeueCount"]).unwrap_or(1) as u32;
        let id = meta["Id"].as_str().unwrap_or_default().trim_matches('"').to_owned();
        let max = self.app.max_attempts(queue);
        // dead letters keep the message as it came
        let read = if queue == rondine::arrivals::QUEUE { crate::arrivals::from_event_grid(&body, self.platform.bindings()) } else { body.clone() };
        let res = self.app.handle_message(&self.ctx, RawMessage { queue: queue.to_owned(), id: id.clone(), body: read, attempt }).await;
        match res {
            Ok(()) => Invocation::ok(vec![]),
            Err(e) if attempt >= max => match self.dead_letter(queue, &body).await {
                Ok(poison) => {
                    let msg = format!("message {id} on {queue} failed on its last attempt ({attempt} of {max}), moved to {poison}: {e}");
                    eprintln!("rondine-azure: {msg}");
                    Invocation::ok(vec![msg])
                }
                Err(dl) => Invocation::failed(format!("message {id} failed ({e}) and could not be dead-lettered: {dl}")),
            },
            Err(e) => Invocation::failed(format!("message {id} on {queue} failed (attempt {attempt} of {max}): {e}")),
        }
    }

    async fn dead_letter(&self, queue: &str, body: &Bytes) -> Result<String> {
        let physical = self.platform.bindings().queue(queue)?;
        let poison = poison_queue(physical);
        let text = std::str::from_utf8(body).map_err(|_| Error::internal("message is not UTF-8"))?;
        self.platform.queue_client().put(&poison, text, Duration::ZERO).await?;
        Ok(poison)
    }

    async fn tick(&self, name: &str, payload: &Value) -> Invocation {
        let now = payload["Metadata"]["sys"]["UtcNow"].as_str().and_then(Timestamp::parse_rfc3339).unwrap_or_else(|| self.ctx.now());
        // timer triggers fire on the minute; the run was due at the start of it
        let scheduled_at = Timestamp::from_millis(now.as_millis() - now.as_millis().rem_euclid(60_000));
        match self.app.handle_tick(&self.ctx, Tick::new(name.to_owned(), scheduled_at)).await {
            Ok(()) => Invocation::ok(vec![]),
            Err(e) => Invocation::failed(format!("schedule {name} failed: {e}")),
        }
    }

    /// Routes one request from the Functions host: a trigger invocation or a forwarded HTTP request.
    pub async fn route(&self, mut req: RawRequest) -> RawResponse {
        if let Some(function) = invoked(&req.method, &req.path, &req.headers) {
            let payload: Value = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(e) => return ApiError::bad_request(format!("invalid invocation payload: {e}")).into_response(),
            };
            let out = self.invoke(function, &payload).await;
            let status = StatusCode::from_u16(out.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            return RawResponse::json(status, &out.payload);
        }
        if req.body.len() > MAX_BODY_BYTES {
            return ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "request body is larger than the portable 6 MB").into_response();
        }
        if req.path == rondine::fan_out::ROUTE && req.method == rondine::http::Method::POST && !self.app.piece_defs().is_empty() {
            return match self.platform.is_own(&req).await {
                Ok(true) => {
                    let mut res = RawResponse::new(StatusCode::OK);
                    res.body = Bytes::from(self.app.handle_piece(&self.ctx, &req.body).await).into();
                    res
                }
                Ok(false) => ApiError::forbidden("only the app itself starts pieces").into_response(),
                Err(e) => {
                    rondine::warn!(self.ctx, "could not check who sends a piece of a fan-out", error = e.message());
                    ApiError::forbidden("only the app itself starts pieces").into_response()
                }
            };
        }
        if let Some(key) = rondine::operate::key(&req) {
            return match self.platform.may_operate(key, self.ctx.now()).await {
                Ok(true) => self.app.handle_operation_http(&self.ctx, &req).await,
                Ok(false) => rondine::operate::refused(),
                Err(e) => {
                    rondine::warn!(self.ctx, "could not check who sends a `rondine` command", error = e.message());
                    rondine::operate::refused()
                }
            };
        }
        if req.path == rondine::mailbox::ROUTE {
            return self.app.handle_email_http(&self.ctx, &req).await;
        }
        if let Some(res) = rondine::front::refuse(&self.ctx, &mut req).await {
            return res;
        }
        restore_host(&mut req.headers, self.platform.bindings().own_url.as_deref());
        // the function timeout is long enough for streams, so the deadline (until the
        // response starts) is enforced here, a little longer than the app's own code should take
        let deadline = self.app.deadline(&req);
        let cors = rondine::cors::Cors::new(&self.ctx, &req.headers);
        match tokio::time::timeout(deadline + std::time::Duration::from_secs(5), self.app.handle_http(&self.ctx, req)).await {
            Ok(res) => res,
            Err(_) => rondine::front::no_store(cors.apply(ApiError::new(StatusCode::GATEWAY_TIMEOUT, rondine::app::too_late(deadline)).into_response())),
        }
    }

    async fn handle_hyper(&self, req: hyper::Request<hyper::body::Incoming>) -> hyper::Response<ResBody> {
        let (parts, body) = req.into_parts();
        let uri = parts.uri.path_and_query().map(|p| p.as_str().to_owned()).unwrap_or_else(|| "/".to_owned());
        let invocation = invoked(&parts.method, parts.uri.path(), &parts.headers).is_some();
        let limit = if invocation { MAX_INVOCATION_BYTES } else { MAX_BODY_BYTES };
        let res = match Limited::new(body, limit).collect().await {
            Ok(collected) => {
                let mut raw = RawRequest::new(parts.method, &uri);
                raw.headers = parts.headers;
                raw.body = collected.to_bytes();
                let res = self.route(raw).await;
                self.flush_soon();
                self.app.flush_after_stream(&self.ctx, res)
            }
            Err(_) => ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "request body is larger than the portable 6 MB").into_response(),
        };
        let mut builder = hyper::Response::builder().status(res.status);
        if let Some(h) = builder.headers_mut() {
            h.extend(res.headers);
        }
        builder.body(hyper_body(res.body)).unwrap_or_else(|_| hyper::Response::new(hyper_body(Bytes::new().into())))
    }

    /// Serves the Functions host on `addr` until the process ends.
    pub async fn serve(self: Arc<Self>, addr: SocketAddr) -> Result<()> {
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper_util::rt::TokioIo;
        let listener =
            tokio::net::TcpListener::bind(addr).await.map_err(|e| Error::unavailable(format!("cannot listen on {addr}: {e}")))?;
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("rondine-azure: accept failed: {e}");
                    continue;
                }
            };
            let handler = self.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req| {
                    let handler = handler.clone();
                    async move { Ok::<_, Infallible>(handler.handle_hyper(req).await) }
                });
                if let Err(e) = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await {
                    eprintln!("rondine-azure: connection error: {e}");
                }
            });
        }
    }
}


/// The response body hyper sends: buffered, or chunked and flushed chunk by chunk.
type ResBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

fn hyper_body(body: rondine::http::Body) -> ResBody {
    use futures::StreamExt;
    match body {
        rondine::http::Body::Full(b) => Full::new(b).map_err(|never| match never {}).boxed_unsync(),
        rondine::http::Body::Stream(s) => http_body_util::StreamBody::new(
            s.map(|chunk| chunk.map(hyper::body::Frame::data).map_err(|e| std::io::Error::other(e.to_string()))),
        )
        .boxed_unsync(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_that_the_client_used() {
        for (sent, own, want) in [
            (None, Some("https://shop.azurewebsites.net"), Some("shop.azurewebsites.net")),
            (Some("127.0.0.1:41234"), Some("https://shop.azurewebsites.net/"), Some("shop.azurewebsites.net")),
            (Some("app.example.com"), Some("https://shop.azurewebsites.net"), Some("app.example.com")),
            (Some("localhost:7071"), None, Some("localhost:7071")),
            (None, None, None),
        ] {
            let mut headers = rondine::http::HeaderMap::new();
            sent.iter().for_each(|h| drop(headers.insert("host", h.parse().unwrap())));
            restore_host(&mut headers, own);
            assert_eq!(headers.get("host").map(|h| h.to_str().unwrap()), want, "{sent:?}");
        }
    }

    #[test]
    fn function_names_roundtrip() {
        for t in [Trigger::Change("rn-items".into()), Trigger::Queue("render-invoice".into()), Trigger::Tick("expire_abandoned".into())] {
            assert_eq!(parse_function(&function_name(&t)), Some(t));
        }
        assert_eq!(parse_function("customers"), None);
        assert_eq!(parse_function(HTTP_FUNCTION), None);
    }

    #[test]
    fn requests_from_outside_invoke_nothing() {
        use rondine::http::{HeaderMap, HeaderValue, Method};
        let none = HeaderMap::new();
        assert_eq!(invoked(&Method::POST, "/rondine-tick-expire", &none), Some("rondine-tick-expire"));
        assert_eq!(invoked(&Method::GET, "/rondine-tick-expire", &none), None);
        assert_eq!(invoked(&Method::POST, "/customers", &none), None);
        for h in OUTSIDE {
            let headers = HeaderMap::from_iter([(h.parse().unwrap(), HeaderValue::from_static(""))]);
            assert_eq!(invoked(&Method::POST, "/rondine-queue-render-invoice", &headers), None, "{h}");
        }
    }

    #[test]
    fn data_values() {
        assert_eq!(data_value(&json!("[1,2]")), json!([1, 2]));
        assert_eq!(data_value(&json!("not json")), json!("not json"));
        // what the Functions host really sends for a Cosmos DB trigger
        let twice = Value::String(json!([{ "id": "k" }]).to_string()).to_string();
        assert_eq!(data_value(&Value::String(twice)), json!([{ "id": "k" }]));
        // queue messages lose the host's layer and nothing else
        assert_eq!(message_text(r#""{\"id\":1}""#), r#"{"id":1}"#);
        assert_eq!(message_text(r#"{"id":1}"#), r#"{"id":1}"#);
        assert_eq!(message_text(r#""\"text\"""#), r#""text""#);
        assert_eq!(number(&json!("3")), Some(3));
        assert_eq!(number(&json!(2)), Some(2));
    }
}
