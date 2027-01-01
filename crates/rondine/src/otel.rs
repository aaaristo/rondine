//! Sends logs, traces and metrics to any service that takes OpenTelemetry's protocol (OTLP over HTTP),
//! next to the cloud's own logs. Set up per environment, in the deploy crate:
//!
//! ```ignore
//! Env::new().telemetry(otlp("https://otlp.eu01.nr-data.net").header_secret("api-key", "NEW_RELIC_KEY"))
//! ```
//!
//! - **Logs**: the app's own lines and the one Rondine writes about every piece of work. Logged contents
//!   ([`crate::watch`]) are never sent.
//! - **Traces**: a span for every request, message, change and scheduled run, with one below it for every
//!   operation on a table, bucket or queue and every request sent.
//! - **Metrics**: how long the work took, as histograms per endpoint, queue, change handler and schedule.
//!   They hold what happened since the last export (delta).
//!
//! What can't be sent is dropped, so a service that is down neither fails nor holds up the app for long.

use crate::ctx::{Ctx, Platform};
use crate::error::{Error, Result};
use crate::fetch::FetchRequest;
use crate::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use crate::log::{Level, Line, Trace};
use crate::time::Timestamp;
use crate::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// Environment variable with the [`Config`] as JSON.
pub const OTLP_VAR: &str = "RONDINE_OTLP";
/// How long one export may take.
const TIMEOUT: Duration = Duration::from_secs(3);
/// How long to leave a service alone after an export failed.
const PAUSE_MS: i64 = 60_000;
/// New Relic takes up to 1 MB, less than others.
const MAX_REQUEST: usize = 900_000;
/// The most that waits for an export, per signal.
const MAX_WAITING: usize = 4 * MAX_REQUEST;
/// New Relic cuts longer values.
const MAX_VALUE: usize = 4095;
/// New Relic takes 128 attributes.
const MAX_FIELDS: usize = 100;

/// Where to send to.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    /// The address before `/v1/logs`, `/v1/traces` and `/v1/metrics`.
    pub endpoint: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Header → name of the secret with its value.
    #[serde(default)]
    pub secret_headers: BTreeMap<String, String>,
    /// The environment's name, for `deployment.environment.name`.
    #[serde(default)]
    pub environment: String,
}

impl Config {
    /// A header with a value that may be public. It ends up in the app's settings in the cloud.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.insert(name.to_owned(), value.to_owned());
        self
    }
    /// A header whose value is in the secret `secret`, such as the service's key. Set it with
    /// `rondine secret set <env> <secret>`; the app does not have to declare it.
    pub fn header_secret(mut self, name: &str, secret: &str) -> Self {
        self.secret_headers.insert(name.to_owned(), secret.to_owned());
        self
    }
    /// What is wrong with it.
    pub fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        let host = self.endpoint.split_once("://").map(|(scheme, rest)| (scheme, rest.split(['/', ':']).next().unwrap_or_default()));
        if !matches!(host, Some(("https", h)) if !h.is_empty()) && !matches!(host, Some(("http", "localhost" | "127.0.0.1"))) {
            out.push(format!("the address `{}` must start with https:// (or http://localhost)", self.endpoint));
        }
        if self.endpoint.contains(['?', '#', '@']) {
            out.push("the address must have no credentials, `?` or `#`; use `.header_secret(..)`".to_owned());
        }
        if PATHS.iter().any(|p| self.endpoint.trim_end_matches('/').ends_with(p)) {
            out.push(format!("leave `/v1/...` out of the address `{}`; it is added for logs, traces and metrics", self.endpoint));
        }
        for (name, value) in self.headers.iter().map(|(n, v)| (n, Some(v))).chain(self.secret_headers.keys().map(|n| (n, None))) {
            if HeaderName::from_bytes(name.as_bytes()).is_err() || value.is_some_and(|v| HeaderValue::from_str(v).is_err()) {
                out.push(format!("`{name}` or its value is not a valid header"));
            }
            if name.eq_ignore_ascii_case("content-type") {
                out.push("the header `content-type` can't be changed".to_owned());
            }
            if value.is_some() && self.secret_headers.keys().any(|n| n.eq_ignore_ascii_case(name)) {
                out.push(format!("the header `{name}` is set twice"));
            }
        }
        for secret in self.secret_headers.values() {
            out.extend(crate::names::validate_config_name("secret", secret).err());
        }
        out
    }
}

// ------------------------------------------------------------------ protobuf

/// The part of the Protocol Buffers format that OTLP needs. Field numbers are those of
/// opentelemetry-proto 1.x; `rondine-local/tests/otel.rs` reads the result with the official types.
#[derive(Default, Clone)]
struct Proto(Vec<u8>);

impl Proto {
    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }
    fn tag(&mut self, field: u32, wire: u32) {
        self.varint(u64::from(field << 3 | wire));
    }
    fn uint(mut self, field: u32, v: u64) -> Self {
        self.tag(field, 0);
        self.varint(v);
        self
    }
    fn fixed(mut self, field: u32, v: u64) -> Self {
        self.tag(field, 1);
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn bytes(mut self, field: u32, v: &[u8]) -> Self {
        self.tag(field, 2);
        self.varint(v.len() as u64);
        self.0.extend_from_slice(v);
        self
    }
    fn message(self, field: u32, v: &Proto) -> Self {
        self.bytes(field, &v.0)
    }
    /// `KeyValue`s.
    fn attributes(self, field: u32, all: &[(String, Value)]) -> Self {
        all.iter().take(MAX_FIELDS).fold(self, |p, (k, v)| match any(v) {
            Some(v) => p.message(field, &Proto::default().bytes(1, k.as_bytes()).message(2, &v)),
            None => p,
        })
    }
}

fn cut(s: &str) -> &str {
    &s[..s.floor_char_boundary(MAX_VALUE)]
}

/// An `AnyValue`; lists and objects as JSON text, as not every service takes them.
fn any(v: &Value) -> Option<Proto> {
    let p = Proto::default();
    Some(match v {
        Value::Null => return None,
        Value::Bool(b) => p.uint(2, u64::from(*b)),
        Value::Number(n) => match n.as_i64() {
            Some(i) => p.uint(3, i as u64),
            None => p.fixed(4, n.as_f64().unwrap_or(0.0).to_bits()),
        },
        Value::String(s) => p.bytes(1, cut(s).as_bytes()),
        v => p.bytes(1, cut(&v.to_string()).as_bytes()),
    })
}

fn nanos(t: Timestamp) -> u64 {
    t.as_millis().max(0) as u64 * 1_000_000
}

// ------------------------------------------------------------------- collect

/// Seconds, as OpenTelemetry recommends for HTTP, and some for longer work.
const BOUNDS: [f64; 18] = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0, 30.0, 60.0, 300.0, 900.0];

#[derive(Clone)]
struct Point {
    since: u64,
    until: u64,
    sum: f64,
    min: f64,
    max: f64,
    buckets: [u64; BOUNDS.len() + 1],
}

impl Point {
    fn encode(&self, attributes: &[(String, String)]) -> Proto {
        let all: Vec<(String, Value)> = attributes.iter().map(|(k, v)| (k.clone(), attribute(k, v))).collect();
        let packed = |v: &mut dyn Iterator<Item = u64>| v.flat_map(u64::to_le_bytes).collect::<Vec<u8>>();
        Proto::default()
            .fixed(2, self.since)
            .fixed(3, self.until)
            .fixed(4, self.buckets.iter().sum())
            .fixed(5, self.sum.to_bits())
            .bytes(6, &packed(&mut self.buckets.iter().copied()))
            .bytes(7, &packed(&mut BOUNDS.iter().map(|b| b.to_bits())))
            .attributes(9, &all)
            .fixed(11, self.min.to_bits())
            .fixed(12, self.max.to_bits())
    }
}

fn attribute(name: &str, v: &str) -> Value {
    match v.parse::<u64>() {
        Ok(n) if name == STATUS => n.into(),
        _ => v.into(),
    }
}

const STATUS: &str = "http.response.status_code";

/// Metric and attributes → what was measured.
type Points = BTreeMap<(&'static str, Vec<(String, String)>), Point>;

#[derive(Default)]
struct Waiting {
    /// Encoded `LogRecord`s and `Span`s.
    logs: Vec<Proto>,
    spans: Vec<Proto>,
    bytes: [usize; 2],
    points: Points,
}

/// A finished piece of work.
pub(crate) struct Work<'a> {
    pub name: String,
    pub kind: &'a str,
    pub started: Timestamp,
    /// Attributes for the span and the metric, so only ones with few values.
    pub about: Vec<(&'static str, String)>,
    /// The type of error, and what it says.
    pub error: Option<(String, String)>,
}

/// What waits to be sent; one per app and process.
#[derive(Default)]
pub(crate) struct Otel {
    config: OnceLock<Option<Config>>,
    instance: OnceLock<String>,
    waiting: Mutex<Waiting>,
    /// Until when nothing is sent, in milliseconds: logs, spans, metrics.
    paused: [AtomicI64; 3],
}

const LOGS: usize = 0;
const SPANS: usize = 1;
const METRICS: usize = 2;
const PATHS: [&str; 3] = ["/v1/logs", "/v1/traces", "/v1/metrics"];

impl Otel {
    pub(crate) fn config(&self, platform: &dyn Platform) -> Option<&Config> {
        self.config.get_or_init(|| platform.var(OTLP_VAR).and_then(|v| serde_json::from_str(&v).ok())).as_ref()
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn add(&self, signal: usize, item: Proto) {
        let mut w = self.waiting();
        if w.bytes[signal] + item.0.len() > MAX_WAITING {
            return;
        }
        w.bytes[signal] += item.0.len();
        if signal == LOGS { w.logs.push(item) } else { w.spans.push(item) }
    }

    pub(crate) fn line(&self, trace: Trace, line: &Line) {
        let severity = match line.level {
            Level::Debug => 5,
            Level::Info => 9,
            Level::Warn => 13,
            Level::Error => 17,
        };
        let fields: Vec<(String, Value)> = line.fields.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let (id, span) = trace.bytes();
        let Some(body) = any(&line.message.as_str().into()) else { return };
        let record = Proto::default()
            .fixed(1, nanos(line.time))
            .uint(2, severity)
            .bytes(3, line.level.as_str().to_uppercase().as_bytes())
            .message(5, &body)
            .attributes(6, &fields)
            .bytes(9, &id)
            .bytes(10, &span)
            .fixed(11, nanos(line.time));
        self.add(LOGS, record);
    }

    #[allow(clippy::too_many_arguments)]
    fn span(&self, trace: Trace, parent: Option<Trace>, name: &str, kind: u64, from: Timestamp, to: Timestamp, about: &[(String, Value)], error: Option<&str>) {
        let (id, span) = trace.bytes();
        let mut p = Proto::default().bytes(1, &id).bytes(2, &span);
        if let Some(parent) = parent {
            p = p.bytes(4, &parent.bytes().1);
        }
        p = p.bytes(5, cut(name).as_bytes()).uint(6, kind).fixed(7, nanos(from)).fixed(8, nanos(to)).attributes(9, about);
        if let Some(e) = error {
            p = p.message(15, &Proto::default().bytes(2, cut(e).as_bytes()).uint(3, 2));
        }
        self.add(SPANS, p);
    }

    /// A finished request, message, change or scheduled run.
    pub(crate) fn work(&self, ctx: &Ctx, w: Work<'_>) {
        let now = ctx.now();
        let (metric, kind) = match w.kind {
            "http" => ("http.server.request.duration", 2),
            "message" => ("messaging.process.duration", 5),
            "change" => ("rondine.change.duration", 5),
            "upload" => ("rondine.upload.duration", 5),
            "piece" => ("rondine.piece.duration", 1),
            _ => ("rondine.schedule.duration", 1),
        };
        let mut about: Vec<(String, String)> = w.about.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
        if let Some((kind, _)) = &w.error {
            about.push(("error.type".into(), kind.clone()));
        }
        let all: Vec<(String, Value)> = about.iter().map(|(k, v)| (k.clone(), attribute(k, v))).collect();
        self.span(ctx.trace(), ctx.parent, &w.name, kind, w.started, now, &all, w.error.as_ref().map(|(_, text)| text.as_str()));

        let seconds = (now.as_millis() - w.started.as_millis()).max(0) as f64 / 1000.0;
        let mut waiting = self.waiting();
        // every attribute has few values, but a service that is down must not fill the memory
        if waiting.points.len() >= 2000 {
            return;
        }
        let p = waiting.points.entry((metric, about)).or_insert_with(|| Point {
            since: nanos(w.started),
            until: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: 0.0,
            buckets: [0; BOUNDS.len() + 1],
        });
        p.since = p.since.min(nanos(w.started));
        p.until = p.until.max(nanos(now)).max(p.since + 1);
        p.sum += seconds;
        (p.min, p.max) = (p.min.min(seconds), p.max.max(seconds));
        p.buckets[BOUNDS.iter().position(|b| seconds <= *b).unwrap_or(BOUNDS.len())] += 1;
    }

    /// Something the work did, from its debug line. Keys and contents stay out.
    pub(crate) fn operation(&self, within: Trace, random: u128, line: &Line, error: Option<&Error>) {
        const KEPT: [(&str, &str); 6] =
            [("status", STATUS), ("bytes", "rondine.bytes"), ("sent_bytes", "rondine.sent_bytes"), ("count", "rondine.count"), ("found", "rondine.found"), ("index", "rondine.index")];
        let mut about: Vec<(String, Value)> = KEPT.iter().filter_map(|(from, to)| Some(((*to).to_owned(), line.fields.get(*from)?.clone()))).collect();
        let kind = line.fields.get("kind").and_then(Value::as_str).unwrap_or_default();
        let subject = line.message.rsplit(' ').next().unwrap_or_default();
        about.push((
            match kind {
                "table" => "db.collection.name",
                "queue" => "messaging.destination.name",
                "bucket" => "rondine.bucket",
                "fan_out" => "rondine.handler",
                _ => "server.address",
            }
            .to_owned(),
            subject.into(),
        ));
        let ms = line.fields.get("ms").and_then(Value::as_i64).unwrap_or(0);
        let from = Timestamp::from_millis(line.time.as_millis() - ms);
        let error = error.map(|e| format!("{:?}", e.kind()));
        self.span(within.child(random), Some(within), &line.message, if kind == "queue" { 4 } else { 3 }, from, line.time, &about, error.as_deref());
    }

    // -------------------------------------------------------------------- send

    fn resource(&self, app: &str, config: &Config, platform: &dyn Platform) -> Proto {
        let instance = self.instance.get_or_init(|| format!("{:032x}", platform.random_u128()));
        let all: Vec<(String, Value)> = [
            ("service.name", app),
            ("service.instance.id", instance),
            ("deployment.environment.name", &config.environment),
            ("rondine.target", platform.target()),
            ("cloud.region", platform.region()),
        ]
        .into_iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| (k.to_owned(), v.into()))
        .collect();
        Proto::default().attributes(1, &all)
    }

    /// Sends everything that waits. Never fails; a problem is written to the cloud's own log.
    pub(crate) async fn flush(&self, app: &str, platform: &dyn Platform) {
        let Some(config) = self.config(platform) else { return };
        let w = std::mem::take(&mut *self.waiting());
        if w.logs.is_empty() && w.spans.is_empty() && w.points.is_empty() {
            return;
        }
        let paused = |signal: usize| platform.now().as_millis() < self.paused[signal].load(Ordering::Relaxed);
        if (LOGS..=METRICS).all(paused) {
            return;
        }
        let resource = self.resource(app, config, platform);
        let metrics = encode_metrics(w.points);
        let headers = match headers(config, platform).await {
            Ok(h) => h,
            Err(e) => {
                let until = platform.now().as_millis() + PAUSE_MS;
                self.paused[LOGS].store(until, Ordering::Relaxed);
                self.paused[SPANS].store(until, Ordering::Relaxed);
                return self.failed(platform, METRICS, &format!("a header could not be set: {}", e.message()));
            }
        };
        let mut all = Vec::new();
        for (signal, items) in [(LOGS, w.logs), (SPANS, w.spans), (METRICS, metrics)] {
            if paused(signal) {
                continue;
            }
            for body in requests(&resource, items) {
                let req = FetchRequest {
                    method: Method::POST,
                    url: format!("{}{}", config.endpoint.trim_end_matches('/'), PATHS[signal]),
                    headers: headers.clone(),
                    body: body.into(),
                    timeout: TIMEOUT,
                    // the key must not follow
                    follow_redirects: false,
                    service: None,
                    confidential: false,
                    public_only: false,
                };
                all.push(async move { (signal, platform.fetch(req).await) });
            }
        }
        for (signal, done) in futures::future::join_all(all).await {
            let why = match done {
                Ok(r) if r.status.is_success() => continue,
                // the answer may be binary, and may repeat what was sent
                Ok(r) if r.status == StatusCode::NOT_FOUND => format!("HTTP 404 from {}; is the address right?", PATHS[signal]),
                Ok(r) => format!("HTTP {} from {}", r.status.as_u16(), PATHS[signal]),
                Err(e) => format!("{:?}: {} could not be reached", e.kind(), PATHS[signal]),
            };
            self.failed(platform, signal, &why);
        }
    }

    fn failed(&self, platform: &dyn Platform, signal: usize, why: &str) {
        let now = platform.now();
        let before = self.paused[signal].swap(now.as_millis() + PAUSE_MS, Ordering::Relaxed);
        if before > now.as_millis() {
            return; // said already
        }
        let line = Line { time: now, level: Level::Warn, message: format!("telemetry was not sent: {why}"), trace: String::new(), fields: Default::default() };
        platform.log(&line);
    }
}

fn encode_metrics(points: Points) -> Vec<Proto> {
    let mut by_metric: BTreeMap<&str, Vec<Proto>> = BTreeMap::new();
    for ((metric, attributes), p) in points {
        by_metric.entry(metric).or_default().push(p.encode(&attributes));
    }
    let histogram = |points: &[Proto]| points.iter().fold(Proto::default(), |h, p| h.message(1, p)).uint(2, 1);
    by_metric.into_iter().map(|(name, p)| Proto::default().bytes(1, name.as_bytes()).bytes(3, b"s").message(9, &histogram(&p))).collect()
}

/// Export requests of at most [`MAX_REQUEST`]. The three signals have the same shape.
fn requests(resource: &Proto, items: Vec<Proto>) -> Vec<Vec<u8>> {
    let scope = Proto::default().bytes(1, b"rondine").bytes(2, env!("CARGO_PKG_VERSION").as_bytes());
    let mut out = Vec::new();
    let mut items = items.into_iter().peekable();
    while items.peek().is_some() {
        let mut group = Proto::default().message(1, &scope);
        let empty = group.0.len();
        while let Some(i) = items.next_if(|i| group.0.len() == empty || group.0.len() + i.0.len() < MAX_REQUEST) {
            group = group.message(2, &i);
        }
        out.push(Proto::default().message(1, &Proto::default().message(1, resource).message(2, &group)).0);
    }
    out
}

async fn headers(config: &Config, platform: &dyn Platform) -> Result<HeaderMap> {
    let mut out = HeaderMap::new();
    let mut set = |name: &str, value: &str| {
        let bad = || Error::invalid(format!("`{name}` or its value is not a valid header"));
        let (n, mut v) = (HeaderName::from_bytes(name.as_bytes()).map_err(|_| bad())?, HeaderValue::from_str(value).map_err(|_| bad())?);
        v.set_sensitive(true);
        out.insert(n, v);
        Ok::<_, Error>(())
    };
    for (name, value) in &config.headers {
        set(name, value)?;
    }
    for (name, secret) in &config.secret_headers {
        set(name, platform.secret(secret).await?.trim())?;
    }
    set("content-type", "application/x-protobuf")?;
    Ok(out)
}

/// The future of [`App::flush`](crate::App::flush).
pub(crate) fn flush(otel: Arc<Otel>, app: String, platform: Arc<dyn Platform>) -> BoxFuture<'static, ()> {
    Box::pin(async move { otel.flush(&app, &*platform).await })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_exports_are_split() {
        let item = || Proto::default().bytes(1, &vec![0; 400_000]);
        let sizes: Vec<usize> = requests(&Proto::default(), vec![item(), item(), item(), Proto::default().bytes(1, &vec![0; 1_500_000]), item()]).iter().map(Vec::len).collect();
        assert_eq!(sizes.len(), 4, "{sizes:?}");
        assert!(sizes[0] < 1_000_000 && sizes[2] > 1_500_000, "{sizes:?}");
        assert!(requests(&Proto::default(), vec![]).is_empty());
    }

    #[test]
    fn varints() {
        let v = |n: u64| Proto::default().uint(1, n).0;
        assert_eq!((v(1), v(300)), (vec![8, 1], vec![8, 0xac, 2]));
        assert_eq!(v(-1i64 as u64).len(), 11);
    }
}
