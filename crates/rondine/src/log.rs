//! Logs, with the same content on every target: `info!(ctx, "order paid", order = id)`.
//!
//! A line has a level, a message, fields, and the trace ID of the work it belongs to. Rondine adds one
//! line by itself for every request, message, change and scheduled run, with its result and duration.
//! Bodies, headers and secrets are not in it; be as careful with your own fields. To find a problem,
//! [`crate::watch`] can log what goes in and out, for a limited time.
//!
//! The trace ID follows the work: into queue messages and into calls to other apps. Answers carry it in
//! the header [`TRACE_HEADER`], so a user can name it in a problem report.
//!
//! [`LEVEL_VAR`] sets the lowest level that is written; `info` if it is not set.

use crate::ctx::Ctx;
use crate::limits::MAX_MESSAGE_BYTES;
use crate::time::Timestamp;
use serde::Serialize;
use serde_json::{Map, Value};
use std::fmt;

/// Environment variable with the lowest level to write: `debug`, `info`, `warn` or `error`.
pub const LEVEL_VAR: &str = "RONDINE_LOG";
/// Settings of the environment that provisioners pass on as they are: what is logged and where it goes, and who signs
/// users in.
pub const SETTINGS: [&str; 4] = [LEVEL_VAR, crate::watch::PAYLOADS_VAR, crate::otel::OTLP_VAR, crate::sign_in::SIGN_IN_VAR];
/// The response header with the trace ID.
pub const TRACE_HEADER: &str = "rondine-trace-id";
/// The W3C header that carries a trace from app to app.
pub const TRACEPARENT: &str = "traceparent";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
        }
    }
    pub fn parse(s: &str) -> Option<Level> {
        [Level::Debug, Level::Info, Level::Warn, Level::Error].into_iter().find(|l| s.trim().eq_ignore_ascii_case(l.as_str()))
    }
}

/// The trace a piece of work belongs to.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Trace {
    id: u128,
    span: u64,
}

impl Trace {
    /// A new trace from 128 random bits.
    pub fn new(random: u128) -> Self {
        // zero is not a valid ID
        Trace { id: random.max(1), span: ((random >> 64) as u64 ^ random as u64).max(1) }
    }
    /// The next piece of work in the same trace.
    pub fn child(self, random: u128) -> Self {
        Trace { id: self.id, span: (random as u64).max(1) }
    }
    /// The value of a [`TRACEPARENT`] header.
    pub fn parse(header: &str) -> Option<Self> {
        let mut parts = header.trim().split('-');
        let (version, id, span, flags) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
        let hex = |s: &str, len: usize| s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        // later versions may add parts at the end
        if !hex(version, 2) || version == "ff" || (version == "00" && parts.next().is_some()) || !hex(id, 32) || !hex(span, 16) || !hex(flags, 2) {
            return None;
        }
        let t = Trace { id: u128::from_str_radix(id, 16).ok()?, span: u64::from_str_radix(span, 16).ok()? };
        (t.id != 0 && t.span != 0).then_some(t)
    }
    /// The IDs of the trace and of this piece of work, as OpenTelemetry sends them.
    pub(crate) fn bytes(self) -> ([u8; 16], [u8; 8]) {
        (self.id.to_be_bytes(), self.span.to_be_bytes())
    }
    /// The trace ID: 32 hexadecimal digits.
    pub fn id(self) -> String {
        format!("{:032x}", self.id)
    }
    pub fn traceparent(self) -> String {
        format!("00-{:032x}-{:016x}-01", self.id, self.span)
    }
}

impl fmt::Debug for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.traceparent())
    }
}

/// How a trace travels in a queue message: as the first field of the JSON object. It is taken out
/// before the message reaches its handler.
const IN_MESSAGE: &str = "{\"_rondine_trace\":\"";

/// Adds the trace to a message that is a JSON object; others stay as they are, and so do messages it
/// would make too large to send.
pub(crate) fn into_message(trace: Trace, body: Vec<u8>) -> Vec<u8> {
    if body.first() != Some(&b'{') || body.len() + MESSAGE_OVERHEAD > MAX_MESSAGE_BYTES {
        return body;
    }
    let mut out = format!("{IN_MESSAGE}{}\"", trace.traceparent()).into_bytes();
    if body.get(1) != Some(&b'}') {
        out.push(b',');
    }
    out.extend_from_slice(&body[1..]);
    out
}

/// The bytes [`into_message`] adds at most.
const MESSAGE_OVERHEAD: usize = IN_MESSAGE.len() + 55 + 2;

/// Takes the trace out of a message again.
pub(crate) fn out_of_message(body: bytes::Bytes) -> (Option<Trace>, bytes::Bytes) {
    let found = body.strip_prefix(IN_MESSAGE.as_bytes()).and_then(|rest| {
        let end = rest.iter().position(|b| *b == b'"')?;
        let trace = Trace::parse(std::str::from_utf8(&rest[..end]).ok()?)?;
        let rest = &rest[end + 1..];
        let mut out = b"{".to_vec();
        out.extend_from_slice(rest.strip_prefix(b",").unwrap_or(rest));
        Some((trace, out))
    });
    match found {
        Some((t, out)) => (Some(t), out.into()),
        None => (None, body),
    }
}

/// One line, as adapters get it.
#[derive(Debug, Clone, Serialize)]
pub struct Line {
    pub time: Timestamp,
    pub level: Level,
    pub message: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub trace: String,
    #[serde(flatten)]
    pub fields: Map<String, Value>,
}

fn push_field(out: &mut String, k: &str, v: &Value) {
    match v {
        Value::String(s) if !s.contains([' ', '\n', '"']) && !s.is_empty() => out.push_str(&format!(" {k}={s}")),
        v => out.push_str(&format!(" {k}={v}")),
    }
}

/// Names a line uses itself.
const RESERVED: &[&str] = &["time", "level", "message", "trace", "severity"];

impl Line {
    #[doc(hidden)]
    pub fn new(ctx: &Ctx, level: Level, message: String) -> Self {
        Line { time: ctx.now(), level, message, trace: ctx.trace().id(), fields: Map::new() }
    }
    /// Adds a field; anything that serializes.
    pub fn field<T: Serialize + ?Sized>(mut self, name: &str, value: &T) -> Self {
        let name = if RESERVED.contains(&name) { format!("{name}_") } else { name.to_owned() };
        self.fields.insert(name, serde_json::to_value(value).unwrap_or(Value::Null));
        self
    }
    /// The line as one JSON object, without line breaks.
    pub fn json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
    /// The line for people: `INFO order paid order=42`.
    pub fn text(&self) -> String {
        let mut out = format!("{:<5} {}", self.level.as_str().to_uppercase(), self.message);
        for (k, v) in &self.fields {
            push_field(&mut out, k, v);
        }
        out
    }
}

/// Writes a line: `log!(ctx, Level::Info, "order paid", order = id, cents = total)`. The message may be
/// any `Display`; field values anything that serializes. Nothing is evaluated below the level.
#[macro_export]
macro_rules! log {
    ($ctx:expr, $level:expr, $message:expr $(, $name:ident = $value:expr)* $(,)?) => {{
        let ctx: &$crate::Ctx = &$ctx;
        if ctx.logs($level) {
            let line = $crate::log::Line::new(ctx, $level, ::std::string::ToString::to_string(&$message));
            $(let line = line.field(::std::stringify!($name), &$value);)*
            ctx.write(line);
        }
    }};
}

/// Details that are only written with `RONDINE_LOG=debug`. See [`log!`](crate::log!).
#[macro_export]
macro_rules! debug {
    ($ctx:expr, $($rest:tt)+) => { $crate::log!($ctx, $crate::log::Level::Debug, $($rest)+) };
}

/// Something worth knowing: `info!(ctx, "order paid", order = id)`.
#[macro_export]
macro_rules! info {
    ($ctx:expr, $($rest:tt)+) => { $crate::log!($ctx, $crate::log::Level::Info, $($rest)+) };
}

/// Something unexpected that the app dealt with.
#[macro_export]
macro_rules! warn {
    ($ctx:expr, $($rest:tt)+) => { $crate::log!($ctx, $crate::log::Level::Warn, $($rest)+) };
}

/// Something that failed.
#[macro_export]
macro_rules! error {
    ($ctx:expr, $($rest:tt)+) => { $crate::log!($ctx, $crate::log::Level::Error, $($rest)+) };
}

/// Which stored lines `rondine logs` asks an adapter for.
#[derive(Debug, Clone)]
pub struct Query {
    pub since: Timestamp,
    /// Only this trace: 32 hexadecimal digits, checked by the caller.
    pub trace: Option<String>,
}

/// The most lines an adapter returns for one [`Query`].
pub const MAX_STORED: usize = 10_000;

/// A line read back from where the cloud keeps it.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    pub time: Timestamp,
    /// The cloud's own ID of the entry.
    pub id: String,
    /// `None` for lines Rondine didn't write: the cloud's own, or a crash.
    pub level: Option<Level>,
    pub message: String,
    pub fields: Map<String, Value>,
}

impl Stored {
    /// `raw` is what the cloud kept: the JSON object of a [`Line`], that object as text, an object with
    /// that text as its `message`, or any other text.
    pub fn new(time: Timestamp, id: &str, raw: Value) -> Self {
        fn object(v: &Value) -> Option<Map<String, Value>> {
            match v {
                Value::String(s) => serde_json::from_str::<Value>(s).ok().as_ref().and_then(|v| v.as_object().cloned()),
                Value::Object(o) if !o.contains_key("level") => o.get("message").and_then(object).or_else(|| Some(o.clone())),
                // it has a level, so it is a line, whatever its message looks like
                Value::Object(o) => Some(o.clone()),
                _ => None,
            }
        }
        let mut out = Stored { time, id: id.to_owned(), level: None, message: String::new(), fields: Map::new() };
        match object(&raw) {
            Some(mut o) => {
                out.level = o.get("level").and_then(Value::as_str).and_then(Level::parse);
                out.message = match o.remove("message") {
                    Some(Value::String(s)) => s,
                    Some(v) => v.to_string(),
                    None => String::new(),
                };
                for own in ["level", "time", "severity"] {
                    o.remove(own);
                }
                out.fields = o;
            }
            None => out.message = raw.as_str().map_or_else(|| raw.to_string(), |s| s.trim_end().to_owned()),
        }
        out
    }

    /// For a terminal: fields after the message, the trace last. Control characters are escaped, as
    /// lines may repeat what a stranger sent.
    pub fn text(&self) -> String {
        let trace = self.fields.get("trace");
        let mut out = format!("{:<5} {}", self.level.map_or("-", Level::as_str).to_uppercase(), self.message);
        for (k, v) in self.fields.iter().filter(|(k, _)| *k != "trace") {
            push_field(&mut out, k, v);
        }
        if let Some(t) = trace {
            push_field(&mut out, "trace", t);
        }
        out.chars().fold(String::with_capacity(out.len()), |mut s, c| {
            if c.is_control() && c != '\n' && c != '\t' { s.extend(c.escape_default()) } else { s.push(c) }
            s
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEADER: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn traceparent() {
        let t = Trace::parse(HEADER).unwrap();
        assert_eq!(t.traceparent(), HEADER);
        assert_eq!(t.id(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(t.child(7).id(), t.id());
        assert_ne!(t.child(7), t);
        assert!(Trace::parse(&Trace::new(0).traceparent()).is_some());
        assert!(Trace::parse("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-more").is_some(), "a later version");
        for bad in [
            "", "00-x-y-01", "00-00000000000000000000000000000000-00f067aa0ba902b7-01", "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-more",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "00-+bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        ] {
            assert!(Trace::parse(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn a_message_carries_the_trace_and_loses_it_again() {
        let t = Trace::parse(HEADER).unwrap();
        for body in ["{\"id\":1}", "{}", "{\"a\":{\"b\":\"}\"}}"] {
            let sent = into_message(t, body.into());
            assert!(serde_json::from_slice::<Value>(&sent).is_ok(), "still JSON: {body}");
            assert!(sent.len() <= body.len() + MESSAGE_OVERHEAD);
            assert_eq!(out_of_message(sent.into()), (Some(t), bytes::Bytes::from(body)));
        }
        // not objects, sent by an older version, or by someone else
        for body in ["[1]", "\"x\"", "null", "{\"id\":1}", "{\"_rondine_trace\":\"nonsense\",\"id\":1}", "{\"_rondine_trace\":\""] {
            assert_eq!(out_of_message(body.into()), (None, bytes::Bytes::from(body)));
        }
        assert_eq!(into_message(t, b"[1]".to_vec()), b"[1]");
        let full = format!("{{\"x\":\"{}\"}}", "a".repeat(MAX_MESSAGE_BYTES - 8)).into_bytes();
        assert_eq!(full.len(), MAX_MESSAGE_BYTES);
        assert_eq!(into_message(t, full.clone()), full);
    }

    #[test]
    fn stored_lines() {
        let new = |v: Value| Stored::new(Timestamp::from_millis(0), "1", v);
        let line = r#"{"time":0,"level":"info","message":"{\"a\":1}","trace":"t","n":2}"#;
        let s = new(line.into());
        assert_eq!((s.level, s.message.as_str()), (Some(Level::Info), r#"{"a":1}"#), "a message that is JSON itself");
        assert_eq!(new(serde_json::from_str(line).unwrap()), s, "read as an object, it is the same line");
        assert_eq!(s.text(), r#"INFO  {"a":1} n=2 trace=t"#);
        let crash = new("thread 'main' panicked\n  at x\u{1b}[2J\n".into());
        assert_eq!((crash.level, crash.text().as_str()), (None, "-     thread 'main' panicked\n  at x\\u{1b}[2J"));
        assert_eq!(new(Value::Null).message, "null");
    }

    #[test]
    fn lines() {
        let line = Line { time: Timestamp::from_millis(0), level: Level::Warn, message: "slow\nanswer".into(), trace: "t".into(), fields: Map::new() }
            .field("ms", &12)
            .field("who", "Ada L")
            .field("level", &1);
        assert!(!line.json().contains('\n'));
        let v: Value = serde_json::from_str(&line.json()).unwrap();
        assert_eq!((&v["level"], &v["ms"], &v["level_"]), (&"warn".into(), &12.into(), &1.into()));
        assert!(line.text().starts_with("WARN  slow") && line.text().contains("who=\"Ada L\""));
        assert!(Level::parse(" Error ") == Some(Level::Error) && Level::parse("loud").is_none() && Level::Debug < Level::Info);
    }
}
