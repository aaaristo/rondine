//! Streaming responses: Server-Sent Events ([`Sse`]) and raw chunked bodies ([`Body::stream`]).
//!
//! Portable rules, enforced by the core on every target:
//! - the handler returns the response (status and headers) within
//!   [`RESPONSE_DEADLINE`](crate::limits::RESPONSE_DEADLINE); the body may keep flowing after that
//! - a stream ends after [`MAX_STREAM_DURATION`](crate::limits::MAX_STREAM_DURATION), so clients must
//!   reconnect (SSE clients do this on their own and send `Last-Event-ID`, see [`LastEventId`])
//! - a stream carries at most [`MAX_STREAM_BYTES`](crate::limits::MAX_STREAM_BYTES)
//! - an idle SSE stream gets a keep-alive comment every
//!   [`SSE_KEEP_ALIVE`](crate::limits::SSE_KEEP_ALIVE), so proxies and load balancers keep it open

/// Stream constructors for building response streams without depending on `futures`:
/// `rondine::stream::unfold(state, |s| async move { .. })`.
pub use futures::stream::{empty, iter, once, pending, poll_fn, repeat_with, unfold};

use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::http::{ApiError, FromRequest, IntoResponse, RawRequest, RawResponse, StatusCode};
use crate::limits::{MAX_STREAM_BYTES, MAX_STREAM_DURATION, SSE_KEEP_ALIVE};
use bytes::Bytes;
use futures::future::{select, Either};
use futures::stream::{BoxStream, Stream, StreamExt};
use serde::Serialize;
use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

/// A response body: fully buffered, or a stream of chunks sent as they are produced.
pub enum Body {
    Full(Bytes),
    Stream(BodyStream),
}

impl Body {
    pub fn empty() -> Self {
        Body::Full(Bytes::new())
    }

    /// A body sent chunk by chunk. An `Err` item ends the stream abruptly, so the client
    /// sees a broken response rather than a truncated one that looks complete.
    pub fn stream<S, B>(stream: S) -> Self
    where
        S: Stream<Item = Result<B>> + Send + 'static,
        B: Into<Bytes>,
    {
        Body::Stream(BodyStream { inner: stream.map(|r| r.map(Into::into)).boxed(), keep_alive: None })
    }

    pub fn is_stream(&self) -> bool {
        matches!(self, Body::Stream(_))
    }

    /// The buffered bytes, or `None` for a stream.
    pub fn as_bytes(&self) -> Option<&Bytes> {
        match self {
            Body::Full(b) => Some(b),
            Body::Stream(_) => None,
        }
    }

    /// Every chunk of the body, buffered (handy in tests).
    pub async fn collect(self) -> Result<Bytes> {
        match self {
            Body::Full(b) => Ok(b),
            Body::Stream(mut s) => {
                let mut out = Vec::new();
                while let Some(chunk) = s.next().await {
                    out.extend_from_slice(&chunk?);
                }
                Ok(out.into())
            }
        }
    }

    /// The body as a stream of chunks: a buffered body becomes one chunk (none if empty).
    pub fn into_stream(self) -> BoxStream<'static, Result<Bytes>> {
        match self {
            Body::Full(b) if b.is_empty() => futures::stream::empty().boxed(),
            Body::Full(b) => futures::stream::once(async move { Ok(b) }).boxed(),
            Body::Stream(s) => s.inner,
        }
    }
}

impl Default for Body {
    fn default() -> Self {
        Body::empty()
    }
}

impl fmt::Debug for Body {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Body::Full(b) => f.debug_tuple("Full").field(b).finish(),
            Body::Stream(_) => f.write_str("Stream(..)"),
        }
    }
}

impl From<Bytes> for Body {
    fn from(b: Bytes) -> Self {
        Body::Full(b)
    }
}
impl From<Vec<u8>> for Body {
    fn from(b: Vec<u8>) -> Self {
        Body::Full(b.into())
    }
}
impl From<String> for Body {
    fn from(s: String) -> Self {
        Body::Full(s.into())
    }
}
impl From<&'static str> for Body {
    fn from(s: &'static str) -> Self {
        Body::Full(Bytes::from_static(s.as_bytes()))
    }
}
impl From<&'static [u8]> for Body {
    fn from(s: &'static [u8]) -> Self {
        Body::Full(Bytes::from_static(s))
    }
}

/// The chunks of a streaming [`Body`]. Adapters poll it and write each chunk to the client
/// as soon as it arrives.
pub struct BodyStream {
    inner: BoxStream<'static, Result<Bytes>>,
    /// Sent when the stream is idle for [`SSE_KEEP_ALIVE`]; `None` for raw streams.
    keep_alive: Option<Bytes>,
}

impl Stream for BodyStream {
    type Item = Result<Bytes>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.poll_next_unpin(cx)
    }
}

impl BodyStream {
    /// Runs `last` after the last chunk, before the client sees the end.
    pub(crate) fn then(self, last: crate::BoxFuture<'static, ()>) -> Self {
        let end = futures::stream::once(last).filter_map(|()| async { None });
        BodyStream { inner: self.inner.chain(end).boxed(), keep_alive: self.keep_alive }
    }
}

/// Applies the portable stream limits. Called by [`App::handle_http`](crate::App::handle_http)
/// on every streaming response, so adapters only have to forward chunks.
pub(crate) fn enforce_limits(ctx: &Ctx, body: BodyStream) -> BodyStream {
    struct State {
        ctx: Ctx,
        inner: BoxStream<'static, Result<Bytes>>,
        keep_alive: Option<Bytes>,
        ends_at: i64,
        sent: usize,
        done: bool,
    }
    let ends_at = ctx.now().as_millis() + MAX_STREAM_DURATION.as_millis() as i64;
    let keep_alive = body.keep_alive.clone();
    let state = State { ctx: ctx.clone(), inner: body.inner, keep_alive: body.keep_alive, ends_at, sent: 0, done: false };
    let limited = futures::stream::unfold(state, |mut st| async move {
        if st.done {
            return None;
        }
        loop {
            let left = st.ends_at - st.ctx.now().as_millis();
            if left <= 0 {
                return None; // the portable maximum: end cleanly, the client reconnects
            }
            let mut wait = Duration::from_millis(left as u64);
            if st.keep_alive.is_some() {
                wait = wait.min(SSE_KEEP_ALIVE);
            }
            // `None` = the timer fired first
            let polled = {
                let timer = Box::pin(st.ctx.sleep(wait));
                match select(st.inner.next(), timer).await {
                    Either::Left((item, _)) => Some(item),
                    Either::Right(((), _)) => None,
                }
            };
            match polled {
                Some(None) => return None,
                Some(Some(Ok(chunk))) => {
                    st.sent += chunk.len();
                    if st.sent > MAX_STREAM_BYTES {
                        st.done = true;
                        let e = Error::internal("streamed response is larger than the portable 20 MB");
                        eprintln!("rondine: {e}");
                        return Some((Err(e), st));
                    }
                    return Some((Ok(chunk), st));
                }
                Some(Some(Err(e))) => {
                    eprintln!("rondine: response stream failed: {e}");
                    st.done = true;
                    return Some((Err(e), st));
                }
                None => {
                    if let Some(ka) = st.keep_alive.clone() {
                        if st.ctx.now().as_millis() < st.ends_at {
                            return Some((Ok(ka), st));
                        }
                    }
                }
            }
        }
    });
    BodyStream { inner: limited.boxed(), keep_alive }
}

// ----------------------------------------------------------------------------- SSE

/// One Server-Sent Event.
///
/// ```ignore
/// Event::json(&update)?.event("order").id(order.order_id.to_string())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Event {
    event: Option<String>,
    id: Option<String>,
    data: Option<String>,
    retry: Option<Duration>,
    comment: Option<String>,
}

impl Event {
    /// An event with text data. Newlines become separate `data:` lines, as the format requires.
    pub fn data(data: impl Into<String>) -> Self {
        Event { data: Some(data.into()), ..Default::default() }
    }

    /// An event whose data is `value` as JSON.
    pub fn json<T: Serialize + ?Sized>(value: &T) -> Result<Self> {
        Ok(Event::data(serde_json::to_string(value)?))
    }

    /// A comment line, ignored by clients.
    pub fn comment(text: impl Into<String>) -> Self {
        Event { comment: Some(text.into()), ..Default::default() }
    }

    /// The event type (`addEventListener(name, ...)` in browsers).
    pub fn event(mut self, name: impl Into<String>) -> Self {
        self.event = Some(name.into());
        self
    }

    /// The event id. Clients send the last one they saw as `Last-Event-ID` when they reconnect.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// How long a client waits before reconnecting.
    pub fn retry(mut self, after: Duration) -> Self {
        self.retry = Some(after);
        self
    }

    /// The event in wire format, ending with a blank line.
    pub fn encode(&self) -> Bytes {
        fn one_line(s: &str) -> String {
            s.replace(['\r', '\n'], " ")
        }
        let mut out = String::new();
        if let Some(c) = &self.comment {
            for line in c.lines() {
                out.push_str(": ");
                out.push_str(line);
                out.push('\n');
            }
        }
        if let Some(e) = &self.event {
            out.push_str("event: ");
            out.push_str(&one_line(e));
            out.push('\n');
        }
        if let Some(id) = &self.id {
            out.push_str("id: ");
            out.push_str(&one_line(id).replace('\0', ""));
            out.push('\n');
        }
        if let Some(r) = self.retry {
            out.push_str(&format!("retry: {}\n", r.as_millis()));
        }
        if let Some(d) = &self.data {
            for line in d.split('\n') {
                out.push_str("data: ");
                out.push_str(line.strip_suffix('\r').unwrap_or(line));
                out.push('\n');
            }
        }
        if out.is_empty() {
            out.push_str(":\n");
        }
        out.push('\n');
        out.into()
    }
}

/// What an [`Sse`] stream may yield: an [`Event`], or a `Result` whose error ends the stream.
pub trait SseItem: Send + 'static {
    fn into_event(self) -> Result<Event>;
}
impl SseItem for Event {
    fn into_event(self) -> Result<Event> {
        Ok(self)
    }
}
impl<E: Into<Error> + Send + 'static> SseItem for std::result::Result<Event, E> {
    fn into_event(self) -> Result<Event> {
        self.map_err(Into::into)
    }
}

/// A Server-Sent Events response (`text/event-stream`).
///
/// ```ignore
/// #[endpoint(GET "/orders/{order_id}/events")]
/// pub async fn order_events(ctx: Ctx, Path(id): Path<Ulid>, last: LastEventId) -> Sse<impl Stream<Item = Event>> {
///     Sse::new(futures::stream::unfold(..))
/// }
/// ```
pub struct Sse<S> {
    stream: S,
}

impl<S> Sse<S>
where
    S: Stream + Send + 'static,
    S::Item: SseItem,
{
    pub fn new(stream: S) -> Self {
        Sse { stream }
    }
}

impl<S> IntoResponse for Sse<S>
where
    S: Stream + Send + 'static,
    S::Item: SseItem,
{
    fn into_response(self) -> RawResponse {
        let inner = self.stream.map(|item| item.into_event().map(|e| e.encode())).boxed();
        RawResponse::new(StatusCode::OK)
            .with_header("content-type", "text/event-stream")
            .with_header("cache-control", "no-cache")
            // nginx and some proxies buffer responses unless told not to
            .with_header("x-accel-buffering", "no")
            .with_body(Body::Stream(BodyStream { inner, keep_alive: Some(Bytes::from_static(b":\n\n")) }))
    }
}

/// The `Last-Event-ID` header a reconnecting SSE client sends, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastEventId(pub Option<String>);

impl FromRequest for LastEventId {
    fn from_request(req: &RawRequest, _: &Ctx) -> std::result::Result<Self, ApiError> {
        Ok(LastEventId(req.header_str("last-event-id").filter(|s| !s.is_empty()).map(str::to_owned)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_events() {
        assert_eq!(Event::data("hi").encode(), "data: hi\n\n");
        assert_eq!(Event::data("a\nb").event("x").id("7").encode(), "event: x\nid: 7\ndata: a\ndata: b\n\n");
        assert_eq!(Event::comment("ping").encode(), ": ping\n\n");
        assert_eq!(Event::default().retry(Duration::from_secs(3)).encode(), "retry: 3000\n\n");
        assert_eq!(Event::data("x").event("a\nb").encode(), "event: a b\ndata: x\n\n");
        assert_eq!(Event::json(&serde_json::json!({"n": 1})).unwrap().encode(), "data: {\"n\":1}\n\n");
    }

}
