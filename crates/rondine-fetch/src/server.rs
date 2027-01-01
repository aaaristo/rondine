//! The HTTP server of the local runtime and of Cloud Run's container, and how it stops.

use futures::{Stream, StreamExt};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Bytes, Frame, Incoming};
use hyper::header::{HeaderValue, CONNECTION, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use rondine::http::{Body, RawResponse};
use std::convert::Infallible;
use std::future::{pending, Future};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

/// How long open connections may still bring a request: one that was on its way must not find them closed.
const LINGER: Duration = Duration::from_millis(200);
/// What is left after the time limit for noting which work was cut off.
const NOTE: Duration = Duration::from_millis(500);
/// How long sending the last telemetry may take.
const TELEMETRY: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Phase {
    Running,
    /// Nothing new starts.
    Stopping,
    /// The time limit has passed.
    Over,
}

/// Tells work that the server is stopping.
#[derive(Clone)]
pub struct Stop(Option<watch::Receiver<Phase>>);

impl Stop {
    /// For work that no server stops.
    pub fn never() -> Self {
        Stop(None)
    }
    /// Whether to start nothing new.
    pub fn is_stopping(&self) -> bool {
        self.0.as_ref().is_some_and(|r| *r.borrow() >= Phase::Stopping)
    }
    /// Returns once nothing new may start.
    pub async fn stopping(&self) {
        self.reached(Phase::Stopping).await
    }
    /// Returns once the time limit has passed, and running work is cut off.
    pub async fn over(&self) {
        self.reached(Phase::Over).await
    }
    async fn reached(&self, phase: Phase) {
        if let Some(mut r) = self.0.clone() {
            if r.wait_for(|p| *p >= phase).await.is_ok() {
                return;
            }
        }
        pending().await
    }
}

/// Answers the requests on `listener` with `handle` and runs `background`, until `stop` returns. Then it
///
/// 1. accepts no more connections; `background` is told to start nothing new
/// 2. ends the event streams that clients can resume with `Last-Event-ID`: those that have sent an `id`
/// 3. waits up to `limit` for what is running, and cuts off the rest
/// 4. sends the last telemetry with `flush`
pub async fn serve<H, R, B>(name: &'static str, listener: TcpListener, stop: impl Future<Output = ()>, limit: Duration, handle: H, background: impl FnOnce(Stop) -> B, flush: impl Future<Output = ()>)
where
    H: Fn(Request<Incoming>) -> R + Send + Sync + 'static,
    R: Future<Output = RawResponse> + Send + 'static,
    B: Future<Output = ()> + Send + 'static,
{
    let (phase, told) = watch::channel(Phase::Running);
    let told = Stop(Some(told));
    let handle = Arc::new(handle);
    let connection = |stream| connection(name, stream, handle.clone(), told.clone());
    let mut work = JoinSet::new();
    work.spawn(background(told.clone()));
    let mut stop = pin!(stop);
    loop {
        tokio::select! {
            () = &mut stop => break,
            Some(_) = work.join_next() => {}
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => drop(work.spawn(connection(stream))),
                Err(e) => eprintln!("{name}: accept failed: {e}"),
            }
        }
    }

    phase.send_replace(Phase::Stopping);
    // closing the listener would reset the connections that wait in its queue
    if let Ok(listener) = listener.into_std() {
        for (stream, _) in std::iter::from_fn(|| listener.accept().ok()).take(1024) {
            if let Ok(stream) = stream.set_nonblocking(true).and_then(|()| TcpStream::from_std(stream)) {
                work.spawn(connection(stream));
            }
        }
    }
    if tokio::time::timeout(limit, finish(&mut work)).await.is_err() {
        eprintln!("{name}: stopping after {} s, although work is still running", limit.as_secs_f32());
        phase.send_replace(Phase::Over);
        let _ = tokio::time::timeout(NOTE, finish(&mut work)).await;
        work.abort_all();
    }
    let _ = tokio::time::timeout(TELEMETRY, flush).await;
}

async fn finish(work: &mut JoinSet<()>) {
    while work.join_next().await.is_some() {}
}

async fn connection<H, R>(name: &str, stream: TcpStream, handle: Arc<H>, stop: Stop)
where
    H: Fn(Request<Incoming>) -> R,
    R: Future<Output = RawResponse>,
{
    let service = service_fn(|req| {
        // browsers only resume GET, and only after an event with an ID
        let resumable = (req.method() == Method::GET).then(|| req.headers().contains_key("last-event-id"));
        let answer = handle(req);
        let stop = &stop;
        async move { Ok::<_, Infallible>(response(answer.await, resumable, stop)) }
    });
    let mut served = pin!(http1::Builder::new().serve_connection(TokioIo::new(stream), service));
    let mut last_call = pin!(async {
        stop.stopping().await;
        tokio::time::sleep(LINGER).await;
    });
    let mut called = false;
    loop {
        tokio::select! {
            biased;
            done = &mut served => {
                if let Err(e) = done {
                    eprintln!("{name}: connection error: {e}");
                }
                return;
            }
            () = &mut last_call, if !called => {
                called = true;
                served.as_mut().graceful_shutdown();
            }
            () = stop.over() => return,
        }
    }
}

/// The response body hyper sends: buffered, or chunked and flushed chunk by chunk.
type ResBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

/// Whether these events have an ID. Lines of data start with `data: `, so they can't look like one.
fn has_id(events: &[u8]) -> bool {
    events.split(|b| *b == b'\n').any(|line| line.starts_with(b"id:"))
}

/// `resumable`: whether the client can ask for the rest of a stream, and if so, whether it has had an ID already.
fn response(res: RawResponse, resumable: Option<bool>, stop: &Stop) -> Response<ResBody> {
    let events = res.headers.get(CONTENT_TYPE).is_some_and(|t| t.as_bytes().starts_with(b"text/event-stream"));
    let body = match res.body {
        Body::Full(b) => Full::new(b).map_err(|never| match never {}).boxed_unsync(),
        // without an ID, the client would take the end for that of the answer, and the rest would be lost
        Body::Stream(s) if resumable.is_some() && events => {
            let stop = stop.clone();
            let (seen, mut id) = watch::channel(resumable == Some(true));
            let s = s.inspect(move |chunk| {
                if chunk.as_ref().is_ok_and(|c| has_id(c)) {
                    seen.send_replace(true);
                }
            });
            // between two chunks, so an event is sent whole or not at all
            stream(s.take_until(Box::pin(async move {
                stop.stopping().await;
                if id.wait_for(|seen| *seen).await.is_err() {
                    pending::<()>().await;
                }
            })))
        }
        Body::Stream(s) => stream(s),
    };
    let mut out = Response::new(body);
    *out.status_mut() = res.status;
    *out.headers_mut() = res.headers;
    if stop.is_stopping() {
        out.headers_mut().insert(CONNECTION, HeaderValue::from_static("close"));
    }
    out
}

fn stream(s: impl Stream<Item = rondine::Result<Bytes>> + Send + 'static) -> ResBody {
    StreamBody::new(s.map(|chunk| chunk.map(Frame::data).map_err(|e| std::io::Error::other(e.to_string())))).boxed_unsync()
}

/// Returns when the process gets SIGTERM. The process then ends after `limit` and what [`serve`] needs to finish, even if
/// a handler never gives its thread back.
#[cfg(unix)]
pub fn sigterm(name: &'static str, limit: Duration) -> std::io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let (listens, listening) = std::sync::mpsc::channel::<std::io::Result<()>>();
    let (tell, told) = tokio::sync::oneshot::channel();
    // on a thread of its own, because such handlers can hold up all threads of the app's runtime
    std::thread::Builder::new().name("sigterm".to_owned()).spawn(move || {
        let listen = || -> std::io::Result<_> {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
            let term = rt.block_on(async { signal(SignalKind::terminate()) })?;
            Ok((rt, term))
        };
        let (rt, mut term) = match listen() {
            Ok(both) => both,
            Err(e) => return drop(listens.send(Err(e))),
        };
        let _ = listens.send(Ok(()));
        rt.block_on(term.recv());
        let _ = tell.send(());
        std::thread::sleep(limit + NOTE + TELEMETRY);
        eprintln!("{name}: a handler doesn't let go of its thread; ending the process");
        std::process::exit(0);
    })?;
    listening.recv().map_err(std::io::Error::other)??;
    Ok(async {
        if told.await.is_err() {
            pending().await
        }
    })
}
#[cfg(not(unix))]
pub fn sigterm(_: &'static str, _: Duration) -> std::io::Result<impl Future<Output = ()>> {
    Ok(pending())
}
