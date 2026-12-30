//! `ctx.fetch(..).stream()` against a server that decides when each part of its answer leaves.

use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_local::LocalRuntime;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

/// Sends what the test gives it; `closed` tells when the client has gone.
struct Server {
    url: String,
    send: mpsc::UnboundedSender<&'static str>,
    closed: tokio::sync::oneshot::Receiver<()>,
}

async fn server() -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let (send, mut parts) = mpsc::unbounded_channel::<&'static str>();
    let (close, closed) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (mut read, mut write) = listener.accept().await.unwrap().0.into_split();
        tokio::spawn(async move {
            let mut buf = [0; 1024];
            while matches!(read.read(&mut buf).await, Ok(n) if n > 0) {}
            let _ = close.send(());
        });
        while let Some(part) = parts.recv().await {
            write.write_all(part.as_bytes()).await.unwrap();
        }
    });
    Server { url, send, closed }
}

const HEAD: &str = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n";
const SHORT: Duration = Duration::from_millis(200);

fn runtime() -> LocalRuntime {
    LocalRuntime::in_memory(App::new("streams")).unwrap()
}

#[tokio::test]
async fn parts_arrive_one_by_one() {
    let (rt, mut s) = (runtime(), server().await);
    s.send.send(HEAD).unwrap();
    let mut res = rt.ctx().fetch(Method::GET, &s.url).stream().await.unwrap();
    assert_eq!(res.header_str("content-type"), Some("text/event-stream"));
    for (sent, got) in [("3\r\none\r\n", "one"), ("3\r\ntwo\r\n", "two")] {
        // the next part leaves only after this one was read
        s.send.send(sent).unwrap();
        assert_eq!(res.body.next().await.unwrap().unwrap(), got);
    }
    assert!(s.closed.try_recv().is_err());
    // no longer reading ends the request
    drop(res);
    tokio::time::timeout(Duration::from_secs(5), s.closed).await.expect("the connection is closed").unwrap();
}

#[tokio::test]
async fn the_timeout_is_for_pauses() {
    let (rt, s) = (runtime(), server().await);
    let e = rt.ctx().fetch(Method::GET, &s.url).timeout(SHORT).stream().await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Unavailable, "no answer at all");

    let s = server().await;
    s.send.send(HEAD).unwrap();
    let mut res = rt.ctx().fetch(Method::GET, &s.url).timeout(SHORT).stream().await.unwrap();
    // longer than the timeout altogether
    for _ in 0..4 {
        tokio::time::sleep(SHORT / 2).await;
        s.send.send("1\r\nx\r\n").unwrap();
        assert_eq!(res.body.next().await.unwrap().unwrap(), "x");
    }
    assert_eq!(res.body.next().await.unwrap().unwrap_err().kind(), ErrorKind::Unavailable);
    assert!(res.body.next().await.is_none(), "nothing after an error");
}

#[tokio::test]
async fn a_broken_answer_is_an_error() {
    let (rt, s) = (runtime(), server().await);
    s.send.send(HEAD).unwrap();
    s.send.send("3\r\none\r\n").unwrap();
    let mut res = rt.ctx().fetch(Method::GET, &s.url).stream().await.unwrap();
    assert_eq!(res.body.next().await.unwrap().unwrap(), "one");
    drop(s.send); // closes the connection without the last chunk
    assert_eq!(res.body.next().await.unwrap().unwrap_err().kind(), ErrorKind::Unavailable);
}

#[endpoint(GET "/relay")]
async fn relay(ctx: Ctx) -> ApiResult<String> {
    Ok(ctx.fetch(Method::GET, "https://example.com/a?token=1").stream().await?.collect().await?.text())
}

#[tokio::test]
async fn logs_one_line_at_the_end() {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let seen = lines.clone();
    let rt = LocalRuntime::builder(App::new("streams").endpoints(endpoints![relay]))
        .var("RONDINE_LOG", "debug")
        .fetch_handler(|_| async { Ok(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: "hello".into() }) })
        .on_log(move |l| seen.lock().unwrap().push(l.json()))
        .build()
        .unwrap();
    assert_eq!(rt.call(RawRequest::get("/relay")).await.body_text(), "hello");
    let lines: Vec<String> = lines.lock().unwrap().iter().filter(|l| l.contains("fetch GET")).cloned().collect();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains(r#""bytes":5"#) && lines[0].contains(r#""streamed":true"#) && !lines[0].contains("token"), "{}", lines[0]);
}
