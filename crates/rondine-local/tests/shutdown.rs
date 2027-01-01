//! What a server that stops owes to those it is working for.

use rondine::prelude::*;
use rondine_local::LocalRuntime;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const LONG: Duration = Duration::from_secs(20);

struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    ended: tokio::task::JoinHandle<Result<()>>,
}

async fn start(rt: &LocalRuntime, addr: &str, limit: Duration) -> Server {
    let listener = TcpListener::bind(addr).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let rt = rt.clone();
    let ended = tokio::spawn(async move { rt.serve_until(listener, async { drop(stopped.await) }, limit).await });
    Server { addr, stop, ended }
}

impl Server {
    /// Returns how long it took.
    async fn stop(self) -> Duration {
        let started = Instant::now();
        self.stop.send(()).unwrap();
        self.ended.await.unwrap().unwrap();
        started.elapsed()
    }
}

async fn until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..1000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what}");
}

/// Sends a request and reads the answer to its end, which must be there. `Ok(None)` if nothing came back at all.
async fn ask(s: &mut TcpStream, head: &str) -> std::result::Result<Option<String>, String> {
    if s.write_all(format!("{head} HTTP/1.1\r\nhost: x\r\ncontent-length: 0\r\n\r\n").as_bytes()).await.is_err() {
        return Ok(None);
    }
    let mut got = Vec::new();
    loop {
        let text = String::from_utf8_lossy(&got).into_owned();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head.to_lowercase().lines().find_map(|l| l.strip_prefix("content-length: ").map(|n| n.parse::<usize>().unwrap()));
            if length.map_or(body.ends_with("0\r\n\r\n"), |n| body.len() == n) {
                return Ok(Some(text));
            }
        }
        match s.read_buf(&mut got).await {
            Ok(n) if n > 0 => {}
            _ if got.is_empty() => return Ok(None),
            _ => return Err(format!("the answer is cut off: {text}")),
        }
    }
}

// ------------------------------------------------------------------------ load

#[endpoint(GET "/work/{ms}")]
async fn work(ctx: Ctx, Path(ms): Path<u64>) -> Result<Json<u64>> {
    ctx.sleep(Duration::from_millis(ms)).await;
    Ok(Json(ms))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_stopped_under_load_fails_no_request() {
    let rt = LocalRuntime::in_memory(App::new("load").endpoint(work)).unwrap();
    let server = start(&rt, "127.0.0.1:0", LONG).await;
    let addr = server.addr;
    let stopped_at: Arc<Mutex<Option<Instant>>> = Arc::default();
    let mut clients = tokio::task::JoinSet::new();
    for n in 0..60u64 {
        let stopped_at = stopped_at.clone();
        clients.spawn(async move {
            let (mut answered, mut open) = (0, None::<TcpStream>);
            loop {
                let asked = Instant::now();
                let mut s = match open.take() {
                    Some(s) => s,
                    None => match TcpStream::connect(addr).await {
                        Ok(s) => s,
                        Err(e) => {
                            assert!(stopped_at.lock().unwrap().is_some(), "{e}");
                            return answered;
                        }
                    },
                };
                // some are slower than the time open connections get for a last request
                let ms = if n % 10 == 0 { 700 } else { n % 7 };
                let Some(answer) = ask(&mut s, &format!("GET /work/{ms}")).await.unwrap() else {
                    let stopped = stopped_at.lock().unwrap().expect("no answer from a running server");
                    assert!(asked >= stopped, "a request sent {:?} before the stop got no answer", stopped - asked);
                    return answered;
                };
                assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
                answered += 1;
                // half of the clients keep their connection
                if n % 2 == 0 && !answer.contains("connection: close") {
                    open = Some(s);
                }
            }
        });
    }
    let idle = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    *stopped_at.lock().unwrap() = Some(Instant::now());
    let took = server.stop().await;
    let answered: u32 = clients.join_all().await.into_iter().sum();
    assert!(answered > 500, "only {answered} requests");
    assert!(took < Duration::from_secs(5), "unused connections held it up: {took:?}");
    drop(idle);
}

#[tokio::test]
async fn a_request_on_its_way_to_an_open_connection_is_answered() {
    let rt = LocalRuntime::in_memory(App::new("open").endpoint(work)).unwrap();
    let server = start(&rt, "127.0.0.1:0", LONG).await;
    let mut s = TcpStream::connect(server.addr).await.unwrap();
    assert!(!ask(&mut s, "GET /work/1").await.unwrap().unwrap().contains("connection: close"));
    let stopping = tokio::spawn(server.stop());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let last = ask(&mut s, "GET /work/1").await.unwrap().expect("an answer");
    assert!(last.starts_with("HTTP/1.1 200") && last.contains("connection: close"), "{last}");
    assert!(stopping.await.unwrap() < Duration::from_secs(5));
}

/// On one thread, so the server can't accept them before it is told to stop.
#[tokio::test]
async fn connections_that_wait_to_be_accepted_are_served() {
    use std::io::{Read, Write};
    let rt = LocalRuntime::in_memory(App::new("queue").endpoint(work)).unwrap();
    let server = start(&rt, "127.0.0.1:0", LONG).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let waiting: Vec<_> = (0..30)
        .map(|_| {
            let mut s = std::net::TcpStream::connect(server.addr).unwrap();
            s.write_all(b"GET /work/1 HTTP/1.1\r\nhost: x\r\n\r\n").unwrap();
            s
        })
        .collect();
    server.stop().await;
    for mut s in waiting {
        let mut answer = String::new();
        s.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    }
}

// --------------------------------------------------------------------- streams

static HAPPENED: AtomicU64 = AtomicU64::new(0);

/// Everything that has happened after the last event the client saw.
#[endpoint(GET "/events")]
async fn feed(ctx: Ctx, last: LastEventId) -> Sse<impl Stream<Item = Event>> {
    let seen: u64 = last.0.map_or(0, |id| id.parse().unwrap());
    Sse::new(rondine::stream::unfold(seen + 1, move |n| {
        let ctx = ctx.clone();
        async move {
            while HAPPENED.load(SeqCst) < n {
                ctx.sleep(Duration::from_millis(1)).await;
            }
            Some((Event::data(n.to_string()).id(n.to_string()), n + 1))
        }
    }))
}

/// Nobody can ask for the rest of this one.
#[endpoint(POST "/answer")]
async fn say(ctx: Ctx) -> Sse<impl Stream<Item = Event>> {
    Sse::new(rondine::stream::unfold(0, move |n| {
        let ctx = ctx.clone();
        async move {
            ctx.sleep(Duration::from_millis(100)).await;
            (n < 10).then(|| (Event::data(format!("word {n}")), n + 1))
        }
    }))
}

/// Nor for the rest of this one, because its events have no ID.
#[endpoint(GET "/report")]
async fn report(ctx: Ctx) -> Sse<impl Stream<Item = Event>> {
    Sse::new(rondine::stream::unfold(0, move |n| {
        let ctx = ctx.clone();
        async move {
            ctx.sleep(Duration::from_millis(100)).await;
            (n < 10).then(|| (Event::data(format!("word {n}\nid: {n}")), n + 1))
        }
    }))
}

/// Reads events like a browser until the stream ends, or `enough` has come. An unfinished event doesn't count.
async fn listen(addr: SocketAddr, seen: &mut Vec<u64>, enough: usize) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let last = seen.last().map_or(String::new(), |id| format!("last-event-id: {id}\r\n"));
    s.write_all(format!("GET /events HTTP/1.1\r\nhost: x\r\n{last}\r\n").as_bytes()).await.unwrap();
    let (mut got, before) = (Vec::new(), seen.clone());
    loop {
        let n = s.read_buf(&mut got).await.unwrap();
        let text = String::from_utf8_lossy(&got).into_owned();
        *seen = before.clone();
        seen.extend(text.split("\n\n").filter_map(|e| e.contains("\ndata: ").then(|| e.rsplit_once("id: ")?.1.split('\n').next()?.parse::<u64>().ok())?));
        if n == 0 || seen.len() >= enough || text.ends_with("\r\n0\r\n\r\n") {
            return text;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_stream_goes_on_at_the_next_server() {
    let app = || LocalRuntime::in_memory(App::new("events").endpoint(feed).endpoint(say).endpoint(report)).unwrap();
    let first = start(&app(), "127.0.0.1:0", LONG).await;
    let addr = first.addr;
    let happening = tokio::spawn(async {
        loop {
            HAPPENED.fetch_add(1, SeqCst);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    let client = tokio::spawn(async move {
        let mut seen = Vec::new();
        let text = listen(addr, &mut seen, usize::MAX).await;
        (seen, text)
    });
    let others = ["POST /answer", "GET /report"].map(|head| tokio::spawn(async move { ask(&mut TcpStream::connect(addr).await.unwrap(), head).await.unwrap().unwrap() }));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let took = first.stop().await;
    assert!(took < Duration::from_secs(5), "the stream kept it open: {took:?}");
    for other in others {
        let other = other.await.unwrap();
        assert_eq!(other.matches("data: word").count(), 10, "a stream that can't be resumed is sent to its end: {other}");
    }

    let (mut seen, text) = client.await.unwrap();
    assert!(text.ends_with("\r\n0\r\n\r\n"), "the stream has a proper end");
    let before = seen.len();
    assert!(before > 50, "{before} events");
    let second = start(&app(), &addr.to_string(), LONG).await;
    listen(addr, &mut seen, before + 200).await;
    happening.abort();
    assert!(seen.len() >= before + 200);
    assert!(seen.iter().copied().eq(1..=seen.len() as u64), "each event once, and in order: {seen:?}");
    second.stop().await;
}

// ------------------------------------------------------------------ cut off

/// An own folder, deleted at the end.
struct Folder(std::path::PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("rondine-shutdown-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        Folder(dir)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

static MESSAGES: AtomicU32 = AtomicU32::new(0);
static CHANGES: AtomicU32 = AtomicU32::new(0);
static TICKS: AtomicU32 = AtomicU32::new(0);

/// The first run never ends.
async fn run(runs: &AtomicU32) -> Result<()> {
    if runs.fetch_add(1, SeqCst) == 0 {
        std::future::pending::<()>().await;
    }
    Ok(())
}

// cut off in its only attempt
#[derive(Serialize, Deserialize, Message)]
#[message(queue = "parcels", max_attempts = 1)]
struct Parcel;

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "notes", partition_key = id)]
struct Note {
    id: String,
}

#[on_message]
async fn parcel(_: Ctx, _: Parcel) -> Result<()> {
    run(&MESSAGES).await
}
#[on_change]
async fn note(_: Ctx, _: Change<Note>) -> Result<()> {
    run(&CHANGES).await
}
#[schedule(cron = "* * * * *")]
async fn minutely(_: Ctx, _: Tick) -> Result<()> {
    run(&TICKS).await
}

#[tokio::test]
async fn work_cut_off_by_the_limit_is_done_again() {
    let dir = Folder::new("cut");
    let now = Timestamp::from_millis(1_767_225_600_000);
    let process = |now| {
        let app = App::new("cut").table::<Note>().on_message(parcel).on_change(note).schedule(minutely);
        LocalRuntime::builder(app).data_dir(&dir.0).manual_clock(now).build().unwrap()
    };
    let runs = || [&MESSAGES, &CHANGES, &TICKS].map(|n| n.load(SeqCst));
    let rt = process(now);
    rt.process_schedules().await.unwrap();
    rt.advance(Duration::from_secs(60));
    rt.ctx().send(Parcel).await.unwrap();
    rt.ctx().table::<Note>().insert(&Note { id: "a".into() }).await.unwrap();
    let server = start(&rt, "127.0.0.1:0", Duration::from_millis(500)).await;
    until("the handlers start", || runs() == [1, 1, 1]).await;
    let took = server.stop().await;
    assert!(took >= Duration::from_millis(500) && took < Duration::from_secs(3), "{took:?}");
    assert_eq!(runs(), [1, 1, 1]);

    // at once, not after a pause
    let rt = process(rt.now());
    rt.drain().await.unwrap();
    rt.process_schedules().await.unwrap();
    assert_eq!(runs(), [2, 2, 2]);
    assert_eq!(rt.dead_letters().unwrap(), []);
    rt.drain().await.unwrap();
    rt.process_schedules().await.unwrap();
    assert_eq!(runs(), [2, 2, 2], "and then it is done");
}

// -------------------------------------------------------------- last things

static LETTERS: AtomicU32 = AtomicU32::new(0);

#[derive(Serialize, Deserialize, Message)]
#[message(queue = "letters")]
struct Letter;

#[on_message]
async fn letter(_: Ctx, _: Letter) -> Result<()> {
    LETTERS.fetch_add(1, SeqCst);
    Ok(())
}

#[endpoint(POST "/letters")]
async fn write_late(ctx: Ctx) -> Result<NoContent> {
    ctx.sleep(Duration::from_millis(600)).await;
    ctx.send(Letter).await?;
    Ok(NoContent)
}

#[tokio::test]
async fn nothing_new_starts_and_the_last_telemetry_is_sent() {
    type Sent = Arc<Mutex<Vec<(String, Vec<u8>)>>>;
    let sent = Sent::default();
    let to = sent.clone();
    let config = rondine::otel::Config { endpoint: "http://localhost".into(), ..Default::default() };
    let rt = LocalRuntime::builder(App::new("last").endpoint(write_late).on_message(letter))
        .var(rondine::otel::OTLP_VAR, serde_json::to_string(&config).unwrap())
        .fetch_handler(move |req| {
            let to = to.clone();
            async move {
                // what is on its way when the server stops must arrive too
                tokio::time::sleep(Duration::from_millis(300)).await;
                to.lock().unwrap().push((req.url, req.body.to_vec()));
                Ok(rondine::fetch::FetchResponse { status: StatusCode::OK, headers: Default::default(), body: Bytes::new() })
            }
        })
        .build()
        .unwrap();
    let server = start(&rt, "127.0.0.1:0", LONG).await;
    let mut s = TcpStream::connect(server.addr).await.unwrap();
    let request = tokio::spawn(async move { ask(&mut s, "POST /letters").await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    server.stop().await;
    assert!(request.await.unwrap().is_err(), "204 has no length, so the connection's end is the answer's");
    assert_eq!(LETTERS.load(SeqCst), 0, "the message waits for the next process");
    let traced = sent.lock().unwrap().iter().any(|(url, body)| url.ends_with("/v1/traces") && String::from_utf8_lossy(body).contains("POST /letters"));
    assert!(traced, "the last request is in the telemetry");
    rt.drain().await.unwrap();
    assert_eq!(LETTERS.load(SeqCst), 1);
}

// ----------------------------------------------------------- a real process

#[cfg(unix)]
mod process {
    use super::*;
    use std::io::{Read, Write};
    use std::process::{Child, Command};

    /// Never gives its thread back.
    #[endpoint(GET "/stuck")]
    async fn stuck() -> NoContent {
        loop {
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// Not a test, but the program of the others.
    #[test]
    fn program() {
        if std::env::var_os("RONDINE_TEST_PROGRAM").is_some() {
            rondine_local::run(App::new("program").endpoint(work).endpoint(stuck));
        }
    }

    struct Program(Child, u16, #[allow(dead_code)] Folder);

    impl Program {
        fn start(name: &str) -> Self {
            // a program that another test starts meanwhile would hold this port for a moment, and answer in place of ours
            static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());
            let starting = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
            let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
            let dir = Folder::new(name);
            let child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "process::program", "--nocapture"])
                .envs([("RONDINE_TEST_PROGRAM", "1"), ("RONDINE_PORT", &port.to_string()), ("TOKIO_WORKER_THREADS", "1")])
                .env("RONDINE_DATA_DIR", &dir.0)
                .spawn()
                .unwrap();
            drop(starting);
            let program = Program(child, port, dir);
            for _ in 0..500 {
                if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                    return program;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            panic!("it doesn't start");
        }
        fn ask(&self, path: &str) -> std::thread::JoinHandle<String> {
            let mut s = std::net::TcpStream::connect(("127.0.0.1", self.1)).unwrap();
            s.write_all(format!("GET {path} HTTP/1.1\r\nhost: x\r\n\r\n").as_bytes()).unwrap();
            let asked = std::thread::spawn(move || {
                let mut out = String::new();
                let _ = s.read_to_string(&mut out);
                out
            });
            std::thread::sleep(Duration::from_millis(300));
            asked
        }
        /// How it ended, and after how long.
        fn signal(&mut self, signal: &str) -> (std::process::ExitStatus, Duration) {
            let started = Instant::now();
            assert!(Command::new("kill").args([signal, &self.0.id().to_string()]).status().unwrap().success());
            while started.elapsed() < Duration::from_secs(60) {
                if let Some(status) = self.0.try_wait().unwrap() {
                    return (status, started.elapsed());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            panic!("it goes on after {signal}");
        }
    }

    impl Drop for Program {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[test]
    fn sigterm_lets_requests_finish() {
        let mut p = Program::start("term");
        let asked = p.ask("/work/1500");
        let (status, took) = p.signal("-TERM");
        assert!(status.success() && took < Duration::from_secs(5), "{status} {took:?}");
        let answer = asked.join().unwrap();
        assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("1500"), "{answer}");
    }

    #[test]
    fn ctrl_c_stops_at_once() {
        let mut p = Program::start("int");
        let _asked = p.ask("/work/20000");
        let (_, took) = p.signal("-INT");
        assert!(took < Duration::from_secs(1), "{took:?}");
    }

    /// The limit is the deadline of the slowest endpoint, 25 s here.
    #[test]
    fn a_handler_that_never_ends_does_not_keep_the_process() {
        let mut p = Program::start("stuck");
        let _asked = p.ask("/stuck");
        let (status, took) = p.signal("-TERM");
        assert!(status.success() && took >= Duration::from_secs(25) && took < Duration::from_secs(31), "{status} {took:?}");
    }
}
