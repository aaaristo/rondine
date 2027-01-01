//! How Cloud Run's container stops. What both servers share is tested more closely in `rondine-local`.
#![cfg(unix)]

use rondine::prelude::*;
use std::io::{Read, Write};
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

#[endpoint(GET "/work/{ms}")]
async fn work(ctx: Ctx, Path(ms): Path<u64>) -> Result<Json<u64>> {
    ctx.sleep(Duration::from_millis(ms)).await;
    Ok(Json(ms))
}

/// Never gives its thread back.
#[endpoint(GET "/stuck")]
async fn stuck() -> NoContent {
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}

#[endpoint(GET "/events")]
async fn feed(last: LastEventId) -> Sse<impl Stream<Item = Event>> {
    let next: u32 = last.0.map_or(0, |id| id.parse::<u32>().unwrap() + 1);
    Sse::new(rondine::stream::unfold(next, move |n| async move {
        // one event per connection, and then silence
        if n > next {
            std::future::pending::<()>().await;
        }
        Some((Event::data("x").id(n.to_string()), n + 1))
    }))
}

#[derive(Serialize, Deserialize, Message)]
#[message(queue = "parcels")]
struct Parcel;

#[on_message]
async fn parcel(_: Ctx, _: Parcel) -> Result<()> {
    std::future::pending().await
}

/// Not a test, but the program of the others.
#[test]
fn program() {
    if std::env::var_os("RONDINE_TEST_PROGRAM").is_some() {
        rondine_gcp::run(App::new("program").endpoints(endpoints![work, stuck, feed]).on_message(parcel));
    }
}

struct Program(Child, u16);

impl Program {
    fn start() -> Self {
        // a program that another test starts meanwhile would hold this port for a moment, and answer in place of ours
        static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let starting = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "program", "--nocapture"])
            .envs([("RONDINE_TEST_PROGRAM", "1"), ("PORT", &port.to_string()), ("RONDINE_GCP_PROJECT", "acme"), ("RONDINE_EVENTS_INSECURE", "1")])
            // as on Cloud Run with one CPU
            .env("TOKIO_WORKER_THREADS", "1")
            .spawn()
            .unwrap();
        drop(starting);
        let program = Program(child, port);
        for _ in 0..500 {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return program;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("it doesn't start");
    }

    /// Returns all that comes back until the connection ends.
    fn send(&self, head: &str, body: &str) -> std::thread::JoinHandle<String> {
        let mut s = std::net::TcpStream::connect(("127.0.0.1", self.1)).unwrap();
        s.write_all(format!("{head}\r\nhost: x\r\ncontent-length: {}\r\n\r\n{body}", body.len()).as_bytes()).unwrap();
        let sent = std::thread::spawn(move || {
            let mut out = String::new();
            let _ = s.read_to_string(&mut out);
            out
        });
        std::thread::sleep(Duration::from_millis(300));
        sent
    }

    fn terminate(&mut self) -> (ExitStatus, Duration) {
        let started = Instant::now();
        assert!(Command::new("kill").args(["-TERM", &self.0.id().to_string()]).status().unwrap().success());
        while started.elapsed() < Duration::from_secs(20) {
            if let Some(status) = self.0.try_wait().unwrap() {
                return (status, started.elapsed());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("it goes on after SIGTERM");
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn requests_finish_and_event_streams_are_closed() {
    let mut p = Program::start();
    let slow: Vec<_> = (0..3).map(|_| p.send("GET /work/3000 HTTP/1.1", "")).collect();
    let events = p.send("GET /events HTTP/1.1\r\nlast-event-id: 7", "");
    let (status, took) = p.terminate();
    assert!(status.success() && took < Duration::from_secs(5), "{status} {took:?}");
    for answer in slow {
        let answer = answer.join().unwrap();
        assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("3000"), "{answer}");
    }
    let events = events.join().unwrap();
    assert!(events.contains("id: 8\n") && events.ends_with("\r\n0\r\n\r\n"), "{events}");
}

/// Cloud Run kills the process 10 s after the signal.
#[test]
fn a_message_cut_off_by_the_limit_is_not_confirmed() {
    let mut p = Program::start();
    let push = serde_json::json!({ "message": { "data": "bnVsbA==", "messageId": "1" }, "subscription": "s" });
    let pushed = p.send("POST /_rondine/events/queue/parcels HTTP/1.1\r\ncontent-type: application/json", &push.to_string());
    let (status, took) = p.terminate();
    assert!(status.success() && took >= Duration::from_secs(6) && took < Duration::from_secs(8), "{status} {took:?}");
    assert_eq!(pushed.join().unwrap(), "", "without an answer, Pub/Sub delivers it again");
}

#[test]
fn a_handler_that_never_ends_does_not_keep_the_process() {
    let mut p = Program::start();
    let _stuck = p.send("GET /stuck HTTP/1.1", "");
    let (status, took) = p.terminate();
    assert!(status.success() && took < Duration::from_secs(10), "{status} {took:?}");
}
