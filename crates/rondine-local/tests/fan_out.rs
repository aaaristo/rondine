//! Fan-outs: order, limits, a busy cloud, time that runs out.

use rondine::fan_out::Piece;
use rondine::limits::{MAX_CONCURRENCY, MAX_PIECES, MAX_PIECE_BYTES};
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_local::{Fate, LocalBuilder, LocalRuntime};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Serialize, Deserialize, Clone, Default)]
struct Work {
    n: usize,
    ms: u64,
}

fn work(n: usize) -> Work {
    Work { n, ms: 5 }
}

/// Fails for 13.
#[piece]
async fn double(ctx: Ctx, w: Work) -> Result<usize> {
    ctx.sleep(Duration::from_millis(w.ms)).await;
    if w.n == 13 {
        return Err(Error::conflict("unlucky"));
    }
    Ok(w.n * 2)
}

#[piece(timeout = 1)]
async fn brief(ctx: Ctx, w: Work) -> Result<usize> {
    ctx.sleep(Duration::from_millis(w.ms)).await;
    Ok(w.n)
}

#[piece]
async fn echo(_ctx: Ctx, size: usize) -> Result<String> {
    Ok("x".repeat(size))
}

#[piece]
async fn length(_ctx: Ctx, text: String) -> Result<usize> {
    Ok(text.len())
}

#[piece]
async fn nested(ctx: Ctx, n: usize) -> Result<usize> {
    ctx.fan_out(double, [work(n)]).await.remove(0)
}

#[piece]
async fn panics(_ctx: Ctx, n: usize) -> Result<usize> {
    if n == 0 {
        panic!("on purpose");
    }
    Ok(n)
}

#[piece]
async fn unregistered(_ctx: Ctx, n: usize) -> Result<usize> {
    Ok(n)
}

/// 32 slow pieces in an endpoint with little time.
#[endpoint(GET "/hurry", timeout = 2)]
async fn hurry(ctx: Ctx) -> ApiResult<Json<Vec<String>>> {
    let answers = ctx.fan_out(double, (0..6).map(|n| Work { n, ms: if n == 0 { 5 } else { 60_000 } })).concurrency(2).await;
    Ok(Json(answers.into_iter().map(|a| a.map_or_else(|e| e.kind().name(), |n| n.to_string())).collect()))
}

#[endpoint(GET "/unregistered")]
async fn no_such(ctx: Ctx) -> Result<Json<usize>> {
    Ok(Json(ctx.fan_out(unregistered, [1]).await.remove(0)?))
}

fn builder() -> LocalBuilder {
    let app = App::new("fan").piece(double).piece(brief).piece(echo).piece(length).piece(nested).piece(panics);
    LocalRuntime::builder(app.endpoints(endpoints![hurry, no_such]))
}

/// Counts how many pieces run at once and notes the most.
#[derive(Default, Clone)]
struct Counter(Arc<(AtomicUsize, AtomicUsize)>);

static RUNNING: Mutex<Option<Counter>> = Mutex::new(None);

#[piece]
async fn counted(ctx: Ctx, w: Work) -> Result<usize> {
    let c = RUNNING.lock().unwrap().clone().unwrap();
    let now = c.0 .0.fetch_add(1, SeqCst) + 1;
    c.0 .1.fetch_max(now, SeqCst);
    ctx.sleep(Duration::from_millis(w.ms)).await;
    c.0 .0.fetch_sub(1, SeqCst);
    Ok(w.n)
}

#[tokio::test]
async fn never_more_than_the_concurrency_and_a_slow_piece_holds_up_nobody() {
    let counter = Counter::default();
    *RUNNING.lock().unwrap() = Some(counter.clone());
    let rt = LocalRuntime::in_memory(App::new("fan").piece(counted)).unwrap();
    let started = Instant::now();
    // one takes a second; the other 99 need 99 * 40 / 7 = 570 ms next to it
    let inputs = (0..100).map(|n| Work { n, ms: if n == 3 { 1000 } else { 40 } });
    let answers: Vec<Result<usize>> = rt.ctx().fan_out(counted, inputs).concurrency(8).await;
    let took = started.elapsed();
    assert_eq!(answers.into_iter().collect::<Result<Vec<_>>>().unwrap(), (0..100).collect::<Vec<_>>());
    assert_eq!(counter.0 .1.load(SeqCst), 8);
    assert!(took >= Duration::from_secs(1) && took < Duration::from_millis(1450), "{took:?}");
}

#[tokio::test]
async fn one_failure_stops_nobody_and_is_not_repeated() {
    let starts = Arc::new(AtomicUsize::new(0));
    let count = starts.clone();
    let rt = builder()
        .on_piece(move |p| {
            count.fetch_add(1, SeqCst);
            assert_eq!(p.name, "double");
            if p.input["n"] == 7 { Fate::Fail(Error::unavailable("the network broke")) } else { Fate::Run }
        })
        .build()
        .unwrap();
    let answers = rt.ctx().fan_out(double, (0..20).map(work)).await;
    for (n, a) in answers.into_iter().enumerate() {
        match n {
            7 => assert_eq!(a.unwrap_err(), Error::unavailable("the network broke")),
            13 => assert_eq!(a.unwrap_err(), Error::conflict("unlucky")),
            _ => assert_eq!(a.unwrap(), n * 2),
        }
    }
    assert_eq!(starts.load(SeqCst), 20);
    let rt = builder().build().unwrap();
    let answers = rt.ctx().fan_out(panics, 0..3).await;
    assert_eq!(answers[0].as_ref().unwrap_err().kind(), ErrorKind::Internal);
    assert_eq!(answers[1..], [Ok(1), Ok(2)]);
}

#[tokio::test]
async fn limits() {
    let rt = builder().build().unwrap();
    let ctx = rt.ctx();
    assert!(ctx.fan_out(double, []).await.is_empty());
    for n in [0, MAX_CONCURRENCY + 1] {
        let answers = ctx.fan_out(double, (0..3).map(work)).concurrency(n).await;
        assert!(answers.len() == 3 && answers.iter().all(|a| a.as_ref().unwrap_err().kind() == ErrorKind::Invalid), "{n}");
    }
    let answers = ctx.fan_out(double, (0..=MAX_PIECES).map(work)).await;
    assert!(answers.len() == MAX_PIECES + 1 && answers.iter().all(|a| a.as_ref().unwrap_err().kind() == ErrorKind::LimitExceeded));
    // two quotes around each
    let most = MAX_PIECE_BYTES - 2;
    let answers = ctx.fan_out(length, [most, most + 1].map(|n| "x".repeat(n))).await;
    assert_eq!(answers[0], Ok(most));
    assert_eq!(answers[1].as_ref().unwrap_err().kind(), ErrorKind::LimitExceeded);
    let answers = ctx.fan_out(echo, [most, most + 1]).await;
    assert_eq!(answers[0].as_ref().unwrap().len(), most);
    assert_eq!(answers[1].as_ref().unwrap_err().kind(), ErrorKind::LimitExceeded);
}

#[tokio::test]
async fn no_fan_out_inside_a_fan_out() {
    let rt = builder().build().unwrap();
    let e = rt.ctx().fan_out(nested, [1]).await.remove(0).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Invalid);
    assert!(e.message().contains("can't start another fan-out"), "{e}");
    let res = rt.call(RawRequest::new(Method::GET, "/unregistered")).await;
    let body = res.body.collect().await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("App::piece(unregistered)"), "{body:?}");
}

#[tokio::test]
async fn a_piece_has_a_time_limit() {
    let rt = builder().build().unwrap();
    let answers = rt.ctx().fan_out(brief, [Work { n: 1, ms: 5000 }, Work { n: 2, ms: 5 }]).await;
    let e = answers[0].as_ref().unwrap_err();
    assert_eq!((e.kind(), e.message()), (ErrorKind::Unavailable, "took longer than 1 s"));
    assert_eq!(answers[1], Ok(2));
}

#[tokio::test]
async fn when_the_time_of_the_caller_is_up() {
    let rt = builder().build().unwrap();
    let started = Instant::now();
    let res = rt.call(RawRequest::new(Method::GET, "/hurry")).await;
    assert!(started.elapsed() < Duration::from_secs(2), "the endpoint still answers itself");
    let answers: Vec<String> = serde_json::from_slice(&res.body.collect().await.unwrap()).unwrap();
    assert_eq!(answers, ["0", "Unavailable", "Unavailable", "NotStarted", "NotStarted", "NotStarted"]);
}

#[tokio::test]
async fn refused_pieces_are_tried_again() {
    let tries = Arc::new(Mutex::new(vec![0; 4]));
    let seen = tries.clone();
    let rt = builder()
        .on_piece(move |p| {
            let mut t = seen.lock().unwrap();
            let n = p.input["n"].as_u64().unwrap() as usize;
            t[n] += 1;
            if n == 2 && t[n] <= 3 { Fate::Refuse } else { Fate::Run }
        })
        .build()
        .unwrap();
    let started = Instant::now();
    let answers = rt.ctx().fan_out(double, (0..4).map(work)).await;
    assert_eq!(answers, [Ok(0), Ok(2), Ok(4), Ok(6)]);
    assert_eq!(*tries.lock().unwrap(), [1, 1, 4, 1]);
    // the pauses grow: at least half of 100, 200 and 400 ms
    assert!(started.elapsed() >= Duration::from_millis(350), "{:?}", started.elapsed());
}

/// Its caller has 3 seconds.
#[endpoint(GET "/crowd/{ms}", timeout = 3)]
async fn crowd(ctx: Ctx, Path(ms): Path<u64>) -> ApiResult<Json<Vec<String>>> {
    let answers = ctx.fan_out(double, (100..132).map(|n| Work { n, ms })).concurrency(32).await;
    Ok(Json(answers.into_iter().map(|a| a.map_or_else(|e| e.kind().name(), |_| "ok".into())).collect()))
}

#[tokio::test]
async fn a_cloud_that_allows_ten_functions() {
    // the endpoint is one of the ten
    let rt = LocalRuntime::builder(App::new("fan").piece(double).endpoint(crowd)).pieces_at_once(9).build().unwrap();
    let call = |ms: u64| {
        let rt = rt.clone();
        async move {
            let res = rt.call(RawRequest::new(Method::GET, &format!("/crowd/{ms}"))).await;
            serde_json::from_slice::<Vec<String>>(&res.body.collect().await.unwrap()).unwrap()
        }
    };
    assert_eq!(call(20).await, vec!["ok"; 32], "enough time for all");
    let started = Instant::now();
    let (a, b) = tokio::join!(call(700), call(700));
    assert!(started.elapsed() < Duration::from_secs(3), "neither hangs");
    let all: Vec<&String> = a.iter().chain(&b).collect();
    assert!(all.iter().any(|s| *s == "ok") && all.iter().any(|s| *s == "NotStarted"), "{all:?}");
    assert!(all.iter().all(|s| ["ok", "NotStarted", "Unavailable"].contains(&s.as_str())), "{all:?}");
}

#[tokio::test]
async fn pieces_belong_to_the_trace_of_their_caller() {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let keep = lines.clone();
    let rt = LocalRuntime::builder(App::new("fan").piece(double).endpoint(crowd)).on_log(move |l| keep.lock().unwrap().push(l.clone())).build().unwrap();
    rt.call(RawRequest::new(Method::GET, "/crowd/1")).await;
    let lines = lines.lock().unwrap();
    assert_eq!(lines.iter().filter(|l| l.message == "piece double").count(), 32);
    assert!(lines.iter().all(|l| l.trace == lines[0].trace));
}

#[tokio::test]
async fn nobody_starts_a_piece_from_outside() {
    let rt = builder().build().unwrap();
    for path in ["/_rondine/piece", "/_rondine/pieces", "/double"] {
        let body = r#"{"piece":"double","trace":null,"until":9999999999999,"input":"{\"n\":1,\"ms\":1}"}"#;
        let res = rt.call(RawRequest::new(Method::POST, path).with_body(body)).await;
        assert_eq!(res.status, StatusCode::NOT_FOUND, "{path}");
    }
}

#[test]
fn declarations() {
    assert_eq!((double::NAME, double::TIMEOUT, brief::TIMEOUT), ("double", 25, 1));
    let app = App::new("fan").piece(double).piece(double);
    assert_eq!(app.validate().unwrap_err(), ["piece `double` is registered twice"]);
    let m = serde_json::to_value(App::new("fan").piece(brief).manifest()).unwrap();
    assert_eq!(m["pieces"], serde_json::json!([{ "name": "brief", "timeout": 1 }]));
}
