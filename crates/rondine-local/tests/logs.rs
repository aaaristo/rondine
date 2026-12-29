//! Log lines, and the trace that ties them together across queues and apps.

use rondine::log::{Level, Line, TRACEPARENT, TRACE_HEADER};
use rondine::prelude::*;
use rondine_local::LocalRuntime;
use std::sync::{Arc, Mutex};

type Lines = Arc<Mutex<Vec<Line>>>;

#[derive(Message, Serialize, Deserialize)]
#[message(queue = "work", max_attempts = 1)]
struct Work {
    id: u32,
}

#[endpoint(POST "/orders/{id}")]
async fn order(ctx: Ctx, Path(id): Path<u32>) -> Result<StatusCode> {
    info!(ctx, "order taken", order = id, note = "two words");
    debug!(ctx, "not written", costly = panic_if_evaluated());
    ctx.send(Work { id }).await?;
    Ok(StatusCode::ACCEPTED)
}

fn panic_if_evaluated() -> u32 {
    panic!("a line below the level must not be evaluated")
}

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "notes", partition_key = id)]
struct Note {
    id: String,
}

#[endpoint(POST "/notes")]
async fn add_note(ctx: Ctx) -> Result<StatusCode> {
    ctx.table::<Note>().put(&Note { id: "n".into() }).await?;
    Ok(StatusCode::CREATED)
}

#[on_change(Note)]
async fn note_changed(ctx: Ctx, _: Change<Note>) -> Result<()> {
    ctx.send(Work { id: 1 }).await
}

#[endpoint(GET "/broken")]
async fn broken(_: Ctx) -> Result<StatusCode> {
    Err(Error::internal("the password is hunter2"))
}

#[on_message]
async fn work(ctx: Ctx, w: Work) -> Result<()> {
    if w.id == 13 {
        return Err(Error::invalid("unlucky"));
    }
    ctx.app("billing").post(format!("/bills/{}", w.id)).await?;
    ctx.app("billing").post(format!("/bills/{}", w.id)).send_later().await
}

#[endpoint(POST "/bills/{id}")]
async fn bill(ctx: Ctx, Path(id): Path<u32>) -> Result<StatusCode> {
    warn!(ctx, "billed", id = id);
    Ok(StatusCode::CREATED)
}

fn start(private: bool, vars: &[(&str, &str)]) -> (LocalRuntime, Lines) {
    let lines: Lines = Default::default();
    let collect = |lines: &Lines| {
        let lines = lines.clone();
        move |l: &Line| lines.lock().unwrap().push(l.clone())
    };
    let mut billing = LocalRuntime::builder(App::new("billing").endpoints(endpoints![bill])).in_memory().on_log(collect(&lines));
    if private {
        billing = billing.var(rondine::calls::PRIVATE_VAR, "1");
    }
    let app = App::new("orders").endpoints(endpoints![order, broken, add_note]).tables(tables![Note]).on_change(note_changed).on_message(work).calls("billing");
    let mut orders = LocalRuntime::builder(app).in_memory().called_app("billing", billing.build().unwrap()).on_log(collect(&lines));
    for (k, v) in vars {
        orders = orders.var(*k, *v);
    }
    (orders.build().unwrap(), lines)
}

fn messages(lines: &Lines) -> Vec<String> {
    lines.lock().unwrap().iter().map(|l| l.message.clone()).collect()
}

#[tokio::test]
async fn one_trace_from_the_request_to_the_other_app() {
    let (orders, lines) = start(true, &[]);
    let res = orders.call(RawRequest::new(Method::POST, "/orders/7")).await;
    let trace = res.header_str(TRACE_HEADER).unwrap().to_owned();
    orders.drain().await.unwrap();
    assert_eq!(
        messages(&lines),
        ["order taken", "POST /orders/{id}", "billed", "POST /bills/{id}", "message work", "billed", "POST /bills/{id}", "message app-calls"]
    );
    let lines = lines.lock().unwrap();
    assert!(lines.iter().all(|l| l.trace == trace), "{lines:#?}");
    assert_eq!(lines[0].fields["order"], 7);
    assert_eq!((&lines[1].fields["status"], &lines[1].fields["kind"]), (&202.into(), &"http".into()));
    assert_eq!((lines[2].level, &lines[4].fields["attempt"]), (Level::Warn, &1.into()));
}

#[tokio::test]
async fn a_change_continues_the_trace_of_its_write() {
    let (orders, lines) = start(true, &[]);
    let trace = |res: RawResponse| res.header_str(TRACE_HEADER).unwrap().to_owned();
    for _ in 0..2 {
        let id = trace(orders.call(RawRequest::new(Method::POST, "/notes")).await);
        orders.drain().await.unwrap();
        let lines = std::mem::take(&mut *lines.lock().unwrap());
        assert!(lines.iter().any(|l| l.message == "change note_changed") && lines.iter().any(|l| l.message == "message work"));
        assert!(lines.iter().all(|l| l.trace == id), "each write has its own trace: {lines:#?}");
    }
}

#[tokio::test]
async fn strangers_cannot_choose_the_trace() {
    let (orders, lines) = start(false, &[]);
    let theirs = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let res = orders.call(RawRequest::new(Method::POST, "/orders/7").header(TRACEPARENT, theirs)).await;
    assert_ne!(res.header_str(TRACE_HEADER), Some("4bf92f3577b34da6a3ce929d0e0e4736"));
    assert_eq!(lines.lock().unwrap()[1].fields["caller_trace"], "4bf92f3577b34da6a3ce929d0e0e4736");
}

#[tokio::test]
async fn failures_say_why_in_the_log_only() {
    let (orders, lines) = start(true, &[]);
    let res = orders.call(RawRequest::new(Method::GET, "/broken")).await;
    let body = String::from_utf8(res.body.collect().await.unwrap().to_vec()).unwrap();
    assert!(!body.contains("hunter2"));
    orders.call(RawRequest::new(Method::POST, "/orders/13")).await;
    orders.drain().await.unwrap();
    let lines = lines.lock().unwrap();
    let errors: Vec<_> = lines.iter().filter(|l| l.level == Level::Error).map(|l| (l.message.as_str(), l.fields["error"].as_str().unwrap())).collect();
    assert_eq!(errors, [("GET /broken", "the password is hunter2"), ("message work", "unlucky")]);
}

#[tokio::test]
async fn the_level_decides_what_is_written() {
    let (orders, lines) = start(true, &[(rondine::log::LEVEL_VAR, "error")]);
    orders.call(RawRequest::new(Method::POST, "/orders/7")).await;
    assert!(messages(&lines).is_empty());
    let (orders, lines) = start(true, &[]);
    orders.call(RawRequest::new(Method::GET, "/unknown")).await;
    assert!(messages(&lines).is_empty(), "scanners fill no logs");
}
