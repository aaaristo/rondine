//! Calls between apps: waiting for the answer, and sent later with retries.

use rondine::calls::CALL_ID_HEADER;
use rondine::prelude::*;
use rondine_local::LocalRuntime;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Invoice {
    order: String,
}

/// The called app. It notes the id of every call, and answers 503 to the first `failures`.
fn billing(failures: usize) -> (App, Arc<Mutex<Vec<String>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let calls = seen.clone();
    let create = rondine::app::EndpointDef::new(Method::POST, "/invoices", "create", move |_, req: RawRequest| {
        let calls = calls.clone();
        Box::pin(async move {
            let mut calls = calls.lock().unwrap();
            calls.push(req.header_str(CALL_ID_HEADER).unwrap().to_owned());
            if calls.len() <= failures {
                return RawResponse::text(StatusCode::SERVICE_UNAVAILABLE, "busy");
            }
            let mut res = RawResponse::json(StatusCode::CREATED, &serde_json::from_slice::<serde_json::Value>(&req.body).unwrap());
            res = res.with_header("x-query", req.query.as_deref().unwrap_or_default());
            res
        })
    });
    (App::new("billing").endpoints(vec![create]), seen)
}

fn pair(failures: usize) -> (LocalRuntime, Arc<Mutex<Vec<String>>>) {
    let (app, seen) = billing(failures);
    let billing = LocalRuntime::in_memory(app).unwrap();
    let orders = App::new("orders").calls("billing");
    (LocalRuntime::builder(orders).in_memory().manual_clock(Timestamp::from_millis(1_800_000_000_000)).called_app("billing", billing).build().unwrap(), seen)
}

#[tokio::test]
async fn a_call_waits_for_the_answer() {
    let (orders, _) = pair(1);
    let invoice = Invoice { order: "o-1".into() };
    let call = || orders.ctx().app("billing").post("/invoices?draft=1").json(&invoice);
    // an error status is an answer too, and nothing is repeated behind the caller's back
    assert_eq!(call().await.unwrap().status, StatusCode::SERVICE_UNAVAILABLE);
    let res = call().await.unwrap();
    assert_eq!((res.status, res.header_str("x-query")), (StatusCode::CREATED, Some("draft=1")));
    assert_eq!(res.json::<Invoice>().unwrap(), invoice);
    // paths only: a call can't be sent anywhere else
    for path in ["invoices", "//evil.com/x", "https://evil.com"] {
        assert!(orders.ctx().app("billing").get(path).await.unwrap_err().message().contains("needs a path"), "{path}");
    }
    let undeclared = orders.ctx().app("payroll").get("/x").await.unwrap_err();
    assert!(undeclared.message().contains("App::calls(\"payroll\")"), "{undeclared}");
}

#[tokio::test]
async fn a_call_sent_later_is_retried_with_the_same_id() {
    let (orders, seen) = pair(2);
    orders.ctx().app("billing").post("/invoices").json(&Invoice { order: "o-1".into() }).send_later().await.unwrap();
    assert!(seen.lock().unwrap().is_empty(), "nothing is sent before the queue delivers it");
    for _ in 0..4 {
        orders.drain().await.unwrap();
        orders.advance(Duration::from_secs(3600));
    }
    let ids = seen.lock().unwrap().clone();
    assert_eq!(ids.len(), 3, "two failures, one success, no more");
    assert!(ids.iter().all(|i| *i == ids[0]));
    assert!(orders.dead_letters().unwrap().is_empty());

    let (orders, seen) = pair(usize::MAX);
    orders.ctx().app("billing").post("/invoices").json(&1).send_later().await.unwrap();
    for _ in 0..8 {
        orders.drain().await.unwrap();
        orders.advance(Duration::from_secs(3600));
    }
    assert_eq!(seen.lock().unwrap().len(), 5);
    let dead = orders.dead_letters().unwrap();
    assert!(dead.len() == 1 && dead[0].error.contains("answered 503"), "{dead:?}");

    let too_large = orders.ctx().app("billing").post("/invoices").body("x".repeat(70_000)).send_later().await;
    assert!(too_large.unwrap_err().message().contains("64 KB"));
}

#[test]
fn the_calls_queue_is_reserved_and_declared_once() {
    let app = App::new("orders").calls("billing").calls("email");
    app.validate().unwrap();
    let m = app.manifest();
    assert_eq!((m.calls.len(), m.queues.len(), m.message_handlers.len()), (2, 1, 1));
    assert!(App::new("orders").calls("billing").calls("billing").validate().is_err());
}
