//! The whole app in one process, with prepared answers instead of a model.

use chat::Exchange;
use rondine::prelude::*;
use rondine_local::LocalRuntime;
use rondine_models::testing::{answers, Say};
use serde_json::json;

const CHAT: &str = "/api/chats/01KDM5W7M0000000000000000A";

fn runtime(say: impl IntoIterator<Item = Say>) -> LocalRuntime {
    LocalRuntime::builder(chat::app()).manual_clock(Timestamp::from_millis(1_798_156_800_000)).secret("MODEL_KEY", "test").fetch_handler(answers(say)).build().unwrap()
}

async fn ask(rt: &LocalRuntime, text: &str) -> RawResponse {
    rt.call(RawRequest::post(CHAT).json(&json!({ "text": text }))).await
}

async fn history(rt: &LocalRuntime) -> Vec<Exchange> {
    rt.call(RawRequest::get(CHAT)).await.body_json().unwrap()
}

#[tokio::test]
async fn answers_are_sent_and_saved() {
    let rt = runtime([Say::text("Hello\nthere!"), Say::text("Fine.")]);
    let res = ask(&rt, "Hi").await;
    assert_eq!(res.header_str("content-type"), Some("text/event-stream"));
    let body = res.body.collect().await.unwrap();
    assert_eq!(String::from_utf8_lossy(&body), "event: text\ndata: \"Hello\\nthere!\"\n\nevent: done\ndata: \n\n");
    rt.advance(1.minutes());
    ask(&rt, "How are you?").await.body.collect().await.unwrap();

    let saved: Vec<_> = history(&rt).await.into_iter().map(|e| (e.question, e.answer)).collect();
    assert_eq!(saved, [("Hi".into(), "Hello\nthere!".into()), ("How are you?".into(), "Fine.".to_owned())]);
}

#[tokio::test]
async fn nothing_is_saved_without_an_answer() {
    // no prepared answer: the model can't be reached
    let rt = runtime([]);
    assert_eq!(ask(&rt, "Hi").await.status.as_u16() / 100, 5);
    assert_eq!(ask(&rt, " ").await.status, StatusCode::BAD_REQUEST);
    assert!(history(&rt).await.is_empty());
}
