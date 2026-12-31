//! Fan-outs through the app's own address, with a stand-in for Azure's front end.

mod common;

use common::Front;
use rondine::http::RawRequest;
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_azure::handler::Handler;
use rondine_azure::{AzurePlatform, Bindings, SecretSource};
use std::collections::HashMap;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::Duration;

#[piece]
async fn slow_double(ctx: Ctx, n: u32) -> Result<u32> {
    ctx.sleep(Duration::from_millis(50)).await;
    Ok(n * 2)
}

async fn deployed(limit: usize, key: Option<&str>) -> (Arc<Front>, Arc<Handler>) {
    let (front, address) = Front::start(limit).await;
    let bindings = Bindings { own_url: Some(address), ..Default::default() };
    let secrets = SecretSource::Fixed(key.map(|k| ("rondine-piece-key".to_owned(), k.to_owned())).into_iter().collect::<HashMap<_, _>>());
    let platform = AzurePlatform::with_parts(reqwest::Client::new(), bindings, Arc::new(rondine_azure::auth::StaticToken("unused".into())), secrets).unwrap();
    let handler = Arc::new(Handler::new(App::new("fan").piece(slow_double), Arc::new(platform)));
    assert!(front.handler.set(handler.clone()).is_ok());
    (front, handler)
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_pieces_are_tried_again() {
    let (front, app) = deployed(10, Some("k")).await;
    let run = || async { app.ctx.fan_out(slow_double, 0..32).concurrency(32).await };
    let (a, b) = tokio::join!(run(), run());
    for answers in [a, b] {
        let answers: Vec<u32> = answers.into_iter().collect::<Result<_>>().unwrap();
        assert_eq!(answers, (0..32).map(|n| n * 2).collect::<Vec<_>>());
    }
    assert!(front.most.load(SeqCst) <= 10 && front.refused.load(SeqCst) > 0);
}

#[tokio::test]
async fn only_the_app_itself_starts_pieces() {
    let (_front, app) = deployed(10, Some("k")).await;
    let body = |n: u32| serde_json::json!({ "piece": "slow_double", "trace": null, "until": i64::MAX, "input": n.to_string() }).to_string();
    let sign = |key: &str, text: &str| {
        use hmac::Mac;
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(key.as_bytes()).unwrap();
        mac.update(text.as_bytes());
        mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect::<String>()
    };
    let ask = |signature: Option<String>, text: String| {
        let mut req = RawRequest::post(rondine::fan_out::ROUTE);
        if let Some(s) = signature {
            req = req.header("x-rondine-signature", &s);
        }
        req.body = text.into();
        let app = app.clone();
        async move { app.route(req).await.status.as_u16() }
    };
    assert_eq!(ask(Some(sign("k", &body(4))), body(4)).await, 200);
    assert_eq!(ask(Some(sign("k", &body(4))), body(5)).await, 403, "the signature of another piece");
    assert_eq!(ask(Some(sign("other", &body(4))), body(4)).await, 403);
    assert_eq!(ask(Some("nothing".into()), body(4)).await, 403);
    assert_eq!(ask(None, body(4)).await, 403);
}

/// The first deployment: the app may not read its vault yet.
#[tokio::test]
async fn without_a_key_pieces_wait() {
    let (_front, app) = deployed(10, None).await;
    let ctx = app.ctx.until(app.ctx.now() + Duration::from_secs(1));
    let e = ctx.fan_out(slow_double, [1]).await.remove(0).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::NotStarted);
    assert!(e.message().contains("no key to sign it"), "{e}");
}
