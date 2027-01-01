//! Fan-outs through Lambda's `Invoke`, with a stand-in for Lambda.

mod common;

use common::{Lambda, FUNCTION};
use rondine::prelude::*;
use rondine::fetch::FetchRequest;
use rondine::http::{Method, RawResponse, StatusCode};
use rondine::ErrorKind;
use rondine_aws::{AwsPlatform, Bindings};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::Duration;

#[piece]
async fn slow_double(ctx: Ctx, n: u32) -> Result<u32> {
    ctx.sleep(Duration::from_millis(50)).await;
    Ok(n * 2)
}

#[endpoint(GET "/busy")]
async fn busy(ctx: Ctx) -> ApiResult<RawResponse> {
    ctx.sleep(Duration::from_millis(50)).await;
    Ok(RawResponse::new(StatusCode::TOO_MANY_REQUESTS))
}

fn busy_request(ms: u64) -> FetchRequest {
    FetchRequest {
        method: Method::GET,
        url: "/busy".into(),
        headers: Default::default(),
        body: Default::default(),
        timeout: Duration::from_millis(ms),
        follow_redirects: false,
        service: None,
        confidential: false,
        public_only: false,
    }
}

async fn deployed(limit: usize) -> (Arc<Lambda>, Ctx) {
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .build();
    let (lambda, client) = Lambda::start(limit).await;
    let ctx = Ctx::new(Arc::new(AwsPlatform::with_options(&sdk, Bindings::from_env(), true).with_function(client, FUNCTION)));
    assert!(lambda.app.set((Arc::new(App::new("fan").piece(slow_double).endpoints(endpoints![busy])), ctx.clone())).is_ok());
    (lambda, ctx)
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_pieces_are_tried_again() {
    let (lambda, ctx) = deployed(10).await;
    let run = || async { ctx.fan_out(slow_double, 0..32).concurrency(32).await };
    let (a, b) = tokio::join!(run(), run());
    for answers in [a, b] {
        let answers: Vec<u32> = answers.into_iter().collect::<Result<_>>().unwrap();
        assert_eq!(answers, (0..32).map(|n| n * 2).collect::<Vec<_>>());
    }
    assert!(lambda.most.load(SeqCst) <= 10);
    assert!(lambda.refused.load(SeqCst) > 0);
}

#[tokio::test]
async fn an_app_that_is_always_refused_gets_an_error_it_can_recognise() {
    let (_lambda, ctx) = deployed(0).await;
    let ctx = ctx.until(ctx.now() + Duration::from_secs(2));
    let answers = ctx.fan_out(slow_double, 0..3).await;
    assert_eq!(answers.len(), 3);
    for a in answers {
        let e = a.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::NotStarted, "{e}");
        assert!(e.message().contains("too many functions are running (TooManyRequestsException)"), "{e}");
    }
}

#[tokio::test]
async fn a_call_to_another_app_waits_for_a_free_function() {
    let (lambda, ctx) = deployed(1).await;
    let call = |ms| {
        let req = busy_request(ms);
        ctx.platform().call(&format!("lambda:{FUNCTION}"), req)
    };
    let (a, b, c) = tokio::join!(call(10_000), call(10_000), call(10_000));
    for answer in [a, b, c] {
        assert_eq!(answer.unwrap().status, 429, "the answer of the app itself, which is not asked again");
    }
    assert!(lambda.refused.load(SeqCst) >= 2);

    let (_lambda, ctx) = deployed(0).await;
    let req = busy_request(300);
    let e = ctx.platform().call(&format!("lambda:{FUNCTION}"), req).await.unwrap_err();
    assert!(e.message().contains("no answer within 300 ms"), "{e}");
}
