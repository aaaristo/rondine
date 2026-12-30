//! Fan-outs through Lambda's `Invoke`, with a stand-in for Lambda.

mod common;

use common::{Lambda, FUNCTION};
use rondine::prelude::*;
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

async fn deployed(limit: usize) -> (Arc<Lambda>, Ctx) {
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .build();
    let (lambda, client) = Lambda::start(limit).await;
    let ctx = Ctx::new(Arc::new(AwsPlatform::with_options(&sdk, Bindings::from_env(), true).with_function(client, FUNCTION)));
    assert!(lambda.app.set((Arc::new(App::new("fan").piece(slow_double)), ctx.clone())).is_ok());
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
