//! The portable stream limits, which the core applies to every streaming response.

use rondine::prelude::*;
use rondine::limits::{MAX_STREAM_DURATION, SSE_KEEP_ALIVE};
use rondine_local::LocalRuntime;

#[endpoint(GET "/idle")]
async fn idle() -> Sse<impl Stream<Item = Event>> {
    Sse::new(rondine::stream::pending())
}

#[endpoint(GET "/raw")]
async fn raw() -> RawResponse {
    let chunks = rondine::stream::iter([Ok("a"), Ok("b"), Err(Error::unavailable("upstream went away"))]);
    RawResponse::new(StatusCode::OK).with_body(Body::stream(chunks))
}

fn runtime() -> LocalRuntime {
    let app = App::new("streams").endpoints(endpoints![idle, raw]);
    LocalRuntime::builder(app).manual_clock(Timestamp::from_millis(1_798_156_800_000)).build().expect("valid app")
}

#[tokio::test(start_paused = true)]
async fn idle_sse_gets_keep_alives_and_ends_at_the_portable_maximum() {
    let rt = runtime();
    let res = rt.call(RawRequest::get("/idle")).await;
    assert_eq!(res.header_str("content-type"), Some("text/event-stream"));
    let Body::Stream(mut body) = res.body else { panic!("expected a streaming body") };

    let started = tokio::time::Instant::now();
    let chunk = body.next().await.expect("a keep-alive").expect("no error");
    assert_eq!(chunk, ":\n\n");
    assert_eq!(started.elapsed(), SSE_KEEP_ALIVE);

    rt.advance(MAX_STREAM_DURATION);
    assert!(body.next().await.is_none(), "the stream ends after the portable maximum");
}

#[tokio::test]
async fn raw_stream_errors_end_the_body() {
    let res = runtime().call(RawRequest::get("/raw")).await;
    assert!(res.body.is_stream());
    let mut chunks = res.body.into_stream();
    assert_eq!(chunks.next().await.unwrap().unwrap(), "a");
    assert_eq!(chunks.next().await.unwrap().unwrap(), "b");
    assert!(chunks.next().await.unwrap().is_err());
    assert!(chunks.next().await.is_none());
}

#[tokio::test]
async fn collect_buffers_a_stream_for_tests() {
    let res = runtime().call(RawRequest::get("/raw")).await;
    assert!(res.collect().await.is_err(), "a failed stream does not look complete");
}
