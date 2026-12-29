//! Local-only behavior: stubbing `ctx.fetch` in tests, and `Range` on presigned downloads.

use rondine::fetch::FetchResponse;
use rondine::prelude::*;
use rondine_local::LocalRuntime;
use std::time::Duration;

#[derive(Bucket)]
#[bucket(name = "files")]
struct Files;

#[endpoint(GET "/rate")]
async fn rate(ctx: Ctx) -> ApiResult<Json<serde_json::Value>> {
    let res = ctx.fetch(Method::GET, "https://rates.example.com/eur").await?.error_for_status()?;
    Ok(Json(res.json()?))
}

fn app() -> App {
    App::new("extras").endpoints(endpoints![rate]).bucket::<Files>()
}

#[tokio::test]
async fn fetch_can_be_stubbed_in_tests() {
    let rt = LocalRuntime::builder(app())
        .fetch_handler(|req| async move {
            assert_eq!(req.url, "https://rates.example.com/eur");
            Ok(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: r#"{"usd":1.08}"#.into() })
        })
        .build()
        .unwrap();
    let res = rt.call(RawRequest::get("/rate")).await;
    assert_eq!(res.status, StatusCode::OK, "{}", res.body_text());
    assert_eq!(res.body_json::<serde_json::Value>().unwrap()["usd"], 1.08);
}

#[tokio::test]
async fn presigned_get_honours_range() {
    let rt = LocalRuntime::in_memory(app()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let b = rt.ctx().bucket::<Files>();
    b.put("a.txt", "0123456789").content_type("text/plain").await.unwrap();
    let url = b.presign_get("a.txt", Duration::from_secs(60)).await.unwrap();
    let get = |range: &'static str| {
        let ctx = rt.ctx().clone();
        let url = url.clone();
        async move { ctx.fetch(Method::GET, url).header("range", range).await.unwrap() }
    };
    let res = get("bytes=2-4").await;
    assert_eq!(res.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(res.text(), "234");
    assert_eq!(res.header_str("content-range"), Some("bytes 2-4/10"));
    assert_eq!(get("bytes=-3").await.text(), "789");
    assert_eq!(get("bytes=8-").await.text(), "89");
    assert_eq!(get("bytes=10-").await.status, StatusCode::RANGE_NOT_SATISFIABLE);
}

#[tokio::test]
async fn an_allowed_website_can_use_presigned_urls() {
    let site = "http://localhost:5173";
    let rt = LocalRuntime::builder(app()).var(rondine::cors::ALLOWED_ORIGINS_VAR, site).build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let put = rt.ctx().bucket::<Files>().presign_put("up.txt", Duration::from_secs(60)).await.unwrap();
    let preflight = |origin: &'static str| {
        rt.ctx().fetch(Method::OPTIONS, put.url.clone()).header("origin", origin).header("access-control-request-method", "PUT")
    };
    let res = preflight(site).await.unwrap();
    assert_eq!((res.status, res.header_str("access-control-allow-origin")), (StatusCode::NO_CONTENT, Some(site)));
    assert_eq!(res.header_str("access-control-allow-methods"), Some("GET, PUT"));
    let res = preflight("https://evil.com").await.unwrap();
    assert_eq!((res.status, res.header_str("access-control-allow-origin")), (StatusCode::FORBIDDEN, None));
    let res = rt.ctx().fetch(Method::PUT, put.url.clone()).header("origin", site).body("hi").await.unwrap();
    assert_eq!((res.status, res.header_str("access-control-allow-origin")), (StatusCode::OK, Some(site)));
}

/// Longer than the usual 25 seconds.
#[endpoint(GET "/report", timeout = 60)]
async fn report(_ctx: Ctx) -> ApiResult<NoContent> {
    tokio::time::sleep(Duration::from_secs(40)).await;
    Ok(NoContent)
}

#[endpoint(GET "/slow")]
async fn too_slow(_ctx: Ctx) -> ApiResult<NoContent> {
    tokio::time::sleep(Duration::from_secs(40)).await;
    Ok(NoContent)
}

#[tokio::test(start_paused = true)]
async fn an_endpoint_can_take_longer() {
    use rondine::http::{Method, RawRequest};
    let rt = LocalRuntime::builder(App::new("slow").endpoints(endpoints![report, too_slow])).build().unwrap();
    let get = |path: &'static str| rt.call(RawRequest::new(Method::GET, path));
    assert_eq!(get("/report").await.status.as_u16(), 204);
    assert_eq!(get("/slow").await.status.as_u16(), 504);
}

/// Goes on when all three are being handled.
static ALL_HERE: std::sync::LazyLock<tokio::sync::Barrier> = std::sync::LazyLock::new(|| tokio::sync::Barrier::new(4));

#[derive(serde::Serialize, serde::Deserialize, Message)]
#[message(queue = "meet", max_attempts = 3)]
struct Meet;

#[on_message]
async fn meet(_: Ctx, _: Meet) -> Result<()> {
    ALL_HERE.wait().await;
    Ok(())
}

#[tokio::test]
async fn a_slow_message_does_not_hold_up_the_others() {
    let rt = LocalRuntime::builder(App::new("meet").on_message(meet)).in_memory().build().unwrap();
    for _ in 0..3 {
        rt.ctx().send(Meet).await.unwrap();
    }
    let background = rt.clone();
    let task = tokio::spawn(async move { background.run_background().await });
    tokio::time::timeout(Duration::from_secs(10), ALL_HERE.wait()).await.expect("they wait for each other");
    // handled once, and gone
    tokio::time::sleep(Duration::from_millis(500)).await;
    task.abort();
    assert_eq!(rt.drain().await.unwrap().messages, 0);
}
