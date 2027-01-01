//! Test users, as in `rondine start` and in tests of apps.

use rondine::http::{RawRequest, RawResponse};
use rondine::prelude::*;
use rondine::sign_in::{Config, SIGN_IN_VAR};
use rondine_local::LocalRuntime;
use serde_json::json;
use std::time::Duration;

#[endpoint(GET "/me")]
async fn me(user: User) -> String {
    format!("{} {}", user.id(), user.claim::<String>("email").unwrap_or_default())
}

#[endpoint(GET "/hello")]
async fn hello(user: Option<User>) -> String {
    user.map_or("stranger".to_owned(), |u| u.id().to_owned())
}

fn app(name: &'static str) -> App {
    App::new(name).endpoints(endpoints![me, hello])
}

fn start() -> Timestamp {
    Timestamp::from_millis(1_798_156_800_000)
}

async fn get(rt: &LocalRuntime, path: &str, token: &str) -> (u16, String) {
    let res: RawResponse = rt.call(RawRequest::get(path).bearer(token)).await;
    (res.status.as_u16(), res.body_text())
}

#[tokio::test]
async fn test_users_sign_in() {
    let rt = LocalRuntime::builder(app("shop")).manual_clock(start()).build().unwrap();
    assert_eq!(rt.call(RawRequest::get("/me")).await.status.as_u16(), 401);
    let token = rt.test_token("ada");
    assert_eq!(get(&rt, "/me", &token).await, (200, "ada ".into()));
    assert_eq!(get(&rt, "/hello", &token).await, (200, "ada".into()));
    let with_email = rt.test_token_with("ada", json!({ "email": "ada@example.com" }));
    assert_eq!(get(&rt, "/me", &with_email).await, (200, "ada ada@example.com".into()));

    // of another app, and after an hour
    let other = LocalRuntime::builder(app("other")).manual_clock(start()).build().unwrap();
    assert_eq!(get(&other, "/me", &token).await.0, 401);
    rt.advance(Duration::from_secs(3600 + 61));
    assert_eq!(get(&rt, "/me", &token).await.0, 401);
    assert_eq!(get(&rt, "/hello", &token).await.0, 401);
    assert_eq!(get(&rt, "/me", &rt.test_token("ada")).await.0, 200);
}

async fn serve(rt: &LocalRuntime) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    url
}

#[tokio::test]
async fn tokens_over_http() {
    let rt = LocalRuntime::builder(app("shop")).build().unwrap();
    let url = format!("{}/_rondine/test-token", serve(&rt).await);
    let ctx = rt.ctx();
    let token = ctx.fetch(Method::POST, &url).body(r#"{"sub":"ada","email":"a@b.c"}"#).await.unwrap();
    assert_eq!(token.status.as_u16(), 200);
    let token = String::from_utf8(token.body.to_vec()).unwrap();
    assert_eq!(get(&rt, "/me", &token).await, (200, "ada a@b.c".into()));
    for bad in ["", "{}", r#"{"sub":""}"#, r#"{"sub":1}"#, "[]"] {
        assert_eq!(ctx.fetch(Method::POST, &url).body(bad).await.unwrap().status.as_u16(), 400, "{bad}");
    }
    assert_eq!(ctx.fetch(Method::GET, &url).await.unwrap().status.as_u16(), 405);
}

/// With a real service there are no test users, not even for tokens made elsewhere.
#[tokio::test]
async fn a_real_service_replaces_them() {
    let setting = serde_json::to_string(&Config { issuer: "https://issuer.example.com".into(), audience: "shop".into(), ..Default::default() }).unwrap();
    let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = asked.clone();
    let rt = LocalRuntime::builder(app("shop"))
        .var(SIGN_IN_VAR, &setting)
        .fetch_handler(move |_| {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async { Err(Error::unavailable("no network")) }
        })
        .build()
        .unwrap();
    assert_eq!(get(&rt, "/me", &rt.test_token("ada")).await.0, 401);
    let forged = rt.test_token_with("ada", json!({ "iss": "https://issuer.example.com" }));
    assert_eq!(get(&rt, "/me", &forged).await.0, 503);
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1, "it asks the real service");
    let url = format!("{}/_rondine/test-token", serve(&rt).await);
    let plain = LocalRuntime::builder(app("client")).build().unwrap();
    assert_eq!(plain.ctx().fetch(Method::POST, &url).body(r#"{"sub":"ada"}"#).await.unwrap().status.as_u16(), 404);
}
