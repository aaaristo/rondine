//! Calls on behalf of a user through local apps, with test users.

use rondine::app::EndpointDef;
use rondine::exchange::USER_TOKEN_HEADER;
use rondine::http::{FromRequest, IntoResponse};
use rondine::prelude::*;
use rondine::sign_in::TakesUser;
use rondine_local::LocalRuntime;
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Asks the next app, if there is one, and adds its own name and the user to what that answers.
fn app(name: &'static str, next: Option<&'static str>) -> App {
    let mut who = EndpointDef::new(Method::GET, "/who", "who", move |ctx: Ctx, req: RawRequest| {
        Box::pin(async move {
            let user = User::from_request(&req, &ctx).expect("the router has checked it");
            let me = format!("{name}:{}:{}", user.id(), user.claim::<String>("email").unwrap_or_default());
            let Some(next) = next else { return RawResponse::text(StatusCode::OK, me) };
            match ctx.app(next).on_behalf_of(&user).get("/who").await {
                Ok(res) => RawResponse::text(res.status, format!("{me} {}", res.text())),
                Err(e) => e.into_response(),
            }
        })
    });
    who.user = TakesUser::Required;
    let app = App::new(name).endpoint(who);
    next.into_iter().fold(app, App::calls)
}

fn start() -> Timestamp {
    Timestamp::from_millis(1_800_000_000_000)
}

async fn who(rt: &LocalRuntime, req: RawRequest) -> (u16, String) {
    let res = rt.call(req).await;
    (res.status.as_u16(), res.body_text())
}

#[tokio::test]
async fn through_a_chain_of_apps() {
    let lines = Arc::new(Mutex::new(String::new()));
    let log = lines.clone();
    let build = |b: rondine_local::LocalBuilder| {
        let log = log.clone();
        // payloads are logged too, and still no token is there
        b.in_memory().manual_clock(start()).var("RONDINE_LOG_PAYLOADS_UNTIL", "2027-01-16T00:00:00Z").on_log(move |l| log.lock().unwrap().push_str(&l.json().to_string())).build().unwrap()
    };
    let ledger = build(LocalRuntime::builder(app("ledger", None)));
    let billing = build(LocalRuntime::builder(app("billing", Some("ledger"))).called_app("ledger", ledger.clone()));
    let orders = build(LocalRuntime::builder(app("orders", Some("billing"))).called_app("billing", billing.clone()));

    let token = orders.test_token_with("ada", json!({ "email": "a@b.c" }));
    assert_eq!(who(&orders, RawRequest::get("/who").bearer(&token)).await, (200, "orders:ada:a@b.c billing:ada:a@b.c ledger:ada:a@b.c".into()));
    assert_eq!(who(&orders, RawRequest::get("/who").bearer(&orders.test_token("eve"))).await.1, "orders:eve: billing:eve: ledger:eve:");

    // what a stranger sends to billing directly
    let for_billing = billing.test_token("ada");
    for (what, req) in [
        ("the token of another app", RawRequest::get("/who").bearer(&token)),
        ("a user in the header", RawRequest::get("/who").header(USER_TOKEN_HEADER, &for_billing)),
        ("a user in the header, next to a good token", RawRequest::get("/who").header(USER_TOKEN_HEADER, &for_billing).bearer(&for_billing)),
        ("a user without a token", RawRequest::get("/who").header(USER_TOKEN_HEADER, "ada")),
    ] {
        assert_eq!(who(&billing, req).await.0, 401, "{what}");
    }

    let log = lines.lock().unwrap().clone();
    assert!(log.contains("isn't private") && log.contains("it is for another audience"), "{log}");
    assert!(log.to_ascii_lowercase().contains(USER_TOKEN_HEADER), "the payloads are in the log");
    // the head that all tokens of test users have
    let head = token.split('.').next().unwrap();
    assert!(!log.contains(head), "a token is in the log");
}

#[tokio::test]
async fn an_expired_token_gets_no_further() {
    let billing = LocalRuntime::builder(app("billing", None)).in_memory().manual_clock(start()).build().unwrap();
    let orders = LocalRuntime::builder(app("orders", Some("billing"))).in_memory().manual_clock(start()).called_app("billing", billing.clone()).build().unwrap();
    let req = || RawRequest::get("/who").bearer(&orders.test_token("ada"));
    let old = req();
    assert_eq!(who(&orders, req()).await.0, 200);
    // the exchanged token lasts as long as the user's. Billing refuses it, if its clock is ahead
    billing.advance(Duration::from_secs(3600 + 61));
    assert_eq!(who(&orders, old.clone()).await.0, 401);
    // orders still accepts it for a minute, but doesn't exchange it any more
    orders.advance(Duration::from_secs(3600 + 30));
    let (status, text) = who(&orders, old.clone()).await;
    assert!(status == 412 && text.contains("sign in again"), "{status} {text}");
    orders.advance(Duration::from_secs(31));
    assert_eq!(who(&orders, old).await.0, 401);
}

async fn serve(rt: &LocalRuntime) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    url
}

/// As with `rondine start` in two terminals.
#[tokio::test]
async fn over_http() {
    let billing = LocalRuntime::builder(app("billing", None)).in_memory().build().unwrap();
    let url = serve(&billing).await;
    let orders = LocalRuntime::builder(app("orders", Some("billing"))).in_memory().var(rondine::calls::CALLS_VAR, json!({ "billing": url }).to_string()).build().unwrap();
    assert_eq!(who(&orders, RawRequest::get("/who").bearer(&orders.test_token("ada"))).await, (200, "orders:ada: billing:ada:".into()));
    // somebody who is not an app, with a good token
    let token = billing.test_token("ada");
    let ctx = orders.ctx();
    for proof in [None, Some("x"), Some(&token[..])] {
        let req = ctx.fetch(Method::GET, format!("{url}/who")).header(USER_TOKEN_HEADER, &token);
        let req = proof.into_iter().fold(req, |r, p| r.header("rondine-local-app", p));
        assert_eq!(req.await.unwrap().status.as_u16(), 401, "{proof:?}");
    }
}
