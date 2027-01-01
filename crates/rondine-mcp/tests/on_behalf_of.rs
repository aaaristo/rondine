//! Calls to an MCP server on behalf of a user. The server is an app of its own, which checks the tokens as any other does.

use rondine::app::EndpointDef;
use rondine::fetch::FetchResponse;
use rondine::http::{FromRequest, IntoResponse};
use rondine::prelude::*;
use rondine::sign_in::TakesUser;
use rondine::ErrorKind;
use rondine_local::LocalRuntime;
use rondine_mcp::prelude::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const CRM: McpServer = McpServer::new("crm", "https://crm.example/mcp").key("CRM_KEY");
const KEY: &str = "the-key-of-the-app";

/// What the server saw: who asked for what, and with which token.
#[derive(Default)]
struct Seen {
    asked: Vec<String>,
    tokens: Vec<String>,
    /// Refuses the next requests with this.
    refuse: Vec<u16>,
    /// What it says about keeping its list.
    scope: Option<&'static str>,
    /// Speaks an older version of the protocol.
    older: bool,
}
type Shared = Arc<Mutex<Seen>>;

/// An endpoint that takes a `User`.
fn endpoint<F, Fut>(path: &'static str, name: &'static str, f: F) -> EndpointDef
where
    F: Fn(Ctx, User, Value) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = RawResponse> + Send + 'static,
{
    let mut e = EndpointDef::new(Method::POST, path, name, move |ctx: Ctx, req: RawRequest| {
        let user = User::from_request(&req, &ctx).expect("the router has checked it");
        Box::pin(f(ctx, user, serde_json::from_slice(&req.body).unwrap_or_default()))
    });
    e.user = TakesUser::Required;
    e
}

/// The tools are others for each user.
fn server(seen: Shared) -> App {
    App::new("crm").endpoint(endpoint("/mcp", "mcp", move |_, user, m| {
        let mut s = seen.lock().unwrap();
        let method = m["method"].as_str().unwrap_or_default();
        s.asked.push(format!("{} {method}", user.id()));
        let mut result = match method {
            "tools/list" => json!({ "tools": [{ "name": format!("of_{}", user.id()), "inputSchema": { "type": "object" } }], "ttlMs": 600_000 }),
            _ => json!({ "content": [{ "type": "text", "text": format!("hello {}, you sent {}", user.id(), s.tokens.last().unwrap()) }] }),
        };
        if method == "initialize" {
            result = json!({ "protocolVersion": "2025-11-25", "capabilities": {} });
        }
        if !s.older {
            result["resultType"] = "complete".into();
        }
        if let Some(scope) = s.scope {
            result["cacheScope"] = scope.into();
        }
        let res = RawResponse::json(StatusCode::OK, &json!({ "jsonrpc": "2.0", "id": m["id"], "result": result }));
        async move { res }
    }))
}

struct Test {
    app: LocalRuntime,
    seen: Shared,
    log: Arc<Mutex<String>>,
}

impl Test {
    fn new() -> Self {
        let (seen, log) = (Shared::default(), Arc::new(Mutex::new(String::new())));
        let start = Timestamp::from_millis(1_800_000_000_000);
        let crm = LocalRuntime::builder(server(seen.clone())).in_memory().manual_clock(start).build().unwrap();
        let (requests, lines) = (seen.clone(), log.clone());
        let call = endpoint("/call", "call", |ctx, user, input| async move {
            let server = match input["added"].as_bool() {
                Some(true) => Server::from(AddedServer::new("acme", "crm", "https://crm.example/mcp")),
                _ => Server::from(CRM),
            };
            let (tool, crm) = (format!("of_{}", user.id()), ctx.mcp(server.clone()).on_behalf_of(&user));
            let done = async {
                if input["toolbox"] == true {
                    let tools = ctx.toolbox([server.on_behalf_of(&user)]).await?;
                    return Ok(tools.definitions().iter().map(|t| t.name.clone()).collect::<Vec<_>>().join(" "));
                }
                crm.call(input["tool"].as_str().unwrap_or(&tool), json!({})).await.map(|a| a.text())
            };
            match done.await {
                Ok(text) => RawResponse::text(StatusCode::OK, text),
                // tests see all of it
                Err(e) => RawResponse::text(rondine::http::ApiError::from(Error::new(e.kind(), "")).into_response().status, e.to_string()),
            }
        });
        let app = LocalRuntime::builder(App::new("helper").mcp([CRM]).endpoint(call))
            .in_memory()
            .manual_clock(start)
            .secret("CRM_KEY", KEY)
            // what is sent is logged too, and still no token is there
            .var("RONDINE_LOG_PAYLOADS_UNTIL", "2027-01-16T00:00:00Z")
            .on_log(move |l| lines.lock().unwrap().push_str(&l.json().to_string()))
            .fetch_handler(move |req| {
                let (crm, seen) = (crm.clone(), requests.clone());
                async move {
                    assert_eq!(req.url, "https://crm.example/mcp");
                    let token = req.headers["authorization"].to_str().unwrap().trim_start_matches("Bearer ").to_owned();
                    let refuse = {
                        let mut s = seen.lock().unwrap();
                        s.tokens.push(token);
                        if s.refuse.is_empty() { None } else { Some(s.refuse.remove(0)) }
                    };
                    if let Some(status) = refuse {
                        return Ok(FetchResponse { status: StatusCode::from_u16(status).unwrap(), headers: HeaderMap::new(), body: Bytes::new() });
                    }
                    let mut raw = RawRequest::post("/mcp").with_body(req.body);
                    raw.headers = req.headers;
                    let res = crm.call(raw).await;
                    Ok(FetchResponse { status: res.status, body: Bytes::copy_from_slice(res.body_bytes()), headers: res.headers })
                }
            })
            .build()
            .unwrap();
        Test { app, seen, log }
    }

    async fn call(&self, user: &str, input: Value) -> (u16, String) {
        self.call_with(&self.app.test_token(user), input).await
    }
    async fn call_with(&self, token: &str, input: Value) -> (u16, String) {
        let res = self.app.call(RawRequest::post("/call").bearer(token).json(&input)).await;
        (res.status.as_u16(), res.body_text())
    }
    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut self.seen.lock().unwrap().asked)
    }
    fn tokens(&self) -> Vec<String> {
        std::mem::take(&mut self.seen.lock().unwrap().tokens)
    }
    fn refuse(&self, with: &[u16]) {
        self.seen.lock().unwrap().refuse = with.to_vec();
    }
}

#[tokio::test]
async fn the_server_knows_the_user() {
    let t = Test::new();
    // the server repeats the token, and it is taken out
    assert_eq!(t.call("ada", json!({})).await, (200, "hello ada, you sent (hidden)".into()));
    assert_eq!(t.asked(), ["ada tools/list", "ada tools/call"]);
    let tokens = t.tokens();
    assert_eq!(tokens[0], tokens[1], "one exchange is enough");
    assert!(tokens[0] != t.app.test_token("ada") && tokens[0] != KEY, "neither the user's own token nor the app's key is sent");

    // each user has a list of tools
    assert_eq!(t.call("eve", json!({})).await.0, 200);
    assert_eq!(t.asked(), ["eve tools/list", "eve tools/call"]);
    assert_ne!(t.tokens()[0], tokens[0]);
    let (status, text) = t.call("eve", json!({ "tool": "of_ada" })).await;
    assert!(status == 404 && text.contains("no such tool"), "{status} {text}");
    t.asked();
    assert_eq!(t.call("ada", json!({ "toolbox": true })).await, (200, "crm__of_ada".into()));
    assert!(t.asked().is_empty(), "kept for ada, whatever eve asked");

    let log = t.log.lock().unwrap().clone();
    assert!(log.contains("you sent (hidden)") && log.contains("https://crm.example/mcp") && !log.contains(KEY));
    // the head that all tokens of test users have
    assert!(!log.contains(tokens[0].split('.').next().unwrap()), "a token is in the log");
}

#[tokio::test]
async fn a_list_that_is_the_same_for_all() {
    let t = Test::new();
    t.seen.lock().unwrap().scope = Some("public");
    t.call("ada", json!({ "toolbox": true })).await;
    assert_eq!(t.call("eve", json!({ "toolbox": true })).await.1, "crm__of_ada");
    assert_eq!(t.asked(), ["ada tools/list"]);
    // but the app itself, with its key, has its own
    assert_eq!(t.app.ctx().mcp(CRM).tools().await.unwrap_err().kind(), ErrorKind::Internal);
}

#[tokio::test]
async fn a_token_that_the_server_refuses() {
    let t = Test::new();
    let ada = t.app.test_token("ada");
    t.call_with(&ada, json!({})).await;
    let first = t.tokens().remove(0);
    t.app.advance(Duration::from_secs(5));
    // revoked: one new exchange
    t.refuse(&[401]);
    assert_eq!(t.call_with(&ada, json!({})).await.0, 200);
    let tokens = t.tokens();
    assert!(tokens.len() == 2 && tokens[0] == first && tokens[1] != first, "another token the second time");
    // and only one
    t.asked();
    t.refuse(&[401, 401]);
    let (status, text) = t.call("ada", json!({})).await;
    assert!(status == 500 && text.contains("doesn't accept the user's token"), "{status} {text}");
    assert_eq!((t.tokens().len(), t.asked().len()), (2, 0));
    // a user who may not do that
    t.refuse(&[403]);
    let (status, text) = t.call("ada", json!({})).await;
    assert!(status == 412 && text.contains("doesn't allow this user"), "{status} {text}");
    assert_eq!(t.tokens().len(), 1);
}

#[tokio::test]
async fn an_older_server_that_refuses_the_token() {
    let t = Test::new();
    t.seen.lock().unwrap().older = true;
    let ada = t.app.test_token("ada");
    assert_eq!(t.call_with(&ada, json!({})).await.0, 200);
    t.tokens();
    // the list is kept, so this is the start of a session
    t.refuse(&[401; 6]);
    let (status, text) = t.call_with(&ada, json!({})).await;
    assert!(status == 500 && text.contains("doesn't accept the user's token"), "{status} {text}");
    assert_eq!(t.tokens().len(), 2, "one new exchange, and not another for a new list");
}

#[tokio::test]
async fn what_is_refused_before_anything_is_sent() {
    let t = Test::new();
    let (status, text) = t.call("ada", json!({ "added": true })).await;
    assert!(status == 500 && text.contains("was added while the app runs"), "{status} {text}");
    // the user's token has nearly expired: accepted for a minute, but not exchanged any more
    let old = RawRequest::post("/call").bearer(&t.app.test_token("ada")).json(&json!({}));
    t.app.advance(Duration::from_secs(3600 + 30));
    let res = t.app.call(old).await;
    assert!(res.status.as_u16() == 412 && res.body_text().contains("sign in again"), "{}", res.body_text());
    assert!(t.tokens().is_empty());
    // no user at all
    assert_eq!(t.app.call(RawRequest::post("/call").json(&json!({}))).await.status.as_u16(), 401);
}
