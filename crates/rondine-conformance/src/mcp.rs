//! Endpoints as tools for MCP clients: the sign-in, where a client learns of it, and what it may call. The protocol has its own
//! tests in `rondine-mcp`.

use super::sign_in::{signed, Instance, WithIssuer, ISSUER, OTHER_AUDIENCE};
use super::{e2s, ensure, Harness, HttpTrace, Outcome, R};
use rondine::http::Body;
use rondine::prelude::*;
use rondine_mcp::prelude::*;
use serde_json::{json, Value};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

pub(super) const PATH: &str = "/rn/mcp";

#[derive(Deserialize, JsonSchema)]
#[schemars(crate = "rondine_mcp::schemars")]
pub(super) struct Note {
    /// What to write.
    text: String,
}

/// Writes a note.
#[endpoint(POST "/rn/notes/{place}", mcp(name = "write_note", title = "Write a note", destructive = false))]
pub(super) async fn rn_note(user: User, Path(place): Path<String>, Json(n): Json<Note>) -> Json<Value> {
    Json(json!({ "place": place, "text": n.text, "by": user.id() }))
}

/// Not a tool, and a client can't get here by way of the other.
#[endpoint(POST "/rn/notes/private")]
pub(super) async fn rn_private_note(_user: User) -> &'static str {
    "private"
}

fn request(method: &str, params: Value) -> RawRequest {
    let version = "2025-11-25";
    RawRequest::post(PATH).header("mcp-protocol-version", version).header("accept", "application/json, text/event-stream").json(&json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }))
}

fn write(place: &str) -> RawRequest {
    request("tools/call", json!({ "name": "write_note", "arguments": { "place": place, "text": "é" } }))
}

pub(super) async fn mcp_server(h: Arc<dyn Harness>) -> R {
    let p = WithIssuer::new(&*h, Some(super::sign_in::setting(ISSUER)));
    let app = Instance::new(&p);
    let now = p.time();
    for (what, token) in [
        ("no token", None),
        ("a token for another app", Some(p.token("1", 1, json!({ "aud": OTHER_AUDIENCE })))),
        ("an expired token", Some(p.token("1", 1, json!({ "exp": now - 90 })))),
        ("a forged token", Some(p.token("1", 9, json!({})))),
    ] {
        let req = token.iter().fold(write("home"), |r, t| r.bearer(t)).header("host", "desk.example.com");
        let res = app.app.handle_http(&app.ctx, req).await;
        let how = res.header_str("www-authenticate").unwrap_or_default();
        ensure!(res.status == StatusCode::UNAUTHORIZED && how.contains("resource_metadata=\"https://"), "{what} got {} with `{how}`", res.status);
    }
    // what `check_http` does from outside, for the adapters whose suite runs without HTTP. There is no `Instant` in a Worker
    let good = p.token("1", 1, json!({}));
    let app = &app;
    let send = |req: RawRequest| async move {
        let mut res = app.app.handle_http(&app.ctx, req.header("host", "desk.example.com")).await;
        let body = std::mem::replace(&mut res.body, Bytes::new().into());
        let chunks = match body {
            Body::Full(b) => vec![(Duration::ZERO, b)],
            Body::Stream(_) => return Err(Error::internal("the answer arrives in pieces")),
        };
        Ok(HttpTrace { status: res.status, headers: res.headers, chunks })
    };
    check(&send, &good, ISSUER).await?;
    Ok(Outcome::Passed)
}

/// From outside. `check_http` calls it, so it runs on every adapter that has HTTP.
pub(super) async fn check<F, Fut>(send: &F, token: &str, issuer: &str) -> std::result::Result<(), String>
where
    F: Fn(RawRequest) -> Fut,
    Fut: Future<Output = Result<HttpTrace>>,
{
    let json_of = |t: &HttpTrace| serde_json::from_slice::<Value>(&t.body()).map_err(|e| format!("not JSON: {e}"));
    // how a client finds the sign-in
    let t = send(write("home")).await.map_err(e2s)?;
    let how = t.headers.get("www-authenticate").and_then(|v| v.to_str().ok()).unwrap_or_default();
    ensure!(t.status == StatusCode::UNAUTHORIZED && how.contains("resource_metadata=\"http"), "without a token: {} with `{how}`", t.status);
    let about = format!("/.well-known/oauth-protected-resource{PATH}");
    ensure!(how.contains(&about), "the 401 names another document: `{how}`");
    let t = send(RawRequest::get(&about)).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::OK, "the document about the sign-in got {}", t.status);
    let m = json_of(&t)?;
    ensure!(m["authorization_servers"] == json!([issuer]) && m["resource"].as_str().is_some_and(|r| r.ends_with(PATH)), "the document about the sign-in is {m}");

    let t = send(request("tools/list", json!({})).bearer(token)).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::OK, "the list got {}", t.status);
    let list = json_of(&t)?;
    let tool = &list["result"]["tools"][0];
    ensure!(list["result"]["tools"].as_array().is_some_and(|l| l.len() == 1) && tool["name"] == "write_note", "the tools are {list}");
    ensure!(tool["description"] == "Writes a note." && tool["annotations"]["destructiveHint"] == false && tool["inputSchema"]["required"] == json!(["place", "text"]), "the tool is {tool}");

    // `private` is the path of another endpoint
    for place in ["home", "a/b ü", "private"] {
        let t = send(write(place).bearer(token)).await.map_err(e2s)?;
        let got = json_of(&t)?;
        ensure!(got["result"]["structuredContent"] == json!({ "place": place, "text": "é", "by": "ada" }), "a call for `{place}` got {}: {got}", t.status);
    }
    let t = send(request("tools/call", json!({ "name": "rn_user" })).bearer(token)).await.map_err(e2s)?;
    ensure!(json_of(&t)?["error"]["code"] == -32602, "an endpoint that is no tool was called");
    let foreign = signed(issuer, "other");
    let t = send(write("home").bearer(&foreign)).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::UNAUTHORIZED, "a token for another app got {}", t.status);
    let t = send(write("home").bearer(token).header("origin", "https://evil.example.com")).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::FORBIDDEN, "another website got {}", t.status);
    let t = send(RawRequest::get(PATH)).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::METHOD_NOT_ALLOWED, "`GET` got {}", t.status);
    Ok(())
}
