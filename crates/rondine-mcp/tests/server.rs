//! An app as an MCP server: what clients see, what is refused, and the crate's own client against it.
#![cfg(feature = "server")]

use rondine::app::EndpointDef;
use rondine::fetch::FetchResponse;
use rondine::http::FromRequest;
use rondine::prelude::*;
use rondine::sign_in::TakesUser;
use rondine_local::{LocalBuilder, LocalRuntime};
use rondine_mcp::prelude::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct NewTicket {
    /// One line that says what is wrong.
    title: String,
    /// The most urgent is 1.
    priority: Option<u8>,
    due_at: Option<Timestamp>,
    kind: Option<Kind>,
}
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Bug,
    Question,
}

/// Creates a ticket.
///
/// Ask for the title first.
#[endpoint(POST "/projects/{project}/tickets", timeout = 30, mcp(name = "tickets.create", title = "Create a ticket", destructive = false, inputs(project = "The project's short name")))]
async fn create_ticket(user: User, Path(project): Path<String>, Json(t): Json<NewTicket>) -> ApiResult<Json<Value>> {
    if t.title.is_empty() {
        return Err(ApiError::bad_request("the title is empty"));
    }
    Ok(Json(json!({ "project": project, "title": t.title, "by": user.id(), "priority": t.priority, "due": t.due_at, "kind": t.kind.map(|k| format!("{k:?}")) })))
}

#[derive(Deserialize, JsonSchema)]
struct Find {
    text: Option<String>,
    limit: Option<u32>,
}

const ABOUT_FIND: &str = "Finds tickets by words.";

/// This comment isn't used.
#[endpoint(GET "/tickets", mcp(description = ABOUT_FIND, open_world = false, inputs(text = "Words to look for")))]
async fn find_tickets(_user: User, Query(f): Query<Find>) -> Json<Value> {
    Json(json!([f.text, f.limit]))
}

/// Reads one ticket.
#[endpoint(GET "/tickets/{id}", mcp)]
async fn get_ticket(_user: User, Path(id): Path<String>, req: RawRequest) -> String {
    format!("ticket {id} at {}", req.path)
}

/// Not a tool.
#[endpoint(GET "/tickets/export")]
async fn export(_user: User) -> String {
    "everything".into()
}

/// Does what it is told.
#[endpoint(DELETE "/odd/{how}", timeout = 1, mcp(name = "odd", read_only = false))]
async fn odd(ctx: Ctx, _user: User, Path(how): Path<String>) -> ApiResult<RawResponse> {
    Ok(match how.as_str() {
        "nothing" => RawResponse::new(StatusCode::NO_CONTENT),
        "image" => RawResponse::new(StatusCode::OK).with_header("content-type", "image/png").with_body(vec![137, 80, 255]),
        "file" => RawResponse::new(StatusCode::OK).with_header("content-type", "application/zip").with_body(vec![137, 80, 255]),
        "large" => RawResponse::text(StatusCode::OK, "x".repeat(1024 * 1024 + 1)),
        "breaks" => return Err(Error::internal("the password is 1234").into()),
        "forbidden" => return Err(ApiError::forbidden("only for admins")),
        "slow" => {
            ctx.sleep(Duration::from_secs(600)).await;
            RawResponse::text(StatusCode::OK, "late")
        }
        other => RawResponse::text(StatusCode::OK, other),
    })
}

fn desk() -> App {
    App::new("desk")
        // the one that isn't a tool comes first, and would win for the path /tickets/export
        .endpoints(endpoints![export, create_ticket, find_tickets, get_ticket, odd])
        .mcp_server(McpEndpoint::new("/mcp").title("Acme Desk").instructions("Find a ticket before you create one.").version("3.1"))
}

fn start() -> Timestamp {
    Timestamp::from_millis(1_800_000_000_000)
}

fn runtime(change: impl FnOnce(LocalBuilder) -> LocalBuilder) -> LocalRuntime {
    change(LocalRuntime::builder(desk()).in_memory().manual_clock(start())).build().unwrap()
}

/// A request in the new version.
fn new(method: &str, mut params: Value) -> RawRequest {
    params["_meta"] = json!({ "io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {} });
    let req = RawRequest::post("/mcp").header("host", "desk.example").header("mcp-protocol-version", "2026-07-28").header("mcp-method", method);
    let req = params["name"].as_str().into_iter().fold(req, |r, n| r.header("mcp-name", n));
    req.json(&json!({ "jsonrpc": "2.0", "id": 7, "method": method, "params": params }))
}
/// One in an older version.
fn old(method: &str, params: Value) -> RawRequest {
    RawRequest::post("/mcp").header("mcp-protocol-version", "2025-06-18").json(&json!({ "jsonrpc": "2.0", "id": "a", "method": method, "params": params }))
}

async fn send(rt: &LocalRuntime, req: RawRequest) -> (u16, Value) {
    let res = rt.call(req.bearer(&rt.test_token("ada"))).await;
    (res.status.as_u16(), serde_json::from_slice(res.body_bytes()).unwrap_or_default())
}
async fn call(rt: &LocalRuntime, tool: &str, input: Value) -> Value {
    let (status, v) = send(rt, new("tools/call", json!({ "name": tool, "arguments": input }))).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["result"]["resultType"], "complete", "{v}");
    v["result"].clone()
}

#[tokio::test]
async fn the_list() {
    let rt = runtime(|b| b);
    let (status, v) = send(&rt, new("tools/list", json!({}))).await;
    assert_eq!((status, &v["id"], &v["result"]["cacheScope"], &v["result"]["ttlMs"]), (200, &json!(7), &json!("public"), &json!(300_000)));
    let tools = v["result"]["tools"].as_array().unwrap().clone();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["tickets.create", "find_tickets", "get_ticket", "odd"], "only those with `mcp`");

    let create = &tools[0];
    assert_eq!(create["title"], "Create a ticket");
    assert_eq!(create["description"], "Creates a ticket.\n\nAsk for the title first.");
    assert_eq!(create["annotations"], json!({ "title": "Create a ticket", "destructiveHint": false }), "what isn't known isn't said");
    let input = &create["inputSchema"];
    assert_eq!((&input["type"], &input["required"], &input["additionalProperties"]), (&json!("object"), &json!(["project", "title"]), &json!(false)));
    let of = |name: &str| input["properties"][name].clone();
    assert_eq!(of("project"), json!({ "type": "string", "description": "The project's short name" }));
    assert_eq!(of("title")["description"], "One line that says what is wrong.");
    assert!(of("dueAt")["description"].as_str().unwrap().starts_with("Milliseconds"), "the names that serde uses: {input}");
    // a reference has its definition
    assert!(input.to_string().contains("#/$defs/Kind") && input["$defs"]["Kind"]["enum"] == json!(["bug", "question"]), "{input}");

    assert_eq!(tools[1]["description"], "Finds tickets by words.");
    assert_eq!(tools[1]["annotations"], json!({ "readOnlyHint": true, "openWorldHint": false }));
    assert_eq!(tools[1]["inputSchema"]["properties"]["text"]["description"], "Words to look for");
    assert_eq!(tools[2]["annotations"], json!({ "readOnlyHint": true }));
    assert_eq!(tools[3]["annotations"], json!({ "readOnlyHint": false, "idempotentHint": true }));
}

#[tokio::test]
async fn calls() {
    let rt = runtime(|b| b);
    let made = call(&rt, "tickets.create", json!({ "project": "a/b c", "title": "Printer", "priority": 1, "dueAt": 5, "kind": "bug" })).await;
    let want = json!({ "project": "a/b c", "title": "Printer", "by": "ada", "priority": 1, "due": 5, "kind": "Bug" });
    assert_eq!((&made["structuredContent"], &made["isError"]), (&want, &json!(false)));
    assert_eq!(serde_json::from_str::<Value>(made["content"][0]["text"].as_str().unwrap()).unwrap(), want);
    // the query string; an array is only text, for older clients
    let found = call(&rt, "find_tickets", json!({ "text": "a&b=c d", "limit": 5 })).await;
    assert_eq!((found["content"][0]["text"].as_str(), &found["structuredContent"]), (Some("[\"a&b=c d\",5]"), &Value::Null));
    assert_eq!(call(&rt, "find_tickets", json!({ "text": null })).await["content"][0]["text"], "[null,null]");

    // the path of this call is that of an endpoint that is no tool
    assert_eq!(call(&rt, "get_ticket", json!({ "id": "export" })).await["content"][0]["text"], "ticket export at /tickets/export");
    assert_eq!(call(&rt, "get_ticket", json!({ "id": "../x?y" })).await["content"][0]["text"], "ticket ../x?y at /tickets/..%2Fx%3Fy");

    for (tool, input, why) in [
        ("tickets.create", json!({ "project": "p", "title": "" }), "HTTP 400: the title is empty"),
        ("tickets.create", json!({ "project": "p" }), "missing field `title`"),
        ("tickets.create", json!({ "title": "x" }), "the input `project` is missing"),
        ("tickets.create", json!({ "project": "p", "title": "x", "color": "red" }), "there is no input `color`"),
        ("find_tickets", json!({ "limit": [1] }), "must be text, a number"),
        ("get_ticket", json!({ "id": "" }), "is empty"),
        ("odd", json!({ "how": "forbidden" }), "HTTP 403: only for admins"),
        ("odd", json!({ "how": "large" }), "larger than 1 MB"),
        ("odd", json!({ "how": "file" }), "a file of 3 bytes"),
    ] {
        let r = call(&rt, tool, input).await;
        assert!(r["isError"] == true && r["content"][0]["text"].as_str().unwrap().contains(why), "{why}: {r}");
    }
    assert_eq!(call(&rt, "odd", json!({ "how": "nothing" })).await["content"][0]["text"], "done");
    assert_eq!(call(&rt, "odd", json!({ "how": "image" })).await["content"][0], json!({ "type": "image", "mimeType": "image/png", "data": "iVD/" }));
}

#[tokio::test]
async fn a_tool_that_breaks() {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let log = lines.clone();
    let rt = runtime(|b| b.on_log(move |l| log.lock().unwrap().push(serde_json::from_str::<Value>(&l.json()).unwrap())));
    let r = call(&rt, "odd", json!({ "how": "breaks" })).await;
    assert!(r["isError"] == true && !r.to_string().contains("1234"), "{r}");
    let lines = lines.lock().unwrap();
    assert!(lines.iter().any(|l| l["level"] == "error" && l["error"] == "the password is 1234"), "the log has the reason: {lines:?}");
    assert!(lines.iter().any(|l| l["tool"] == "odd" && l["status"] == 500), "{lines:?}");
}

#[tokio::test]
async fn a_tool_that_takes_too_long() {
    let rt = runtime(|b| b);
    let r = call(&rt, "odd", json!({ "how": "slow" })).await;
    assert!(r["isError"] == true && r["content"][0]["text"].as_str().unwrap().contains("longer than 1 s"), "its own limit, not that of the slowest tool: {r}");
}

#[tokio::test]
async fn who_may_use_it() {
    let other = LocalRuntime::builder(App::new("billing")).in_memory().manual_clock(start()).build().unwrap();
    let rt = runtime(|b| b);
    let good = rt.test_token("ada");
    let request = || new("tools/list", json!({}));
    let forged = format!("{}x", &good[..good.len() - 1]);
    for (what, req) in [
        ("no token", request()),
        ("a token for another app", request().bearer(&other.test_token("ada"))),
        ("a forged one", request().bearer(&forged)),
        ("a user without a token", request().header("rondine-user-token", "ada")),
        ("a good token that nobody checked the sender of", request().header("rondine-user-token", &good)),
    ] {
        let res = rt.call(req).await;
        let how = res.header_str("www-authenticate").unwrap_or_default();
        assert_eq!(res.status.as_u16(), 401, "{what}");
        assert!(how.starts_with("Bearer ") && how.contains("resource_metadata=\"https://desk.example/.well-known/oauth-protected-resource/mcp\""), "{what}: {how}");
    }
    // expired
    let old = request().bearer(&good);
    rt.advance(Duration::from_secs(3600 + 61));
    let res = rt.call(old).await;
    assert!(res.status.as_u16() == 401 && res.header_str("www-authenticate").unwrap().contains("expired"));
}

#[tokio::test]
async fn where_clients_sign_in() {
    let about = |rt: LocalRuntime, host: &'static str| async move {
        let res = rt.call(RawRequest::get("/.well-known/oauth-protected-resource/mcp").header("host", host)).await;
        (res.status.as_u16(), serde_json::from_slice::<Value>(res.body_bytes()).unwrap_or_default())
    };
    let setting = |more: Value| {
        let mut v = json!({ "issuer": "https://id.example", "audience": "desk-api" });
        v.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        runtime(|b| b.var(rondine::sign_in::SIGN_IN_VAR, v.to_string()))
    };
    let want = json!({ "resource": "https://desk.example/mcp", "authorization_servers": ["https://id.example"], "bearer_methods_supported": ["header"], "resource_name": "Acme Desk" });
    assert_eq!(about(setting(json!({})), "desk.example").await, (200, want));
    assert_eq!(about(setting(json!({})), "localhost:3000").await.1["resource"], "http://localhost:3000/mcp");
    for wrong in ["a\"b", "a/b", ""] {
        assert_eq!(about(setting(json!({})), wrong).await.0, 400, "{wrong}");
    }
    let rt = setting(json!({ "scopes": ["openid", "api://desk/access"], "address": "https://desk.acme.com" }));
    let res = rt.call(new("tools/list", json!({}))).await;
    assert_eq!(res.header_str("www-authenticate"), Some("Bearer resource_metadata=\"https://desk.acme.com/.well-known/oauth-protected-resource/mcp\", scope=\"openid api://desk/access\""));
    let (_, m) = about(rt, "internal.example").await;
    assert_eq!((&m["resource"], &m["scopes_supported"]), (&json!("https://desk.acme.com/mcp"), &json!(["openid", "api://desk/access"])));
}

#[tokio::test]
async fn websites() {
    let rt = runtime(|b| b.var(rondine::cors::ALLOWED_ORIGINS_VAR, "https://app.example"));
    for (origin, status) in [("https://app.example", 200), ("https://evil.example", 403), ("http://localhost:3000", 403), ("null", 403)] {
        assert_eq!(send(&rt, new("tools/list", json!({})).header("origin", origin)).await.0, status, "{origin}");
    }
    // nobody gets a wrong idea from the files of a web app
    for method in [Method::GET, Method::DELETE] {
        let res = rt.call(RawRequest::new(method, "/mcp")).await;
        assert_eq!((res.status.as_u16(), res.header_str("allow")), (405, Some("POST")));
    }
}

#[tokio::test]
async fn the_new_version() {
    let rt = runtime(|b| b);
    let (_, v) = send(&rt, new("server/discover", json!({}))).await;
    let r = &v["result"];
    assert_eq!((&r["supportedVersions"][0], &r["capabilities"], &r["instructions"]), (&json!("2026-07-28"), &json!({ "tools": {} }), &json!("Find a ticket before you create one.")));
    assert_eq!(r["_meta"]["io.modelcontextprotocol/serverInfo"], json!({ "name": "desk", "version": "3.1", "title": "Acme Desk" }));

    let without = |name: &str| {
        let mut req = new("tools/call", json!({ "name": "get_ticket", "arguments": { "id": "1" } }));
        req.headers.remove(name);
        req
    };
    let request = || new("tools/list", json!({}));
    let meta = |v: Value| RawRequest::post("/mcp").header("mcp-protocol-version", "2026-07-28").header("mcp-method", "tools/list").json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": { "_meta": v } }));
    for (what, req, status, code) in [
        ("no version", without("mcp-protocol-version"), 400, -32020),
        ("another version", request().header("mcp-protocol-version", "2025-11-25"), 400, -32020),
        ("no method", without("mcp-method"), 400, -32020),
        ("another method", request().header("mcp-method", "tools/call"), 400, -32020),
        ("no name", without("mcp-name"), 400, -32020),
        ("another name", without("mcp-name").header("mcp-name", "odd"), 400, -32020),
        ("nothing in `_meta`", meta(json!({})), 400, -32602),
        ("no capabilities", meta(json!({ "io.modelcontextprotocol/protocolVersion": "2026-07-28" })), 400, -32602),
        ("an unknown method", new("resources/list", json!({})), 404, -32601),
        ("one that is gone", new("ping", json!({})), 404, -32601),
        ("an unknown tool", new("tools/call", json!({ "name": "export" })), 200, -32602),
        ("no object", new("tools/call", json!({ "name": "odd", "arguments": [1] })), 200, -32602),
        ("no JSON", request().with_body("{"), 400, -32700),
        ("several", request().json(&json!([{ "jsonrpc": "2.0", "id": 1, "method": "ping" }])), 400, -32600),
        ("an ID that is null", request().json(&json!({ "jsonrpc": "2.0", "id": null, "method": "tools/list" })), 400, -32600),
        ("an answer", request().json(&json!({ "jsonrpc": "2.0", "id": 1, "result": {} })), 400, -32600),
    ] {
        let (got, v) = send(&rt, req).await;
        assert_eq!((got, v["error"]["code"].as_i64()), (status, Some(code)), "{what}: {v}");
    }
    let (status, v) = send(&rt, old("tools/list", json!({})).header("mcp-protocol-version", "1900-01-01")).await;
    assert_eq!((status, &v["error"]["code"], &v["error"]["data"]["supported"]), (400, &json!(-32022), &json!(["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26"])));
    // the name may be encoded
    let (_, v) = send(&rt, without("mcp-name").header("mcp-name", "=?base64?Z2V0X3RpY2tldA==?=")).await;
    assert_eq!(v["result"]["isError"], false, "{v}");
}

#[tokio::test]
async fn older_versions() {
    let rt = runtime(|b| b);
    for (asked, got) in [("2025-06-18", "2025-06-18"), ("2025-03-26", "2025-03-26"), ("2024-11-05", "2025-11-25")] {
        let hello = RawRequest::post("/mcp").json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": { "protocolVersion": asked, "capabilities": {} } }));
        let res = rt.call(hello.bearer(&rt.test_token("ada"))).await;
        assert!(res.header_str("mcp-session-id").is_none());
        let v: Value = res.body_json().unwrap();
        assert_eq!((&v["result"]["protocolVersion"], &v["result"]["serverInfo"]["name"]), (&json!(got), &json!("desk")));
    }
    let ready = old("x", json!({})).json(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }));
    assert_eq!(send(&rt, ready).await, (202, Value::Null));
    assert_eq!(send(&rt, old("ping", json!({}))).await, (200, json!({ "jsonrpc": "2.0", "id": "a", "result": {} })));
    let (_, v) = send(&rt, old("tools/list", json!({}))).await;
    assert!(v["result"]["tools"].as_array().unwrap().len() == 4 && v["result"]["resultType"].is_null() && v["result"]["ttlMs"].is_null());
    let (_, v) = send(&rt, old("tools/call", json!({ "name": "get_ticket", "arguments": { "id": "1" } }))).await;
    assert_eq!(v["result"]["content"][0]["text"], "ticket 1 at /tickets/1");
    assert_eq!(send(&rt, old("resources/list", json!({}))).await.1["error"]["code"], -32601);
}

/// Types of the core as inputs.
#[endpoint(GET "/pages", mcp)]
async fn pages(_user: User, Query(p): Query<PageParams>) -> Json<Value> {
    Json(json!([p.limit, p.cursor]))
}

#[derive(Deserialize, JsonSchema)]
#[allow(dead_code)]
struct Files {
    file: rondine::blob::BlobRef,
    loose: Loose,
    strict: Option<Strict>,
}
#[derive(Deserialize, JsonSchema)]
#[allow(dead_code)]
struct Loose {
    a: u8,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct Strict {
    a: u8,
}
/// Takes files.
#[endpoint(POST "/files", mcp)]
async fn files(_user: User, Json(_f): Json<Files>) -> &'static str {
    "ok"
}

/// Text that is six times as long in JSON.
#[endpoint(GET "/control", mcp)]
async fn control(_user: User) -> String {
    "\u{1}".repeat(1024 * 1024)
}

#[piece(timeout = 20)]
async fn nap(ctx: Ctx, ms: u64) -> Result<u64> {
    ctx.sleep(Duration::from_millis(ms)).await;
    Ok(ms)
}
/// Starts pieces, and has time to say what is done.
#[endpoint(GET "/naps", timeout = 2, mcp)]
async fn naps(ctx: Ctx, _user: User) -> String {
    ctx.fan_out(nap, [10, 15_000]).await.iter().map(|r| if r.is_ok() { "done " } else { "late " }).collect()
}

#[tokio::test]
async fn inputs_answers_and_time() {
    let app = App::new("desk").piece(nap).endpoints(endpoints![pages, files, control, naps, create_ticket]).mcp_server("/mcp");
    let rt = LocalRuntime::builder(app).in_memory().build().unwrap();
    let (_, v) = send(&rt, new("tools/list", json!({}))).await;
    let page = &v["result"]["tools"][0]["inputSchema"];
    assert!(page["properties"]["cursor"].is_object() && page["required"].is_null(), "{page}");
    assert_eq!(v["result"]["tools"][1]["inputSchema"]["$defs"]["Strict"]["additionalProperties"], false);
    assert_eq!(call(&rt, "pages", json!({ "limit": 5 })).await["content"][0]["text"], "[5,null]");

    // inside of an input, the endpoint's own type decides
    let input = |strict: Value| json!({ "file": { "bucket": "b", "key": "k" }, "loose": { "a": 1, "zzz": 2 }, "strict": strict });
    assert_eq!(call(&rt, "files", input(json!({ "a": 1 }))).await["isError"], false);
    let r = call(&rt, "files", input(json!({ "a": 1, "zzz": 2 }))).await;
    assert!(r["isError"] == true && r["content"][0]["text"].as_str().unwrap().contains("zzz"), "{r}");

    let r = call(&rt, "control", json!({})).await;
    assert_eq!((&r["isError"], &r["content"][0]["text"]), (&json!(true), &json!("the answer is too large")));
    // its own 2 s, and not the 30 of another tool
    assert_eq!(call(&rt, "naps", json!({})).await["content"][0]["text"], "done late ");
}

const DESK: McpServer = McpServer::new("desk", "https://desk.example/mcp");

/// Another Rondine app uses the tools for its user, with the client of this crate.
#[tokio::test]
async fn our_own_client_for_a_user() {
    let server = runtime(|b| b);
    let mut ask = EndpointDef::new(Method::POST, "/ask", "ask", |ctx: Ctx, req: RawRequest| {
        Box::pin(async move {
            let desk = ctx.mcp(DESK).on_behalf_of(&User::from_request(&req, &ctx).unwrap());
            let tools = desk.tools().await.unwrap();
            let made = desk.call("tickets.create", json!({ "project": "p", "title": "é" })).await.unwrap();
            let refused = desk.call("odd", json!({ "how": "forbidden" })).await.unwrap();
            RawResponse::json(StatusCode::OK, &json!([tools.len(), tools[0].read_only, tools[1].read_only, made.json::<Value>().unwrap()["by"], refused.failed]))
        })
    });
    ask.user = TakesUser::Required;
    let helper = LocalRuntime::builder(App::new("helper").mcp([DESK]).endpoint(ask))
        .in_memory()
        .manual_clock(start())
        .fetch_handler(move |req| {
            let server = server.clone();
            async move {
                let mut raw = RawRequest::post("/mcp").with_body(req.body);
                raw.headers = req.headers;
                let res = server.call(raw).await;
                Ok(FetchResponse { status: res.status, body: Bytes::copy_from_slice(res.body_bytes()), headers: res.headers })
            }
        })
        .build()
        .unwrap();
    let res = helper.call(RawRequest::post("/ask").bearer(&helper.test_token("eve"))).await;
    assert_eq!(res.body_json::<Value>().unwrap(), json!([4, false, true, "eve", true]));
}

/// No user.
#[endpoint(GET "/open", mcp)]
async fn open() -> &'static str {
    ""
}
/// A list.
#[endpoint(POST "/list", mcp)]
async fn all_of_them(_user: User, Json(_all): Json<Vec<String>>) -> &'static str {
    ""
}
/// The same name.
#[endpoint(POST "/twice/{title}", mcp(read_only = true, destructive = true))]
async fn twice(_user: User, Path(_title): Path<String>, Json(_t): Json<NewTicket>) -> &'static str {
    ""
}
/// Describes nothing.
#[endpoint(GET "/nothing", mcp(name = "twice", inputs(x = "what?")))]
async fn nothing(_user: Option<User>) -> &'static str {
    ""
}

#[test]
fn what_is_wrong_with_an_app() {
    let app = App::new("desk").endpoints(endpoints![open, all_of_them, twice, nothing]).mcp_server("/mcp/");
    let errs = app.validate().unwrap_err().join("\n");
    for part in [
        "endpoint `open` is a tool, so it has to take a `User`", "endpoint `nothing` is a tool, so", "tool `all_of_them`: its JSON body has to be a struct", "two inputs named `title`",
        "both `read_only` and `destructive`", "two tools are named `twice`", "describes `x`, which is no input", "the path of an MCP server",
    ] {
        assert!(errs.contains(part), "{part}: {errs}");
    }
    let errs = App::new("desk").endpoints(endpoints![find_tickets]).validate().unwrap_err().join("\n");
    assert!(errs.contains("has no `.mcp_server("), "{errs}");
    let errs = App::new("desk").endpoints(endpoints![export]).mcp_server("/mcp").validate().unwrap_err().join("\n");
    assert!(errs.contains("has no tools"), "{errs}");
    desk().validate().unwrap();
}
