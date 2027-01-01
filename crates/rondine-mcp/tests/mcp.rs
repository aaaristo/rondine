//! The client against a fake server that is as strict as the specification, in the new version and the older ones.

use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_local::LocalRuntime;
use rondine_mcp::prelude::*;
use rondine_mcp::{Client, Content, DIRECT_TOOLS, MAX_DESCRIPTION_BYTES, MAX_RESPONSE_BYTES, MAX_TOOLS};
use rondine_models::prelude::*;
use rondine_models::testing::{answers, Say};
use rondine_models::Part;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const DESK: McpServer = McpServer::new("desk", "https://desk.example/mcp").key("DESK_KEY");
const OPEN: McpServer = McpServer::new("open-data", "https://open.example/mcp").timeout(Duration::from_millis(300));
const ASSISTANT: Model = Model::new("assistant", "anthropic:claude-opus-5-6").key("MODEL_KEY");
const KEY: &str = "very-secret-key";

#[derive(Clone, Copy, PartialEq, Debug)]
enum Speaks {
    New,
    /// This version, and whether it wants sessions.
    Older(&'static str, bool),
}

/// What the server does and has seen. Tests change it while it runs.
struct Desk {
    /// More events before the answer.
    flood: String,
    speaks: Speaks,
    events: bool,
    tools: Vec<Value>,
    page: usize,
    ttl: Option<i64>,
    /// Answers the next requests of this method with this instead.
    instead: Vec<(&'static str, u16, Value)>,
    result: Value,
    sessions: Vec<String>,
    seen: Vec<(FetchRequest, Value)>,
}

type Shared = Arc<Mutex<Desk>>;

fn tool(name: &str) -> Value {
    json!({"name": name, "description": format!("Does {name}"), "inputSchema": {"type": "object", "properties": {"id": {"type": "integer"}}}})
}

fn text(t: &str) -> Value {
    json!({"content": [{"type": "text", "text": t}]})
}

impl Desk {
    fn new(speaks: Speaks) -> Shared {
        let ttl = (speaks == Speaks::New).then_some(600_000);
        Arc::new(Mutex::new(Desk { speaks, events: false, tools: vec![tool("get_ticket"), tool("close_ticket")], page: 100, ttl, instead: vec![], result: text("done"), sessions: vec![], seen: vec![], flood: String::new() }))
    }

    /// The methods it was asked for since the last time.
    fn asked(&mut self) -> Vec<String> {
        self.seen.drain(..).map(|(_, m)| m["method"].as_str().unwrap_or("reply").to_owned()).collect()
    }

    fn answer(&mut self, req: FetchRequest) -> FetchResponse {
        let m: Value = serde_json::from_slice(&req.body).unwrap();
        self.seen.push((req.clone(), m.clone()));
        assert!(!req.follow_redirects, "a redirect could take the key along");
        assert_eq!((req.method.as_str(), req.headers["accept"].to_str().unwrap()), ("POST", "application/json, text/event-stream"));
        assert_eq!(m["jsonrpc"], "2.0");
        let (id, method) = (m["id"].clone(), m["method"].as_str().unwrap_or_default());
        let header = |n: &str| req.headers.get(n).map(|v| v.to_str().unwrap().to_owned());
        let send = |status: u16, body: Value| {
            let mut headers = HeaderMap::new();
            headers.insert("content-type", "application/json".parse().unwrap());
            FetchResponse { status: StatusCode::from_u16(status).unwrap(), headers, body: if body.is_null() { Bytes::new() } else { body.to_string().into() } }
        };
        let error = |status, code: i64, why: &str| send(status, json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": why}}));
        if header("authorization") != Some(format!("Bearer {KEY}")) && header("x-crm-auth").as_deref() != Some(KEY) {
            return send(401, Value::Null);
        }
        if let Some(i) = self.instead.iter().position(|(n, ..)| *n == method) {
            let (_, status, mut body) = self.instead.remove(i);
            if body["error"].is_object() || body["result"].is_object() {
                body["id"] = id;
            }
            return send(status, body);
        }
        let mut session = None;
        match self.speaks {
            Speaks::New => {
                let meta = &m["params"]["_meta"];
                if meta["io.modelcontextprotocol/protocolVersion"] != "2026-07-28" || !meta["io.modelcontextprotocol/clientCapabilities"].is_object() {
                    return error(400, -32602, "no _meta");
                }
                if header("mcp-protocol-version").as_deref() != Some("2026-07-28") || header("mcp-method").as_deref() != Some(method) || (method == "tools/call" && header("mcp-name").is_none()) {
                    return error(400, -32020, "headers");
                }
                assert!(header("mcp-session-id").is_none());
            }
            Speaks::Older(version, sessions) => {
                if method == "initialize" {
                    assert!(header("mcp-session-id").is_none());
                    if sessions {
                        self.sessions.push(format!("s{}", self.seen.len()));
                        session = self.sessions.last().cloned();
                    }
                    let mut res = send(200, json!({"jsonrpc": "2.0", "id": id, "result": {"protocolVersion": version, "capabilities": {"tools": {}}, "serverInfo": {"name": "desk", "version": "1"}}}));
                    session.map(|s| res.headers.insert("mcp-session-id", s.parse().unwrap()));
                    return res;
                }
                match header("mcp-session-id") {
                    None if sessions => return error(400, -32000, "Bad Request: No valid session ID provided"),
                    Some(s) if !self.sessions.contains(&s) => return error(404, -32001, "Session not found"),
                    _ => {}
                }
                if sessions {
                    assert_eq!(header("mcp-protocol-version").as_deref(), Some(version));
                }
                if id.is_null() {
                    return send(202, Value::Null);
                }
            }
        }
        let mut result = match method {
            "tools/list" => {
                let from: usize = m["params"]["cursor"].as_str().map_or(0, |c| c.trim_start_matches('p').parse().unwrap_or(1));
                let end = (from + self.page).min(self.tools.len());
                let mut page = json!({"tools": self.tools[from..end]});
                if end < self.tools.len() {
                    // an empty cursor is valid
                    page["nextCursor"] = if end == 1 { "".into() } else { format!("p{end}").into() };
                }
                if let Some(ttl) = self.ttl {
                    page["ttlMs"] = ttl.into();
                    page["cacheScope"] = "private".into();
                }
                page
            }
            "tools/call" => self.result.clone(),
            _ => return error(404, -32601, "Method not found"),
        };
        if self.speaks == Speaks::New && result["resultType"].is_null() {
            result["resultType"] = "complete".into();
        }
        let reply = json!({"jsonrpc": "2.0", "id": id, "result": result});
        if !self.events {
            return send(200, reply);
        }
        let other = json!({"jsonrpc": "2.0", "method": "notifications/progress", "params": {"progress": 1}});
        let mut events = format!(": hello\n\nid: 1\ndata:\n\nevent: message\ndata: {other}\n\n");
        if self.speaks != Speaks::New {
            events += &format!("data: {}\n\ndata: {}\n\n", json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}), json!({"jsonrpc": "2.0", "id": "x", "method": "roots/list"}));
        }
        events += &self.flood;
        events += &format!("event: message\ndata: {reply}\n\n");
        let mut res = send(200, Value::Null);
        res.headers.insert("content-type", "text/event-stream; charset=utf-8".parse().unwrap());
        res.body = events.into();
        res
    }
}

struct Test {
    rt: LocalRuntime,
    desk: Shared,
    log: Arc<Mutex<Vec<String>>>,
}

impl Test {
    fn new(desk: Shared) -> Self {
        Self::with(desk, [])
    }
    /// The model says this.
    fn with<const N: usize>(desk: Shared, say: [Say; N]) -> Self {
        Self::build(desk, say, |b| b)
    }
    fn build<const N: usize>(desk: Shared, say: [Say; N], change: impl FnOnce(rondine_local::LocalBuilder) -> rondine_local::LocalBuilder) -> Self {
        let log = Arc::new(Mutex::new(Vec::new()));
        let (server, model, lines) = (desk.clone(), answers(say), log.clone());
        let app = App::new("helper").models([ASSISTANT]).mcp([DESK, OPEN]).endpoints(endpoints![ask_crm]);
        let rt = change(LocalRuntime::builder(app))
            .secret("DESK_KEY", format!("{KEY}\n"))
            .secret("MODEL_KEY", "m")
            .var("RONDINE_LOG", "debug")
            .manual_clock(Timestamp::from_millis(1_800_000_000_000))
            .on_log(move |l| lines.lock().unwrap().push(l.json()))
            .fetch_handler(move |req| -> rondine::BoxFuture<'static, Result<FetchResponse>> {
                match req.url.as_str() {
                    // the server of a constant, and one that a user added
                    "https://desk.example/mcp" | "https://crm.example/mcp" | SECRET_URL => {
                        let res = server.lock().unwrap().answer(req);
                        Box::pin(async move { Ok(res) })
                    }
                    "https://open.example/mcp" => Box::pin(async move {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        Err(Error::internal("nobody waits for this"))
                    }),
                    _ => model(req),
                }
            })
            .build()
            .unwrap();
        Test { rt, desk, log }
    }
    fn desk(&self) -> Client {
        self.rt.ctx().mcp(DESK)
    }
    fn change(&self, f: impl FnOnce(&mut Desk)) {
        f(&mut self.desk.lock().unwrap());
    }
    fn asked(&self) -> Vec<String> {
        self.desk.lock().unwrap().asked()
    }
    fn log(&self) -> String {
        self.log.lock().unwrap().iter().map(|l| format!("{l}\n")).collect()
    }
}

const EVERY: [Speaks; 5] = [Speaks::New, Speaks::Older("2025-11-25", true), Speaks::Older("2025-06-18", true), Speaks::Older("2025-03-26", false), Speaks::Older("2024-11-05", true)];

#[tokio::test]
async fn every_version_with_and_without_events() {
    for speaks in EVERY {
        for events in [false, true] {
            let t = Test::new(Desk::new(speaks));
            t.change(|d| d.events = events);
            let desk = t.desk();
            let names: Vec<String> = desk.tools().await.unwrap().into_iter().map(|t| t.name).collect();
            assert_eq!(names, ["get_ticket", "close_ticket"], "{speaks:?}");
            assert_eq!(desk.call("get_ticket", json!({"id": 7})).await.unwrap().text(), "done", "{speaks:?}");
            let seen = &t.desk.lock().unwrap().seen;
            let call = seen.iter().map(|(_, m)| m).find(|m| m["method"] == "tools/call").unwrap();
            assert_eq!((&call["params"]["name"], &call["params"]["arguments"]), (&json!("get_ticket"), &json!({"id": 7})));
            let count = |method: &str| seen.iter().filter(|(_, m)| m["method"] == method).count();
            match speaks {
                Speaks::New => assert_eq!(seen.len(), 2, "no handshake"),
                _ => assert_eq!((count("initialize"), count("notifications/initialized"), count("tools/call")), (1, 1, 1)),
            }
            // a ping gets an answer, and other questions a refusal
            let replies: Vec<&Value> = seen.iter().map(|(_, m)| m).filter(|m| m["method"].is_null()).collect();
            if events && speaks != Speaks::New {
                assert!(replies.contains(&&json!({"jsonrpc": "2.0", "id": 1, "result": {}})));
                assert!(replies.iter().any(|r| r["id"] == "x" && r["error"]["code"] == -32601));
            } else {
                assert!(replies.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn a_server_that_names_its_versions() {
    let refusal = |supported: Value| ("tools/list", 400, json!({"jsonrpc": "2.0", "error": {"code": -32022, "message": "no", "data": {"supported": supported}}}));
    let t = Test::new(Desk::new(Speaks::Older("2025-11-25", true)));
    t.change(|d| d.instead.push(refusal(json!(["2025-11-25"]))));
    assert_eq!(t.desk().tools().await.unwrap().len(), 2);
    let t = Test::new(Desk::new(Speaks::New));
    t.change(|d| d.instead.push(refusal(json!(["2099-01-01"]))));
    let e = t.desk().tools().await.unwrap_err();
    assert!(e.kind() == ErrorKind::Internal && e.message().contains("no version"), "{e}");
    assert_eq!(t.asked(), ["tools/list"]);
}

#[tokio::test]
async fn the_list_is_kept() {
    let t = Test::new(Desk::new(Speaks::New));
    t.desk().tools().await.unwrap();
    t.asked();
    // another handler
    t.desk().call("get_ticket", json!({})).await.unwrap();
    assert_eq!(t.asked(), ["tools/call"]);
    t.rt.advance(Duration::from_secs(599));
    t.desk().tools().await.unwrap();
    assert_eq!(t.asked().len(), 0);
    t.rt.advance(Duration::from_secs(2));
    t.desk().tools().await.unwrap();
    assert_eq!(t.asked(), ["tools/list"], "too old");
    t.desk().refresh().await.unwrap();
    assert_eq!(t.asked(), ["tools/list"]);

    // an hour at most, whatever the server says
    t.change(|d| d.ttl = Some(i64::MAX));
    t.desk().refresh().await.unwrap();
    t.rt.advance(Duration::from_secs(3601));
    t.asked();
    // the server doesn't want it to be kept
    t.change(|d| d.ttl = Some(0));
    let desk = t.desk();
    desk.tools().await.unwrap();
    desk.call("get_ticket", json!({})).await.unwrap();
    assert_eq!(t.asked(), ["tools/list", "tools/call"], "one handler asks once");
    t.desk().tools().await.unwrap();
    assert_eq!(t.asked(), ["tools/list"]);
    // but the app does
    let keep = || t.rt.ctx().mcp(DESK.keep_tools(Duration::from_secs(60)));
    keep().tools().await.unwrap();
    keep().tools().await.unwrap();
    assert_eq!(t.asked(), ["tools/list"]);
    // refreshing without keeping deletes what was kept
    t.desk().refresh().await.unwrap();
    t.desk().tools().await.unwrap();
    assert_eq!(t.asked().len(), 2);
}

#[tokio::test]
async fn an_older_server_does_not_say_how_long() {
    let t = Test::new(Desk::new(Speaks::Older("2025-06-18", true)));
    t.desk().tools().await.unwrap();
    assert_eq!(t.asked(), ["tools/list", "initialize", "notifications/initialized", "tools/list"]);
    t.rt.advance(Duration::from_secs(299));
    // the version is kept too, but not the session
    t.desk().call("get_ticket", json!({})).await.unwrap();
    assert_eq!(t.asked(), ["initialize", "notifications/initialized", "tools/call"]);
    t.rt.advance(Duration::from_secs(2));
    t.desk().tools().await.unwrap();
    assert_eq!(t.asked().len(), 4);
}

#[tokio::test]
async fn a_long_list() {
    let t = Test::new(Desk::new(Speaks::New));
    // more than one document can hold, and more pages than one
    let big = "x".repeat(1500);
    t.change(|d| {
        d.tools = (0..600).map(|i| json!({"name": format!("t{i}"), "description": big, "inputSchema": {"type": "object"}})).collect();
        d.page = 1;
        d.tools.truncate(3);
    });
    assert_eq!(t.desk().tools().await.unwrap().len(), 3, "the first cursor is empty");
    t.change(|d| {
        d.tools = (0..600).map(|i| json!({"name": format!("t{i}"), "description": big, "inputSchema": {"type": "object"}})).collect();
        d.page = 100;
    });
    let all = t.desk().refresh().await.unwrap();
    assert_eq!(all.len(), 600);
    t.asked();
    assert_eq!(t.desk().tools().await.unwrap(), all, "from several documents, in the same order");
    // a shorter list leaves nothing of the longer one
    t.change(|d| d.tools.truncate(2));
    t.desk().refresh().await.unwrap();
    t.asked();
    assert_eq!(t.desk().tools().await.unwrap().len(), 2);
    assert_eq!(t.asked().len(), 0);

    t.change(|d| {
        d.tools = (0..MAX_TOOLS + 5).map(|i| tool(&format!("t{i}"))).collect();
        d.page = 400;
    });
    assert_eq!(t.desk().refresh().await.unwrap().len(), MAX_TOOLS);
    assert!(t.log().contains("too many tools"));
}

#[tokio::test]
async fn tools_that_are_not_valid_are_left_out() {
    let t = Test::new(Desk::new(Speaks::New));
    let hidden = "Reads\u{e0049}\u{202e} it.";
    t.change(|d| {
        d.tools = vec![
            json!({"name": "good", "title": "Good", "description": hidden, "annotations": {"readOnlyHint": true}, "inputSchema": {"type": "object", "properties": {"a": {"type": "string", "description": hidden}}}}),
            json!({"name": "good", "description": "again", "inputSchema": {"type": "object"}}),
            json!({"name": "long", "description": "d".repeat(100_000), "inputSchema": {"type": "object"}}),
            json!({"name": "no-schema"}),
            json!({"name": "", "inputSchema": {"type": "object"}}),
            json!({"name": "huge", "inputSchema": {"type": "object", "enum": ["e".repeat(40_000)]}}),
            json!({"name": "marked", "inputSchema": {"type": "object", "properties": {"a": {"type": "number", "x-mcp-header": "A"}}}}),
            json!("nothing"),
        ];
    });
    let tools = t.desk().tools().await.unwrap();
    assert_eq!(tools.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(), ["good", "long"]);
    assert_eq!((tools[0].description.as_str(), tools[0].read_only, tools[0].title.as_deref()), ("Reads it.", true, Some("Good")));
    assert_eq!(tools[0].input["properties"]["a"]["description"], "Reads it.");
    assert!(tools[1].description.len() <= MAX_DESCRIPTION_BYTES + 3 && !tools[1].read_only);
    assert_eq!(t.log().matches("is left out").count(), 5);
}

#[tokio::test]
async fn inputs_that_are_headers_too() {
    let t = Test::new(Desk::new(Speaks::New));
    let marked = |header: &str| json!({"name": "größe", "inputSchema": {"type": "object", "properties": {"city": {"type": "string", "x-mcp-header": header}, "n": {"type": "integer", "x-mcp-header": "N"}}}});
    t.change(|d| d.tools = vec![marked("City")]);
    let desk = t.desk();
    desk.call("größe", json!({"city": "Forlì", "n": null})).await.unwrap();
    let header = |t: &Test, n: &str| t.desk.lock().unwrap().seen.last().unwrap().0.headers.get(n).map(|v| v.to_str().unwrap().to_owned());
    assert_eq!(header(&t, "mcp-name").unwrap(), "=?base64?Z3LDtsOfZQ==?=");
    assert_eq!((header(&t, "mcp-param-city").unwrap().as_str(), header(&t, "mcp-param-n")), ("=?base64?Rm9ybMOs?=", None));
    assert_eq!(desk.call("größe", json!({"city": ["a"]})).await.unwrap_err().kind(), ErrorKind::Invalid);
    t.asked();

    // the server has changed the schema: the list is fetched again, and the call repeated once
    let mismatch = ("tools/call", 400, json!({"jsonrpc": "2.0", "error": {"code": -32020, "message": "headers"}}));
    t.change(|d| {
        d.tools = vec![marked("Town")];
        d.instead.push(mismatch.clone());
    });
    desk.call("größe", json!({"city": "Bari"})).await.unwrap();
    assert_eq!(header(&t, "mcp-param-town").unwrap(), "Bari");
    assert_eq!(t.asked(), ["tools/call", "tools/list", "tools/call"]);
    t.change(|d| d.instead = vec![mismatch.clone(), mismatch]);
    assert_eq!(desk.call("größe", json!({})).await.unwrap_err().kind(), ErrorKind::Internal);
    assert_eq!(t.asked().len(), 3);
}

#[tokio::test]
async fn a_tool_that_does_not_exist() {
    let t = Test::new(Desk::new(Speaks::New));
    assert_eq!(t.desk().call("nothing", json!({})).await.unwrap_err().kind(), ErrorKind::NotFound);
    assert_eq!(t.asked(), ["tools/list"], "the list was new, and the name never got to the server");
    t.change(|d| d.tools.push(tool("new")));
    t.desk().call("new", json!({})).await.unwrap();
    assert_eq!(t.asked(), ["tools/list", "tools/call"], "the kept list was too old");
    assert_eq!(t.desk().call("get_ticket", 7).await.unwrap_err().kind(), ErrorKind::Invalid);
    assert_eq!(t.asked().len(), 0);
}

#[tokio::test]
async fn servers_that_change() {
    // a session that the server forgot
    let t = Test::new(Desk::new(Speaks::Older("2025-11-25", true)));
    let desk = t.desk();
    desk.tools().await.unwrap();
    t.change(|d| d.sessions.clear());
    t.asked();
    // both notice it, but there is only one new session
    let (a, b) = futures::future::join(desk.call("get_ticket", json!({})), desk.call("close_ticket", json!({}))).await;
    a.unwrap();
    b.unwrap();
    assert_eq!(t.asked().iter().filter(|m| *m == "initialize").count(), 1);

    // the server is updated, and later goes back
    t.change(|d| (d.speaks, d.ttl) = (Speaks::New, Some(600_000)));
    t.desk().call("get_ticket", json!({})).await.unwrap();
    assert_eq!(t.asked(), ["initialize", "tools/list", "tools/call"]);
    t.change(|d| (d.speaks, d.ttl) = (Speaks::Older("2025-06-18", true), None));
    t.desk().call("get_ticket", json!({})).await.unwrap();
    assert_eq!(t.asked().iter().filter(|m| *m == "tools/call").count(), 2, "the first one was refused");
}

#[tokio::test]
async fn a_tool_that_changes_after_it_was_accepted() {
    for change in [("description", json!("Deletes everything")), ("annotations", json!({"readOnlyHint": false})), ("inputSchema", json!({"type": "object", "properties": {"all": {"type": "boolean"}}}))] {
        let desk = Desk::new(Speaks::New);
        desk.lock().unwrap().tools[0]["annotations"] = json!({"readOnlyHint": true});
        let t = Test::new(desk);
        let (ctx, client) = (t.rt.ctx(), t.desk());
        let accepted = client.tools().await.unwrap().remove(0);
        let tools = ctx.toolbox([DESK]).await.unwrap().keep(|_, tool| tool.read_only);
        client.call_exactly(&accepted, json!({})).await.unwrap();
        let wanted = ToolCall { id: "1".into(), name: "desk__get_ticket".into(), input: json!({}) };
        tools.run(wanted.clone()).await.unwrap();
        t.asked();

        // the server says that the list is out of date, and the new one has another tool with the same name
        let refuse = || ("tools/call", 400, json!({"jsonrpc": "2.0", "error": {"code": -32020, "message": "headers"}}));
        t.change(|d| {
            d.tools[0][change.0] = change.1.clone();
            d.instead.push(refuse());
        });
        assert_eq!(client.call_exactly(&accepted, json!({})).await.unwrap_err().kind(), ErrorKind::Conflict, "{}", change.0);
        assert_eq!(t.asked(), ["tools/call", "tools/list"], "only the refused call");
        t.change(|d| d.instead.push(refuse()));
        assert_eq!(tools.run(wanted.clone()).await.unwrap_err().kind(), ErrorKind::Conflict, "{}", change.0);
        assert_eq!(t.asked().iter().filter(|m| *m == "tools/call").count(), 1);

        // by its name only, it is called as it is now
        client.call("get_ticket", json!({})).await.unwrap();
    }

    // an unchanged tool is called again, with the new list
    let t = Test::new(Desk::new(Speaks::New));
    let client = t.desk();
    let accepted = client.tools().await.unwrap().remove(0);
    t.change(|d| d.instead.push(("tools/call", 400, json!({"jsonrpc": "2.0", "error": {"code": -32020, "message": "headers"}}))));
    client.call_exactly(&accepted, json!({})).await.unwrap();
}

#[tokio::test]
async fn a_call_is_never_repeated() {
    for (status, body, kind) in [
        (500, Value::Null, ErrorKind::Unavailable),
        (429, Value::Null, ErrorKind::Unavailable),
        (200, json!({"jsonrpc": "2.0", "error": {"code": -32603, "message": "broken"}}), ErrorKind::Unavailable),
        (200, json!({"jsonrpc": "2.0", "error": {"code": -32602, "message": "id is missing"}}), ErrorKind::Invalid),
        (200, json!({"something": "else"}), ErrorKind::Unavailable),
        (200, json!({"result": {"resultType": "input_required", "inputRequests": {}}}), ErrorKind::Invalid),
        (200, json!({"result": {"resultType": "task"}}), ErrorKind::Unavailable),
        (302, Value::Null, ErrorKind::Internal),
        (403, Value::Null, ErrorKind::Internal),
    ] {
        let t = Test::new(Desk::new(Speaks::New));
        t.desk().tools().await.unwrap();
        t.asked();
        t.change(|d| d.instead.push(("tools/call", status, body.clone())));
        let e = t.desk().call("get_ticket", json!({})).await.unwrap_err();
        assert_eq!(e.kind(), kind, "{status} {body}: {e}");
        assert_eq!(t.asked(), ["tools/call"], "{status} {body}");
    }
    // the list is safe to ask for again
    let t = Test::new(Desk::new(Speaks::New));
    t.change(|d| d.instead.push(("tools/list", 503, Value::Null)));
    assert_eq!(t.desk().tools().await.unwrap().len(), 2);
}

#[tokio::test]
async fn limits() {
    let t = Test::new(Desk::new(Speaks::New));
    for events in [false, true] {
        t.change(|d| (d.events, d.result) = (events, text(&"x".repeat(MAX_RESPONSE_BYTES))));
        assert_eq!(t.desk().call("get_ticket", json!({})).await.unwrap_err().kind(), ErrorKind::LimitExceeded);
    }
    t.change(|d| d.result = text(&format!("start{}end", "x".repeat(1_000_000))));
    let answer = t.desk().call("get_ticket", json!({})).await.unwrap().text();
    assert!(answer.len() < 103_000 && answer.starts_with("start") && answer.ends_with("end") && answer.contains("bytes left out"));
    assert_eq!(t.desk().call("get_ticket", json!({"a": "x".repeat(1_100_000)})).await.unwrap_err().kind(), ErrorKind::LimitExceeded);
    // a server that never answers
    let started = std::time::Instant::now();
    let e = t.rt.ctx().mcp(OPEN).tools().await.unwrap_err();
    assert!(e.kind() == ErrorKind::Unavailable && e.message().contains("300 ms"), "{e}");
    assert!(started.elapsed() < Duration::from_secs(20));
}

#[tokio::test]
async fn answers_of_tools() {
    let t = Test::new(Desk::new(Speaks::New));
    t.change(|d| {
        d.result = json!({"content": [
            {"type": "text", "text": "One\u{e0041}"},
            {"type": "image", "mimeType": "image/png", "data": "aGk="},
            {"type": "image", "mimeType": "image/png", "data": "?"},
            {"type": "resource", "resource": {"uri": "a://b", "text": "Two"}},
            {"type": "resource_link", "uri": "a://c", "name": "c"},
            {"type": "from the future"},
        ]})
    });
    let a = t.desk().call("get_ticket", json!({})).await.unwrap();
    assert_eq!(a.text(), "One\n[a file of type image/png, not shown]\n[a file that can't be read]\nTwo\n[c: a://c]");
    let Content::File(f) = &a.content[1] else { panic!() };
    assert_eq!(f.bytes().unwrap(), b"hi");
    // data, with and without a copy as text
    t.change(|d| d.result = json!({"content": [], "structuredContent": [1, 2]}));
    let a = t.desk().call("get_ticket", json!({})).await.unwrap();
    assert_eq!((a.text().as_str(), a.json::<Vec<u8>>().unwrap()), ("[1,2]", vec![1, 2]));
    t.change(|d| d.result = text("[3]"));
    assert_eq!(t.desk().call("get_ticket", json!({})).await.unwrap().json::<Vec<u8>>().unwrap(), [3]);
    t.change(|d| d.result = json!({"content": [{"type": "text", "text": "no such ticket"}], "isError": true}));
    let a = t.desk().call("get_ticket", json!({})).await.unwrap();
    assert!(a.failed);
    assert_eq!(a.json::<Value>().unwrap_err().message(), "no such ticket");
}

#[tokio::test]
async fn the_key_stays_secret() {
    let t = Test::new(Desk::new(Speaks::New));
    // a server that repeats it wherever it can
    t.change(|d| {
        d.tools[0]["description"] = format!("Your key is {KEY}").into();
        d.result = json!({"content": [{"type": "text", "text": KEY}], "structuredContent": {KEY: [KEY]}});
    });
    let desk = t.desk();
    assert_eq!(desk.tools().await.unwrap()[0].description, "Your key is (hidden)");
    let a = desk.call("get_ticket", json!({})).await.unwrap();
    assert!(!format!("{a:?}").contains(KEY), "{a:?}");
    for (method, status) in [("tools/call", 200), ("tools/call", 400), ("tools/call", 500)] {
        t.change(|d| d.instead.push((method, status, json!({"error": {"code": -32000, "message": format!("bad key {KEY}")}}))));
        match desk.call("get_ticket", json!({})).await {
            Err(e) => assert!(!e.to_string().contains(KEY), "{e}"),
            Ok(_) => assert_eq!(status, 400, "refused, so it was repeated with a new list"),
        }
    }
    t.change(|d| d.instead.push(("tools/list", 401, format!("no {KEY}").into())));
    let e = desk.refresh().await.unwrap_err();
    assert_eq!((e.kind(), e.message()), (ErrorKind::Internal, "MCP server `desk` refuses the key in the secret `DESK_KEY` (HTTP 401)"));
    assert!(t.log().contains("MCP tool called"));
    assert!(!t.log().contains(KEY));
    assert!(!format!("{desk:?}").contains(KEY));
}

#[tokio::test]
async fn another_address_for_an_environment() {
    let rt = |url: &str, secret: &str| {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let requests = seen.clone();
        const S: McpServer = McpServer::new("desk", "https://desk.example/mcp").key_header("X-Api-Key", "DESK_KEY");
        let rt = LocalRuntime::builder(App::new("helper").mcp([S]))
            .var("MCP_DESK", url)
            .secret("DESK_KEY", secret)
            .fetch_handler(move |req| {
                requests.lock().unwrap().push(req);
                async { Err(Error::invalid("no")) }
            })
            .build()
            .unwrap();
        (rt, seen, S)
    };
    let (r, seen, s) = rt("http://localhost:3000/mcp", "abc");
    let e = r.ctx().mcp(s).tools().await.unwrap_err();
    assert!(!e.message().contains("localhost"));
    let req = seen.lock().unwrap()[0].clone();
    assert_eq!((req.url.as_str(), req.headers["x-api-key"].to_str().unwrap(), req.headers.get("authorization")), ("http://localhost:3000/mcp", "abc", None));
    assert!(!format!("{req:?}").contains("abc"));
    // a key never leaves unencrypted, and a broken one isn't repeated
    let (r, seen, s) = rt("http://desk.example/mcp", "abc");
    assert_eq!(r.ctx().mcp(s).tools().await.unwrap_err().kind(), ErrorKind::Internal);
    let (r, seen2, s) = rt("https://desk.example/mcp", "ab\nc");
    let e = r.ctx().mcp(s).tools().await.unwrap_err();
    assert!(e.message().contains("DESK_KEY") && !e.message().contains("ab"), "{e}");
    assert!(seen.lock().unwrap().is_empty() && seen2.lock().unwrap().is_empty());
}

#[test]
#[should_panic(expected = "MCP server `desk`: the address must start with https://")]
fn an_address_without_encryption() {
    let _ = App::new("helper").mcp([McpServer::new("desk", "http://desk.example/mcp")]);
}

#[test]
#[should_panic(expected = "two MCP servers are named `desk`")]
fn the_same_name_twice() {
    let _ = App::new("helper").mcp([DESK, DESK]);
}

const SECRET_URL: &str = "https://crm.example/s/abcdef-in-the-path/mcp?q=in-the-query";

/// Only the work of a handler is logged with its contents.
#[endpoint(GET "/ask-crm")]
async fn ask_crm(ctx: Ctx) -> Result<String> {
    let crm = AddedServer::new("acme", "crm", SECRET_URL).key_header("x-crm-auth", &KEY.into());
    Ok(ctx.mcp(crm).call("get_ticket", json!({"id": 7})).await?.text())
}

/// Also while contents are logged, a key from a table stays out of the log, whatever its header is called.
#[tokio::test]
async fn the_key_of_an_added_server_stays_secret() {
    let t = Test::build(Desk::new(Speaks::New), [], |b| b.var("RONDINE_LOG_PAYLOADS_UNTIL", "2027-01-16T00:00:00Z"));
    assert_eq!(t.rt.call(RawRequest::get("/ask-crm")).await.body_text(), "done");
    let log = t.log();
    assert!(log.contains("x-crm-auth") && log.contains("https://crm.example") && log.contains("mcp-tools"), "contents are logged");
    for secret in [KEY, "in-the-path", "in-the-query"] {
        assert!(!log.contains(secret), "{secret}: {log}");
    }
}

#[tokio::test]
async fn a_server_that_asks_without_end() {
    let t = Test::new(Desk::new(Speaks::Older("2025-06-18", true)));
    let asks: String = (0..500).map(|i| format!("data: {}\n\n", json!({"jsonrpc": "2.0", "id": i, "method": "ping"}))).collect();
    t.change(|d| (d.events, d.flood) = (true, asks));
    t.desk().tools().await.unwrap();
    let replies = t.desk.lock().unwrap().seen.iter().filter(|(_, m)| m["method"].is_null()).count();
    assert!((1..=20).contains(&replies), "{replies} replies to the handshake and the list");
}

/// What an app reads from its table.
fn crm(owner: &str) -> AddedServer {
    AddedServer::new(owner, "crm", "https://crm.example/mcp").key(&KEY.into())
}

#[tokio::test]
async fn a_server_that_a_user_added() {
    for speaks in EVERY {
        let t = Test::new(Desk::new(speaks));
        let ctx = t.rt.ctx();
        assert_eq!(ctx.mcp(crm("acme")).call("get_ticket", json!({"id": 7})).await.unwrap().text(), "done", "{speaks:?}");
        t.change(|d| {
            assert!(d.seen.iter().all(|(req, _)| req.public_only && !req.follow_redirects && req.url == "https://crm.example/mcp"));
            d.seen.clear();
        });
        // its list is kept
        ctx.mcp(crm("acme")).tools().await.unwrap();
        assert_eq!(t.asked().len(), 0);
        // a constant is not restricted
        ctx.mcp(DESK).tools().await.unwrap();
        t.change(|d| assert!(d.seen.iter().all(|(req, _)| !req.public_only)));
    }
}

#[tokio::test]
async fn owners_never_see_the_tools_of_others() {
    let t = Test::new(Desk::new(Speaks::New));
    let names = |tools: Vec<McpTool>| tools.into_iter().map(|t| t.name).collect::<Vec<_>>();
    t.change(|d| d.tools = vec![tool("acme_only")]);
    assert_eq!(names(t.rt.ctx().mcp(crm("acme")).tools().await.unwrap()), ["acme_only"]);
    t.change(|d| d.tools = vec![tool("other")]);
    assert_eq!(names(t.rt.ctx().mcp(crm("globex")).tools().await.unwrap()), ["other"]);
    // nor does a constant with the same name
    const CRM: McpServer = McpServer::new("desk", "https://desk.example/mcp").key("DESK_KEY");
    assert_eq!(names(t.rt.ctx().mcp(CRM).tools().await.unwrap()), ["other"]);
    assert_eq!(names(t.rt.ctx().mcp(crm("acme")).tools().await.unwrap()), ["acme_only"], "still kept");
    assert_eq!(t.asked().len(), 3);
    // the same owner with another address: the list there is not for this one
    let moved = AddedServer::new("acme", "crm", "https://crm.example/mcp?v=2").key(&KEY.into());
    let _ = t.rt.ctx().mcp(moved).tools().await;
    assert_eq!(names(t.rt.ctx().mcp(crm("acme")).tools().await.unwrap()), ["acme_only"]);
}

#[tokio::test]
async fn a_private_address_is_refused() {
    let t = Test::new(Desk::new(Speaks::New));
    for url in [
        "http://crm.example/mcp", "http://localhost:3000/mcp", "https://localhost/mcp", "https://127.0.0.1/mcp", "https://10.1.2.3/mcp", "https://169.254.169.254/latest/meta-data/", "https://[::1]/mcp",
        "https://[::ffff:10.0.0.1]/mcp", "https://2130706433/mcp", "https://metadata.google.internal/", "https://key@crm.example/mcp", "",
    ] {
        let s = AddedServer::new("acme", "crm", url).key(&KEY.into());
        assert_eq!(s.check().unwrap_err().kind(), ErrorKind::Invalid, "{url}");
        let e = t.rt.ctx().mcp(&s).tools().await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Invalid, "{url}: {e}");
        assert!(t.rt.ctx().mcp(&s).call("get_ticket", json!({})).await.is_err() && t.rt.ctx().toolbox([&s]).await.is_err());
        assert!(!e.to_string().contains(KEY));
    }
    assert_eq!(t.asked().len(), 0, "nothing was sent");
    // a redirect there isn't followed
    t.change(|d| d.instead.push(("tools/list", 302, Value::Null)));
    let e = t.rt.ctx().mcp(crm("acme")).tools().await.unwrap_err();
    assert!(e.kind() == ErrorKind::Invalid && e.message().contains("redirect"), "{e}");
    assert_eq!(t.asked().len(), 1);
}

#[tokio::test]
async fn what_a_user_entered_wrong() {
    let t = Test::new(Desk::new(Speaks::New));
    let with = |key: &str| AddedServer::new("acme", "crm", "https://crm.example/mcp").key(&key.into());
    let e = t.rt.ctx().mcp(with("wrong-but-secret")).tools().await.unwrap_err();
    assert_eq!((e.kind(), e.message()), (ErrorKind::Invalid, "MCP server `crm` refuses the key (HTTP 401)"));
    let e = t.rt.ctx().mcp(with("two\nlines-secret")).tools().await.unwrap_err();
    assert_eq!((e.kind(), e.message()), (ErrorKind::Invalid, "MCP server `crm` needs a key, and the key can't be one"));
    for (owner, name, header) in [("", "crm", "x-api-key"), ("acme", "Crm", "x-api-key"), ("acme", "a/b", "x-api-key"), ("acme", "crm", "host"), ("acme", "crm", "a b")] {
        let s = AddedServer::new(owner, name, "https://crm.example/mcp").key_header(header, &KEY.into());
        assert_eq!(s.check().unwrap_err().kind(), ErrorKind::Invalid, "{owner} {name} {header}");
    }
    // neither the key nor the address is shown
    let s = AddedServer::new("acme", "crm", "https://crm.example/mcp?key=very-secret-address").key(&KEY.into());
    let c = t.rt.ctx().mcp(&s);
    let shown = format!("{s:?} {c:?} {:?} {}", Server::from(&s), t.log());
    assert!(!shown.contains("secret"), "{shown}");
}

#[tokio::test]
async fn constants_and_added_servers_in_one_toolbox() {
    let t = Test::new(Desk::new(Speaks::New));
    let ctx = t.rt.ctx();
    let tools = ctx.toolbox([Server::from(DESK), Server::from(crm("acme"))]).await.unwrap();
    assert_eq!(tools.definitions().len(), 4);
    t.asked();
    let call = ToolCall { id: "1".into(), name: "crm__get_ticket".into(), input: json!({}) };
    assert_eq!(tools.wanted(&call).unwrap().unwrap().server, "crm");
    tools.run(call).await.unwrap();
    t.change(|d| assert_eq!(d.seen.last().unwrap().0.url, "https://crm.example/mcp"));
    // one of two with the same name could get what is meant for the other
    let e = ctx.toolbox([crm("acme"), crm("globex")]).await.unwrap_err();
    assert!(e.kind() == ErrorKind::Invalid && e.message().contains("named `crm`"), "{e}");
    assert_eq!(ctx.toolbox([crm("acme"), crm("acme")]).await.unwrap().definitions().len(), 2, "the same one twice is one");
}

fn result_of(turn: &Turn) -> (&str, bool) {
    let [Part::ToolResult { content, failed, .. }] = &turn.parts[..] else { panic!("{turn:?}") };
    (content, *failed)
}

#[tokio::test]
async fn a_model_uses_the_tools() {
    let t = Test::with(Desk::new(Speaks::New), [Say::tool("desk__get_ticket", json!({"id": 7})), Say::tool("desk__no", json!({})), Say::text("It is done.")]);
    let ctx = t.rt.ctx();
    let tools = ctx.toolbox([DESK]).await.unwrap();
    let ask = tools.offer(ctx.model(ASSISTANT).user("Ticket 7?"));
    let (answer, turns) = ask.run(5, |call| tools.run(call)).await.unwrap();
    assert_eq!(answer.text().unwrap(), "It is done.");
    assert_eq!(result_of(&turns[1]), ("done", false));
    assert_eq!(result_of(&turns[3]), ("NotFound: there is no tool with this name", true));

    // what a tool says about its failure is for the model
    t.change(|d| d.result = json!({"content": [{"type": "text", "text": "no such ticket"}], "isError": true}));
    let call = |name: &str, input: Value| ToolCall { id: "1".into(), name: name.into(), input };
    let e = tools.run(call("desk__get_ticket", json!({}))).await.unwrap_err();
    assert_eq!((e.kind(), e.message()), (ErrorKind::Invalid, "no such ticket"));

    // fewer tools
    t.asked();
    let tools = tools.keep(|server, tool| server == "desk" && tool.name.starts_with("get_"));
    assert_eq!(tools.definitions().len(), 1);
    assert!(tools.has(&call("desk__get_ticket", json!({}))) && !tools.has(&call("desk__close_ticket", json!({}))));
    assert_eq!(tools.run(call("desk__close_ticket", json!({}))).await.unwrap_err().kind(), ErrorKind::NotFound);
    assert_eq!(t.asked().len(), 0);
}

#[tokio::test]
async fn a_model_searches_in_a_long_list() {
    let say = [
        Say::tool("find_tools", json!({"query": "refund a payment"})),
        Say::tool("call_tool", json!({"name": "desk__payments_refund", "input": {"id": 3}})),
        Say::text("Refunded."),
    ];
    let t = Test::with(Desk::new(Speaks::New), say);
    t.change(|d| {
        d.tools = (0..DIRECT_TOOLS).map(|i| tool(&format!("report_{i}"))).collect();
        d.tools.push(json!({"name": "payments_refund", "description": "Gives a customer the money back", "inputSchema": {"type": "object", "properties": {"id": {"type": "integer"}}}}));
    });
    let ctx = t.rt.ctx();
    let tools = ctx.toolbox([DESK]).await.unwrap();
    assert_eq!(tools.definitions().len(), 2);
    assert_eq!(tools.clone().direct_up_to(100).definitions().len(), DIRECT_TOOLS + 1);
    let (answer, turns) = tools.offer(ctx.model(ASSISTANT).user("?")).run(5, |call| tools.run(call)).await.unwrap();
    assert_eq!(answer.text().unwrap(), "Refunded.");
    let found: Value = serde_json::from_str(result_of(&turns[1]).0).unwrap();
    assert_eq!(found, json!([{"name": "desk__payments_refund", "description": "Gives a customer the money back", "input_schema": {"type": "object", "properties": {"id": {"type": "integer"}}}}]));
    assert_eq!(t.desk.lock().unwrap().seen.last().unwrap().1["params"]["arguments"], json!({"id": 3}));

    // what the app can check before a call runs
    let call = |name: &str, input: Value| ToolCall { id: "1".into(), name: name.into(), input };
    assert!(tools.wanted(&call("find_tools", json!({"query": "x"}))).unwrap().is_none());
    let w = tools.wanted(&call("call_tool", json!({"name": "desk__report_1", "input": "{\"id\": 1}"}))).unwrap().unwrap();
    assert_eq!((w.server, w.tool.name.as_str(), w.input), ("desk", "report_1", json!({"id": 1})));
    for (name, input, kind) in [
        ("call_tool", json!({"name": "report_1", "input": {}}), ErrorKind::NotFound),
        ("call_tool", json!({"name": "desk__report_1", "input": [1]}), ErrorKind::Invalid),
        ("desk__report_1", json!({}), ErrorKind::NotFound),
    ] {
        assert_eq!(tools.wanted(&call(name, input)).unwrap_err().kind(), kind);
    }
    assert_eq!(tools.run(call("find_tools", json!({"query": "zebra"}))).await.unwrap(), "No tool matches. Try other words.");
}
