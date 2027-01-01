//! What apps use in their own tests: a fake MCP server and a fake model, together.

use rondine::http::Method;
use rondine::fetch::FetchResponse;
use rondine::http::StatusCode;
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_local::LocalRuntime;
use rondine_mcp::prelude::*;
use rondine_mcp::testing::{server, tool};
use rondine_models::prelude::*;
use rondine_models::testing::{self, Say};
use rondine_models::Part;
use serde_json::json;
use std::sync::{Arc, Mutex};

const DESK: McpServer = McpServer::new("desk", "https://desk.example/mcp").key("DESK_KEY");
const STRONG: Model = Model::new("strong", "anthropic:claude-opus-5-6").key("MODEL_KEY");
const QUICK: Model = Model::new("quick", "openai:small").key("MODEL_KEY");

fn app() -> App {
    App::new("helper").models([STRONG, QUICK]).mcp([DESK])
}

fn desk() -> [rondine_mcp::testing::TestTool; 3] {
    let schema = json!({ "type": "object", "properties": { "id": { "type": "integer" } }, "required": ["id"] });
    [
        tool("get_ticket", |input| Ok(json!({ "id": input["id"], "title": "Printer" }))).description("Reads a ticket").input(schema).read_only(),
        tool("say", |_| Ok("hello")),
        tool("close_ticket", |_| Err::<String, _>(Error::invalid("it is closed already"))),
    ]
}

#[tokio::test]
async fn a_server() {
    let rt = LocalRuntime::builder(app()).secret("DESK_KEY", "k").secret("MODEL_KEY", "m").fetch_handler_at("https://desk.example/", server(desk())).build().unwrap();
    let (ctx, client) = (rt.ctx(), rt.ctx().mcp(DESK));
    let tools = client.tools().await.unwrap();
    assert_eq!((tools.len(), tools[0].read_only, tools[1].read_only, tools[0].description.as_str()), (3, true, false, "Reads a ticket"));
    assert_eq!(client.call("get_ticket", json!({ "id": 7 })).await.unwrap().json::<serde_json::Value>().unwrap(), json!({ "id": 7, "title": "Printer" }));
    assert_eq!(client.call("say", json!({})).await.unwrap().text(), "hello");
    let closed = client.call("close_ticket", json!({})).await.unwrap();
    assert!(closed.failed && closed.text().contains("it is closed already"));
    assert_eq!(client.call("nothing", json!({})).await.unwrap_err().kind(), ErrorKind::NotFound);
    // nothing else gets to the network
    let e = ctx.fetch(Method::GET, "https://elsewhere.example/").await.unwrap_err();
    assert!(e.to_string().contains("no fetch handler for https://elsewhere.example/"), "{e}");
}

/// Two agents with different models ask at the same time; the order doesn't matter.
#[tokio::test]
async fn a_server_a_model_and_a_webhook_together() {
    let questions = Arc::new(Mutex::new(Vec::new()));
    let seen = questions.clone();
    let rt = LocalRuntime::builder(app())
        .secret("DESK_KEY", "k")
        .secret("MODEL_KEY", "m")
        .fetch_handler_at("https://desk.example/mcp", server(desk()))
        .fetch_handler_at("https://hooks.example/", |_| async { Ok(FetchResponse { status: StatusCode::ACCEPTED, headers: Default::default(), body: Default::default() }) })
        .fetch_handler(testing::model(move |q| {
            seen.lock().unwrap().push(q.clone());
            let found = q.results().next().map(str::to_owned);
            match found {
                Some(found) => Say::text(format!("{} says {found}", q.model)).usage(900, 50),
                None if q.has_tool("desk__get_ticket") => Say::tool("desk__get_ticket", json!({ "id": q.text().len() })),
                None => Say::json(&json!({ "plan": q.system })),
            }
        }))
        .build()
        .unwrap();
    let ctx = rt.ctx();
    let tools = ctx.toolbox([DESK]).await.unwrap();
    let ask = |model: Model, text: &str| tools.offer(ctx.model(model).system("You help.").user(text)).run(3, |call| tools.run(call));
    let (a, b) = futures::future::join(ask(STRONG, "1234567"), ask(QUICK, "123")).await;
    let ((a, turns), (b, _)) = (a.unwrap(), b.unwrap());
    assert!(a.text().unwrap().starts_with("claude-opus-5-6 says {\"id\":7") && b.text().unwrap().starts_with("small says {\"id\":3"));
    assert_eq!((a.usage.input, a.usage.output, b.usage.input, b.usage.output), (900, 50, 900, 50));
    assert_eq!(ctx.fetch(Method::POST, "https://hooks.example/x").await.unwrap().status, StatusCode::ACCEPTED);

    // the whole conversation, the same from both providers
    for model in ["claude-opus-5-6", "small"] {
        let all = questions.lock().unwrap();
        let q = all.iter().rfind(|q| q.model == model).unwrap();
        assert_eq!((q.system.as_deref(), q.turns.len(), q.tools.len()), (Some("You help."), 3, 3), "{model}");
        assert!(matches!(&q.turns[1].parts[..], [Part::ToolCall(c)] if c.name == "desk__get_ticket" && c.input["id"].is_u64()), "{model}: {:?}", q.turns[1]);
        assert_eq!(q.tools[0].input["required"], json!(["id"]));
    }

    // an answer with a structure, a file, and a conversation that goes on
    for model in [STRONG, QUICK] {
        let schema = json!({ "type": "object", "properties": {}, "additionalProperties": false });
        let answer = ctx.model(model).system("Plan.").turns(turns.clone()).user("And now?").attach(File::new("image/png", [1, 2, 3])).schema(schema.clone()).await.unwrap();
        assert_eq!(answer.json::<serde_json::Value>().unwrap(), json!({ "plan": "Plan." }));
        let all = questions.lock().unwrap();
        let q = all.last().unwrap();
        assert_eq!((q.schema.as_ref(), q.text().as_str()), (Some(&schema), "And now?"));
        assert!(q.turns.last().unwrap().parts.iter().any(|p| matches!(p, Part::File(f) if f.bytes().unwrap() == [1, 2, 3])));
    }
}

/// `fake:any`, as with `rondine start`: no handler, no key.
#[tokio::test]
async fn without_a_model() {
    let rt = LocalRuntime::builder(app()).var("MODEL_STRONG", "fake:any").build().unwrap();
    let ctx = rt.ctx();
    assert_eq!(ctx.model(STRONG).user("Hi there").await.unwrap().text().unwrap(), "This is a fake answer to: Hi there");
    let schema = json!({ "type": "object", "properties": { "who": { "enum": ["ada", "bob"] } }, "required": ["who"] });
    assert_eq!(ctx.model(STRONG).user("Who?").schema(schema).await.unwrap().text().unwrap(), r#"{"who":"ada"}"#);

    let order = Tool::new("find_order", "Finds an order", json!({ "type": "object" }));
    let ask = ctx.model(STRONG).user("Where is it?\n/find_order {\"id\": 7}\n/unknown {}").tool(order);
    let (answer, turns) = ask.run(3, |call| async move { Ok(format!("order {} is on its way", call.input["id"])) }).await.unwrap();
    assert_eq!((answer.text().unwrap().as_str(), turns.len()), ("The tool answered: order 7 is on its way", 3));
    assert_eq!(ctx.embed(STRONG, &["a"]).await.unwrap_err().kind(), ErrorKind::Internal);
}

/// A server on this computer, which a user of the app adds: only where the environment allows it.
#[tokio::test]
async fn a_server_on_this_computer() {
    let public_only = Arc::new(Mutex::new(Vec::new()));
    let build = |allow: bool| {
        let (seen, play) = (public_only.clone(), server(desk()));
        let handler = move |req: rondine::fetch::FetchRequest| {
            seen.lock().unwrap().push(req.public_only);
            play(req)
        };
        LocalRuntime::builder(app()).allow_local_servers(allow).fetch_handler(handler).build().unwrap()
    };
    let here = AddedServer::new("acme", "mine", "http://localhost:9000/mcp");
    assert!(here.check().is_err());

    let rt = build(false);
    assert!(here.check_on(rt.ctx()).is_err());
    assert_eq!(rt.ctx().mcp(&here).tools().await.unwrap_err().kind(), ErrorKind::Invalid);
    assert!(public_only.lock().unwrap().is_empty());

    let rt = build(true);
    here.check_on(rt.ctx()).unwrap();
    assert_eq!(rt.ctx().mcp(&here).tools().await.unwrap().len(), 3);
    assert_eq!(std::mem::take(&mut *public_only.lock().unwrap()), [false]);
    // all others stay as they were, this network included
    let far = AddedServer::new("acme", "far", "https://desk.example/mcp");
    assert_eq!(rt.ctx().mcp(&far).tools().await.unwrap().len(), 3);
    assert_eq!(std::mem::take(&mut *public_only.lock().unwrap()), [true]);
    for near in ["http://192.168.1.5/mcp", "https://10.0.0.1/mcp", "http://desk.example/mcp", "http://localhost.desk.example/mcp"] {
        let near = AddedServer::new("acme", "near", near);
        assert!(near.check_on(rt.ctx()).is_err() && rt.ctx().mcp(&near).tools().await.is_err());
    }
}

/// With a clock of the test's own, trying again takes no time; otherwise this takes seconds.
#[tokio::test]
async fn a_test_does_not_wait_for_another_try() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    let rt = LocalRuntime::builder(app())
        .secret("DESK_KEY", "k")
        .secret("MODEL_KEY", "m")
        .manual_clock(rondine::Timestamp::from_millis(1_800_000_000_000))
        .fetch_handler(move |req| {
            seen.lock().unwrap().push(req.url);
            async { Err(Error::unavailable("nobody is there")) }
        })
        .build()
        .unwrap();
    let started = std::time::Instant::now();
    assert_eq!(rt.ctx().model(STRONG).user("Hi").await.unwrap_err().kind(), ErrorKind::Unavailable);
    assert_eq!(rt.ctx().mcp(DESK).tools().await.unwrap_err().kind(), ErrorKind::Unavailable);
    let asked = asked.lock().unwrap();
    assert!(asked.iter().filter(|u| u.contains("anthropic")).count() == 3 && asked.iter().filter(|u| u.contains("desk")).count() == 3, "{asked:?}");
    assert!(started.elapsed() < std::time::Duration::from_secs(1), "{:?}", started.elapsed());
}
