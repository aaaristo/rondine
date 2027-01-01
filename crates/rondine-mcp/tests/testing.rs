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
