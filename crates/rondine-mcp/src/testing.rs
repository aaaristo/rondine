//! An MCP server that answers in the app's own tests.
//!
//! ```ignore
//! use rondine_mcp::testing::{server, tool};
//!
//! let rt = LocalRuntime::builder(app())
//!     .secret("DESK_KEY", "test")
//!     .fetch_handler_at("https://desk.example/mcp", server([
//!         tool("get_ticket", |input| Ok(json!({ "id": input["id"], "title": "Printer" }))).read_only(),
//!         tool("close_ticket", |_| Err::<String, _>(Error::invalid("it is closed already"))),
//!     ]))
//!     .fetch_handler(rondine_models::testing::model(|q| ..))
//!     .build()?;
//! ```

use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::{HeaderMap, HeaderValue, StatusCode};
use rondine::{BoxFuture, Result};
use serde_json::{json, Value};
use std::sync::Arc;

type Run = Arc<dyn Fn(Value) -> Result<Value> + Send + Sync>;

/// A tool of the [`server`].
#[derive(Clone)]
pub struct TestTool {
    definition: Value,
    run: Run,
}

/// A tool named `name`. `run` gets its input. What it returns is the answer: text, or data. An error is a tool that ran and failed, which the
/// app sees as [`ToolAnswer::failed`](crate::ToolAnswer::failed).
pub fn tool<V: Into<Value>>(name: &str, run: impl Fn(Value) -> Result<V> + Send + Sync + 'static) -> TestTool {
    TestTool { definition: json!({ "name": name, "description": "", "inputSchema": { "type": "object" } }), run: Arc::new(move |input| run(input).map(Into::into)) }
}

impl TestTool {
    pub fn description(mut self, text: &str) -> Self {
        self.definition["description"] = text.into();
        self
    }
    /// The JSON Schema of the input; otherwise any object. It is shown, not checked.
    pub fn input(mut self, schema: Value) -> Self {
        self.definition["inputSchema"] = schema;
        self
    }
    /// The server says that the tool changes nothing.
    pub fn read_only(mut self) -> Self {
        self.definition["annotations"] = json!({ "readOnlyHint": true });
        self
    }
}

/// For `LocalBuilder::fetch_handler_at`, with the address of the server. It speaks the current version of MCP, and lets everybody in.
pub fn server(tools: impl IntoIterator<Item = TestTool>) -> impl Fn(FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> + Send + Sync + 'static {
    let tools: Vec<TestTool> = tools.into_iter().collect();
    move |req| {
        let answer = answer(&tools, &req);
        Box::pin(async move { Ok(answer) })
    }
}

fn answer(tools: &[TestTool], req: &FetchRequest) -> FetchResponse {
    let m: Value = serde_json::from_slice(&req.body).unwrap_or_default();
    let asked = &m["params"];
    let (status, name, body) = match m["method"].as_str().unwrap_or_default() {
        "tools/list" => {
            let all: Vec<&Value> = tools.iter().map(|t| &t.definition).collect();
            // not kept, so that a second server in the same test isn't taken for the first
            (200, "result", json!({ "resultType": "complete", "tools": all, "ttlMs": 0, "cacheScope": "private" }))
        }
        "tools/call" => match tools.iter().find(|t| t.definition["name"] == asked["name"]) {
            Some(t) => (200, "result", result((t.run)(asked["arguments"].clone()))),
            None => (200, "error", json!({ "code": -32602, "message": format!("Unknown tool: {}", asked["name"]) })),
        },
        _ => (404, "error", json!({ "code": -32601, "message": "Method not found" })),
    };
    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    let body = json!({ "jsonrpc": "2.0", "id": m["id"], name: body }).to_string();
    FetchResponse { status: StatusCode::from_u16(status).unwrap_or(StatusCode::OK), headers, body: body.into() }
}

fn result(done: Result<Value>) -> Value {
    let text = |t: &str| json!([{ "type": "text", "text": t }]);
    match done {
        Ok(Value::String(t)) => json!({ "resultType": "complete", "content": text(&t) }),
        Ok(data) => json!({ "resultType": "complete", "content": text(&data.to_string()), "structuredContent": data }),
        Err(e) => json!({ "resultType": "complete", "content": text(e.message()), "isError": true }),
    }
}
