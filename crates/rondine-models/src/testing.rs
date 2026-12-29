//! Answers without a model, for the app's own tests.
//!
//! ```ignore
//! let rt = LocalRuntime::builder(app())
//!     .secret("ANTHROPIC_API_KEY", "test")
//!     .fetch_handler(testing::answers([Say::text("Hello!")]))
//!     .build()?;
//! ```

use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::{HeaderMap, StatusCode};
use rondine::{BoxFuture, Error, Result};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// What the model says next.
#[derive(Debug, Clone)]
pub struct Say(Vec<Value>);

impl Say {
    pub fn text(text: impl Into<String>) -> Self {
        Say(vec![json!({ "text": text.into() })])
    }
    /// The model wants a tool to run. Chain it for several at once.
    pub fn tool(name: &str, input: Value) -> Self {
        Say(Vec::new()).and_tool(name, input)
    }
    pub fn and_tool(mut self, name: &str, input: Value) -> Self {
        self.0.push(json!({ "tool": name, "input": input.to_string() }));
        self
    }
}

/// For `LocalBuilder::fetch_handler`: gives these answers in turn, in the format of whichever provider is
/// asked, and an error when there are no more. It does not look at the question.
pub fn answers(say: impl IntoIterator<Item = Say>) -> impl Fn(FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> + Send + Sync + 'static {
    let say: Vec<Say> = say.into_iter().collect();
    let next = Arc::new(AtomicUsize::new(0));
    move |req| {
        let n = next.fetch_add(1, Ordering::SeqCst);
        let answer = match say.get(n) {
            None => Err(Error::internal(format!("the test has only {} answers, and the app asked again: {}", say.len(), req.url))),
            Some(s) => Ok(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: events(n, s, req.url.ends_with("/messages")).into() }),
        };
        Box::pin(async move { answer })
    }
}

fn events(n: usize, say: &Say, anthropic: bool) -> String {
    let tools = say.0.iter().any(|p| p.get("tool").is_some());
    let mut events = Vec::new();
    if anthropic {
        events.push(json!({ "type": "message_start", "message": { "usage": { "input_tokens": 1, "output_tokens": 1 } } }));
        for (i, p) in say.0.iter().enumerate() {
            let (block, delta) = match p.get("tool") {
                Some(name) => (json!({ "type": "tool_use", "id": format!("call-{n}-{i}"), "name": name, "input": {} }), json!({ "type": "input_json_delta", "partial_json": p["input"] })),
                None => (json!({ "type": "text", "text": "" }), json!({ "type": "text_delta", "text": p["text"] })),
            };
            events.push(json!({ "type": "content_block_start", "index": i, "content_block": block }));
            events.push(json!({ "type": "content_block_delta", "index": i, "delta": delta }));
            events.push(json!({ "type": "content_block_stop", "index": i }));
        }
        events.push(json!({ "type": "message_delta", "delta": { "stop_reason": if tools { "tool_use" } else { "end_turn" } }, "usage": { "output_tokens": 1 } }));
        events.push(json!({ "type": "message_stop" }));
    } else {
        let mut call = 0;
        for p in &say.0 {
            let delta = match p.get("tool") {
                Some(name) => {
                    call += 1;
                    json!({ "tool_calls": [{ "index": call - 1, "id": format!("call-{n}-{call}"), "type": "function", "function": { "name": name, "arguments": p["input"] } }] })
                }
                None => json!({ "content": p["text"] }),
            };
            events.push(json!({ "choices": [{ "index": 0, "delta": delta }] }));
        }
        events.push(json!({ "choices": [{ "index": 0, "delta": {}, "finish_reason": if tools { "tool_calls" } else { "stop" } }] }));
        events.push(json!({ "choices": [], "usage": { "prompt_tokens": 1, "completion_tokens": 1 } }));
    }
    let mut text: String = events.iter().map(|e| format!("data: {e}\n\n")).collect();
    if !anthropic {
        text += "data: [DONE]\n\n";
    }
    text
}
