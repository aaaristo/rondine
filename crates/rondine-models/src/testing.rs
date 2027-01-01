//! Answers without a model, for the app's own tests.
//!
//! ```ignore
//! let rt = LocalRuntime::builder(app())
//!     .secret("MODEL_KEY", "test")
//!     .fetch_handler(testing::model(|q| match q.results().next() {
//!         Some(found) => Say::text(format!("It is {found}.")),
//!         None => Say::tool("find_order", json!({ "id": 7 })),
//!     }))
//!     .build()?;
//! ```
//!
//! [`answers`] is shorter if the order of the questions is known. For other services next to the model, use
//! `LocalBuilder::fetch_handler_at`.

use crate::{File, Part, Role, Tool, ToolCall, Turn, Usage};
use base64::prelude::{Engine, BASE64_STANDARD};
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::{HeaderMap, StatusCode};
use rondine::{BoxFuture, Error, Result};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// What the model says next.
#[derive(Debug, Clone)]
pub struct Say {
    pub(crate) parts: Vec<Said>,
    pub(crate) usage: Usage,
}

#[derive(Debug, Clone)]
pub(crate) enum Said {
    Text(String),
    Tool(String, Value),
}

impl Say {
    fn nothing() -> Self {
        Say { parts: Vec::new(), usage: Usage { input: 1, cached: 0, output: 1 } }
    }
    pub fn text(text: impl Into<String>) -> Self {
        let mut say = Self::nothing();
        say.parts.push(Said::Text(text.into()));
        say
    }
    /// An answer for a question with a [schema](crate::Ask::schema).
    pub fn json(answer: &impl serde::Serialize) -> Self {
        Self::text(serde_json::to_string(answer).unwrap_or_default())
    }
    /// The model wants a tool to run. Chain it for several at once.
    pub fn tool(name: &str, input: Value) -> Self {
        Self::nothing().and_tool(name, input)
    }
    pub fn and_tool(mut self, name: &str, input: Value) -> Self {
        self.parts.push(Said::Tool(name.to_owned(), input));
        self
    }
    /// How many tokens this took, for apps with a limit; otherwise one in and one out.
    pub fn usage(mut self, input: u64, output: u64) -> Self {
        self.usage = Usage { input, cached: 0, output };
        self
    }
}

/// What the app asked, whichever provider it chose.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Question {
    /// The model in the setting, such as `claude-opus-5-6`: to tell apart the models of the app.
    pub model: String,
    pub system: Option<String>,
    /// The conversation. Text files are part of the text, and with providers other than Anthropic a failed
    /// tool can't be told from one that worked.
    pub turns: Vec<Turn>,
    pub tools: Vec<Tool>,
    /// The [schema](crate::Ask::schema) that the answer has to fit.
    pub schema: Option<Value>,
}

impl Question {
    /// The text of the last message.
    pub fn text(&self) -> String {
        self.turns.last().map(Turn::text).unwrap_or_default()
    }

    /// What the tools answered since the model spoke last: empty at the start of a conversation.
    pub fn results(&self) -> impl Iterator<Item = &str> {
        self.turns.last().into_iter().flat_map(|t| &t.parts).filter_map(|p| match p {
            Part::ToolResult { content, .. } => Some(content.as_str()),
            _ => None,
        })
    }

    /// Whether the app offered this tool.
    pub fn has_tool(&self, name: &str) -> bool {
        self.tools.iter().any(|t| t.name == name)
    }

    fn read(req: &FetchRequest) -> Result<Self> {
        let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
        let Some(messages) = body["messages"].as_array() else {
            return Err(Error::internal(format!("the fake model of this test only answers questions, and this is none: {}", req.url)));
        };
        let claude = is_anthropic(req, &body);
        let mut q = Question { model: body["model"].as_str().map_or_else(|| model_in(&req.url), str::to_owned), system: text_of(&body["system"]), turns: Vec::new(), tools: Vec::new(), schema: None };
        q.schema = [&body["output_config"]["format"]["schema"], &body["response_format"]["json_schema"]["schema"]].into_iter().find(|s| !s.is_null()).cloned();
        for t in body["tools"].as_array().into_iter().flatten() {
            let (t, input) = if claude { (t, "input_schema") } else { (&t["function"], "parameters") };
            let text = |n: &str| t[n].as_str().unwrap_or_default();
            let mut tool = Tool::new(text("name"), text("description"), t[input].clone());
            tool.strict = t["strict"] == true;
            q.tools.push(tool);
        }
        for m in messages {
            let role = match m["role"].as_str() {
                Some("system" | "developer") => {
                    q.system = text_of(&m["content"]);
                    continue;
                }
                Some("assistant") => Role::Assistant,
                _ => Role::User,
            };
            let mut parts = Vec::new();
            if m["role"] == "tool" {
                parts.push(Part::ToolResult { id: owned(&m["tool_call_id"]), content: text_of(&m["content"]).unwrap_or_default(), failed: false });
            } else {
                match &m["content"] {
                    Value::String(text) => parts.push(Part::Text { text: text.clone() }),
                    Value::Array(blocks) => parts.extend(blocks.iter().map(part)),
                    _ => {}
                }
            }
            for c in m["tool_calls"].as_array().into_iter().flatten() {
                let input = c["function"]["arguments"].as_str().and_then(|a| serde_json::from_str(a).ok()).unwrap_or_default();
                parts.push(Part::ToolCall(ToolCall { id: owned(&c["id"]), name: owned(&c["function"]["name"]), input }));
            }
            // one turn of the app can be several messages
            match q.turns.last_mut().filter(|t| t.role == role) {
                Some(t) => t.parts.extend(parts),
                None => q.turns.push(Turn { role, parts }),
            }
        }
        Ok(q)
    }
}

fn is_anthropic(req: &FetchRequest, body: &Value) -> bool {
    req.url.ends_with("/messages") || body["anthropic_version"].is_string()
}

/// Claude on Vertex AI has its name only in the address.
fn model_in(url: &str) -> String {
    url.rsplit('/').next().and_then(|m| m.split(':').next()).unwrap_or_default().to_owned()
}

fn owned(v: &Value) -> String {
    v.as_str().unwrap_or_default().to_owned()
}

fn text_of(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Array(parts) => Some(parts.iter().filter_map(|p| p["text"].as_str()).collect::<Vec<_>>().join("\n")),
        _ => None,
    }
}

/// A part of a message, in either format.
fn part(b: &Value) -> Part {
    let file = |media_type: &str, data: &str| Part::File(File::new(media_type, BASE64_STANDARD.decode(data).unwrap_or_default()));
    let from_url = |url: &Value| url.as_str()?.strip_prefix("data:")?.split_once(";base64,").map(|(t, data)| file(t, data));
    let known = match b["type"].as_str().unwrap_or_default() {
        "text" => Some(Part::Text { text: owned(&b["text"]) }),
        "image" | "document" => Some(file(b["source"]["media_type"].as_str().unwrap_or_default(), b["source"]["data"].as_str().unwrap_or_default())),
        "image_url" => from_url(&b["image_url"]["url"]),
        "file" => from_url(&b["file"]["file_data"]),
        "tool_use" => Some(Part::ToolCall(ToolCall { id: owned(&b["id"]), name: owned(&b["name"]), input: b["input"].clone() })),
        "tool_result" => Some(Part::ToolResult { id: owned(&b["tool_use_id"]), content: text_of(&b["content"]).unwrap_or_default(), failed: b["is_error"] == true }),
        _ => None,
    };
    known.unwrap_or_else(|| Part::Opaque { provider: "anthropic".into(), block: b.clone() })
}

/// For `LocalBuilder::fetch_handler`: a model that looks at the question and decides what to say, in the format of whichever provider is asked.
/// The same question gets the same answer, so it doesn't matter in which order several agents ask, or
/// whether a step is tried again after a crash.
pub fn model(say: impl Fn(&Question) -> Say + Send + Sync + 'static) -> impl Fn(FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> + Send + Sync + 'static {
    let asked = AtomicUsize::new(0);
    move |req| {
        let answer = Question::read(&req).map(|q| response(&req, asked.fetch_add(1, Ordering::SeqCst), &say(&q)));
        Box::pin(async move { answer })
    }
}

/// For `LocalBuilder::fetch_handler`: gives these answers in turn, in the format of whichever provider is
/// asked, and an error when there are no more. It does not look at the question: for that, see [`model`].
pub fn answers(say: impl IntoIterator<Item = Say>) -> impl Fn(FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> + Send + Sync + 'static {
    let say: Vec<Say> = say.into_iter().collect();
    let next = Arc::new(AtomicUsize::new(0));
    move |req| {
        let n = next.fetch_add(1, Ordering::SeqCst);
        let answer = match say.get(n) {
            None => Err(Error::internal(format!("the test has only {} answers, and the app asked again: {}", say.len(), req.url))),
            Some(s) => Ok(response(&req, n, s)),
        };
        Box::pin(async move { answer })
    }
}

fn response(req: &FetchRequest, n: usize, say: &Say) -> FetchResponse {
    let anthropic = is_anthropic(req, &serde_json::from_slice(&req.body).unwrap_or_default());
    FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: events(n, say, anthropic).into() }
}

fn events(n: usize, say: &Say, anthropic: bool) -> String {
    let tools = say.parts.iter().any(|p| matches!(p, Said::Tool(..)));
    let (input, output) = (say.usage.input, say.usage.output);
    let mut events = Vec::new();
    if anthropic {
        events.push(json!({ "type": "message_start", "message": { "usage": { "input_tokens": input, "output_tokens": 1 } } }));
        for (i, p) in say.parts.iter().enumerate() {
            let (block, delta) = match p {
                Said::Tool(name, input) => (json!({ "type": "tool_use", "id": format!("call-{n}-{i}"), "name": name, "input": {} }), json!({ "type": "input_json_delta", "partial_json": input.to_string() })),
                Said::Text(text) => (json!({ "type": "text", "text": "" }), json!({ "type": "text_delta", "text": text })),
            };
            events.push(json!({ "type": "content_block_start", "index": i, "content_block": block }));
            events.push(json!({ "type": "content_block_delta", "index": i, "delta": delta }));
            events.push(json!({ "type": "content_block_stop", "index": i }));
        }
        events.push(json!({ "type": "message_delta", "delta": { "stop_reason": if tools { "tool_use" } else { "end_turn" } }, "usage": { "output_tokens": output } }));
        events.push(json!({ "type": "message_stop" }));
    } else {
        let mut call = 0;
        for p in &say.parts {
            let delta = match p {
                Said::Tool(name, input) => {
                    call += 1;
                    json!({ "tool_calls": [{ "index": call - 1, "id": format!("call-{n}-{call}"), "type": "function", "function": { "name": name, "arguments": input.to_string() } }] })
                }
                Said::Text(text) => json!({ "content": text }),
            };
            events.push(json!({ "choices": [{ "index": 0, "delta": delta }] }));
        }
        events.push(json!({ "choices": [{ "index": 0, "delta": {}, "finish_reason": if tools { "tool_calls" } else { "stop" } }] }));
        events.push(json!({ "choices": [], "usage": { "prompt_tokens": input, "completion_tokens": output } }));
    }
    let mut text: String = events.iter().map(|e| format!("data: {e}\n\n")).collect();
    if !anthropic {
        text += "data: [DONE]\n\n";
    }
    text
}
