//! OpenAI's Chat Completions, which many other services and local servers offer as well.

use super::{Assemble, Progress, Setting};
use crate::ask::{Ask, Stop};
use crate::file::{Content, File};
use crate::turn::{Part, Role, ToolCall};
use rondine::{Error, Result};
use serde_json::{json, Value};

/// Gemini signs its tool calls, and refuses a conversation in which the signature is missing. It is kept in
/// a [`Part::Opaque`] of this provider before the call, as `{"call": id, "extra_content": ..}`.
const SIGNED: &str = "google";

fn shown(f: &File, setting: &Setting) -> Result<Value> {
    Ok(match f.content()? {
        Content::Text(text) => json!({ "type": "text", "text": text }),
        // Bedrock leaves the file out without an error, and the model answers as if there were none. The models of
        // Workers AI refuse it, with a long list of errors.
        Content::Pdf if matches!(setting.service, Some("bedrock" | "workers-ai")) => return Err(Error::invalid("this model can't read PDFs")),
        // Google takes every kind of file as an `image_url`, and has no `file`
        Content::Pdf if !setting.signs_calls() => json!({ "type": "file", "file": { "filename": f.name().unwrap_or("file.pdf"), "file_data": f.data_url() } }),
        Content::Image | Content::Pdf => json!({ "type": "image_url", "image_url": { "url": f.data_url() } }),
    })
}

pub(super) fn request(ask: &Ask, setting: &Setting) -> Result<Value> {
    let mut messages: Vec<Value> = ask.system.iter().map(|s| json!({ "role": "system", "content": s })).collect();
    // some models there refuse `null` as the text beside a tool call
    let needs_text = setting.service == Some("workers-ai");
    for turn in &ask.turns {
        let mut calls = Vec::new();
        // with files the text is one of several parts, without them it is a string, which every server takes
        let mut content = Vec::new();
        let files = turn.parts.iter().any(|p| matches!(p, Part::File(_)));
        let signature = |id: &str| {
            let block = turn.parts.iter().find_map(|p| match p {
                Part::Opaque { provider, block } if provider == SIGNED && block["call"] == id => Some(block),
                _ => None,
            });
            block.filter(|_| setting.signs_calls()).map(|b| b["extra_content"].clone())
        };
        for part in &turn.parts {
            match part {
                Part::ToolResult { id, content, .. } => messages.push(json!({ "role": "tool", "tool_call_id": id, "content": content })),
                Part::ToolCall(c) => {
                    let mut call = json!({ "id": c.id, "type": "function", "function": { "name": c.name, "arguments": c.input.to_string() } });
                    if let Some(s) = signature(&c.id) {
                        call["extra_content"] = s;
                    }
                    calls.push(call);
                }
                Part::File(f) => content.push(shown(f, setting)?),
                Part::Text { text } if files && !text.is_empty() => content.push(json!({ "type": "text", "text": text })),
                Part::Text { .. } | Part::Opaque { .. } => {}
            }
        }
        let text = turn.text();
        if text.is_empty() && calls.is_empty() && !files {
            continue;
        }
        let content = match text {
            _ if files => content.into(),
            t if t.is_empty() && !needs_text => Value::Null,
            t => t.into(),
        };
        let mut m = json!({ "role": if turn.role == Role::User { "user" } else { "assistant" }, "content": content });
        if !calls.is_empty() {
            m["tool_calls"] = calls.into();
        }
        messages.push(m);
    }
    let mut body = json!({ "model": setting.model, "messages": messages, "stream": true, "stream_options": { "include_usage": true } });
    if let Some(n) = ask.max_tokens {
        // OpenAI's models, on Azure too, replaced the old name, which most others still use
        let new = !setting.elsewhere || setting.host().ends_with(".azure.com");
        body[if new { "max_completion_tokens" } else { "max_tokens" }] = n.into();
    }
    if let Some(e) = ask.effort {
        body["reasoning_effort"] = e.name().into();
    }
    if !ask.tools.is_empty() {
        let tool = |t: &crate::Tool| {
            let mut f = json!({ "name": t.name, "description": t.description, "parameters": t.input });
            if t.strict {
                f["strict"] = true.into();
            }
            json!({ "type": "function", "function": f })
        };
        body["tools"] = ask.tools.iter().map(tool).collect();
    }
    if let Some(s) = &ask.schema {
        body["response_format"] = json!({ "type": "json_schema", "json_schema": { "name": "answer", "schema": s, "strict": true } });
    }
    Ok(body)
}

#[derive(Default)]
struct Call {
    id: String,
    name: String,
    input: String,
    extra: Option<Value>,
}

#[derive(Default)]
pub(super) struct Reply {
    text: String,
    calls: Vec<Call>,
    refused: bool,
    tools: bool,
    /// Text that may be the model's reasoning: see [`Reply::shown`].
    held: Option<String>,
}

const OPEN: &str = "<reasoning>";
const CLOSE: &str = "</reasoning>";

impl Reply {
    pub fn new(setting: &Setting) -> Self {
        Reply { held: setting.service.map(|_| String::new()), ..Default::default() }
    }

    /// Clouds put the reasoning of some models at the start of their text, as `<reasoning>..</reasoning>`.
    /// This returns what belongs to the answer.
    fn shown(&mut self, text: &str) -> String {
        let Some(held) = &mut self.held else { return text.to_owned() };
        held.push_str(text);
        while held.starts_with(OPEN) {
            let Some(end) = held.find(CLOSE) else { return String::new() };
            *held = held[end + CLOSE.len()..].to_owned();
        }
        if OPEN.starts_with(held.as_str()) {
            return String::new();
        }
        self.held.take().unwrap_or_default()
    }

    /// What was held back at the end of the answer and isn't reasoning after all.
    fn rest(&mut self) -> String {
        self.held.take().filter(|h| !h.starts_with(OPEN)).unwrap_or_default()
    }
}

impl Assemble for Reply {
    fn event(&mut self, data: Value, out: &mut Progress) -> Result<()> {
        if let Some(read) = data["usage"]["prompt_tokens"].as_u64() {
            out.usage.input = read;
            out.usage.cached = data["usage"]["prompt_tokens_details"]["cached_tokens"].as_u64().unwrap_or(0);
            // Gemini counts its thinking, which has a price too, only in the total
            let all = data["usage"]["total_tokens"].as_u64().unwrap_or(0).saturating_sub(read);
            out.usage.output = data["usage"]["completion_tokens"].as_u64().unwrap_or(0).max(all);
        }
        let choice = &data["choices"][0];
        let delta = &choice["delta"];
        if let Some(t) = delta["content"].as_str() {
            let t = self.shown(t);
            self.text.push_str(&t);
            out.text.push(t);
        }
        self.refused |= delta["refusal"].as_str().is_some_and(|r| !r.is_empty());
        for (position, c) in delta["tool_calls"].as_array().into_iter().flatten().enumerate() {
            let i = c["index"].as_u64().map_or(position, |i| i as usize);
            if i > self.calls.len() {
                return Err(Error::unavailable("the model's answer skips a tool call"));
            }
            if i == self.calls.len() {
                self.calls.push(Call::default());
            }
            let call = &mut self.calls[i];
            for (field, more) in [(&mut call.id, &c["id"]), (&mut call.name, &c["function"]["name"])] {
                if let Some(v) = more.as_str().filter(|_| field.is_empty()) {
                    *field = v.to_owned();
                }
            }
            if c["extra_content"][SIGNED].is_object() {
                call.extra = Some(c["extra_content"].clone());
            }
            call.input.push_str(c["function"]["arguments"].as_str().unwrap_or_default());
        }
        if let Some(why) = choice["finish_reason"].as_str() {
            let t = self.rest();
            self.text.push_str(&t);
            out.text.push(t);
            out.stop = Some(match why {
                _ if self.refused => Stop::Refused,
                // some servers say `stop` although they want tools
                "stop" | "tool_calls" if !self.calls.is_empty() => Stop::Tools,
                "stop" | "tool_calls" => Stop::End,
                "length" => Stop::Length,
                "content_filter" => Stop::Refused,
                other => Stop::Other(other.to_owned()),
            });
            self.tools = out.stop == Some(Stop::Tools);
        }
        Ok(())
    }

    fn parts(&mut self) -> Result<Vec<Part>> {
        let mut parts = Vec::new();
        if !self.text.is_empty() {
            parts.push(Part::Text { text: std::mem::take(&mut self.text) });
        }
        if self.tools {
            for c in self.calls.drain(..) {
                if let Some(extra) = c.extra {
                    parts.push(Part::Opaque { provider: SIGNED.into(), block: json!({ "call": c.id, "extra_content": extra }) });
                }
                parts.push(Part::ToolCall(ToolCall { input: input(&c.input)?, id: c.id, name: c.name }));
            }
        }
        Ok(parts)
    }
}

/// What the model wrote as the input of a tool; nothing for a tool without fields.
pub(super) fn input(text: &str) -> Result<Value> {
    if text.trim().is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_str(text).map_err(|e| Error::unavailable(format!("the model wrote a tool call that is not JSON: {e}")))
}

/// The answer of Titan, `{"embedding": [..]}`, or of Vertex AI, `{"predictions": [{"embeddings": {"values": [..]}}]}`.
pub(super) fn single_vector(body: &[u8]) -> Option<Vec<f32>> {
    let mut v: Value = serde_json::from_slice(body).ok()?;
    let vector = if v["embedding"].is_array() { v["embedding"].take() } else { v["predictions"][0]["embeddings"]["values"].take() };
    serde_json::from_value(vector).ok().filter(|v: &Vec<f32>| !v.is_empty())
}

/// Cloudflare's own format, without an index: `{"data": [[..], ..]}`.
pub(super) fn plain_vectors(body: &[u8], count: usize) -> std::result::Result<Vec<Vec<f32>>, String> {
    #[derive(serde::Deserialize)]
    struct List {
        data: Vec<Vec<f32>>,
    }
    let list: List = serde_json::from_slice(body).map_err(|e| format!("not a list of vectors: {e}"))?;
    if list.data.len() != count || list.data.iter().any(Vec::is_empty) {
        return Err(format!("{} vectors for {count} texts", list.data.len()));
    }
    Ok(list.data)
}

pub(super) fn vectors(body: &[u8], count: usize) -> std::result::Result<Vec<Vec<f32>>, String> {
    #[derive(serde::Deserialize)]
    struct Entry {
        index: Option<usize>,
        embedding: Vec<f32>,
    }
    #[derive(serde::Deserialize)]
    struct List {
        data: Vec<Entry>,
    }
    let list: List = serde_json::from_slice(body).map_err(|e| format!("not a list of vectors: {e}"))?;
    let mut out = vec![Vec::new(); count];
    for (position, e) in list.data.into_iter().enumerate() {
        *out.get_mut(e.index.unwrap_or(position)).ok_or("more vectors than texts")? = e.embedding;
    }
    if out.iter().any(Vec::is_empty) {
        return Err("fewer vectors than texts".into());
    }
    Ok(out)
}
