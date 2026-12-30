//! Anthropic's Messages API.

use super::{Assemble, Progress, Setting};
use crate::ask::{Ask, Stop};
use crate::file::Content;
use crate::turn::{Part, Role, ToolCall};
use rondine::{Error, Result};
use serde_json::{json, Map, Value};

pub(super) const VERSION: &str = "2026-10-21";
/// The API needs a limit. All current models can write this much.
const MAX_TOKENS: u32 = 64_000;

pub(super) fn request(ask: &Ask, setting: &Setting) -> Result<Value> {
    let block = |p: &Part| Ok(match p {
        Part::Text { text } if text.is_empty() => None, // not allowed
        Part::Text { text } => Some(json!({ "type": "text", "text": text })),
        Part::File(f) => Some(match f.content()? {
            Content::Text(text) => json!({ "type": "text", "text": text }),
            image_or_pdf => {
                let kind = if matches!(image_or_pdf, Content::Pdf) { "document" } else { "image" };
                json!({ "type": kind, "source": { "type": "base64", "media_type": f.media_type(), "data": f.base64() } })
            }
        }),
        Part::ToolCall(c) => Some(json!({ "type": "tool_use", "id": c.id, "name": c.name, "input": c.input })),
        Part::ToolResult { id, content, failed } => Some(json!({ "type": "tool_result", "tool_use_id": id, "content": content, "is_error": failed })),
        Part::Opaque { provider, block } => (provider == setting.provider()).then(|| block.clone()),
    });
    let messages: Vec<Value> = ask
        .turns
        .iter()
        .map(|t| Ok((if t.role == Role::User { "user" } else { "assistant" }, t.parts.iter().filter_map(|p| block(p).transpose()).collect::<Result<Vec<_>>>()?)))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .filter(|(_, content)| !content.is_empty())
        .map(|(role, content)| json!({ "role": role, "content": content }))
        .collect();
    let mut body = json!({ "model": setting.model, "max_tokens": ask.max_tokens.unwrap_or(MAX_TOKENS), "messages": messages, "stream": true });
    if let Some(s) = &ask.system {
        body["system"] = s.as_str().into();
    }
    if !ask.tools.is_empty() {
        let tool = |t: &crate::Tool| {
            let mut v = json!({ "name": t.name, "description": t.description, "input_schema": t.input });
            if t.strict {
                v["strict"] = true.into();
            }
            v
        };
        body["tools"] = ask.tools.iter().map(tool).collect();
    }
    let mut output = Map::new();
    if let Some(e) = ask.effort {
        output.insert("effort".into(), e.name().into());
    }
    if let Some(s) = &ask.schema {
        output.insert("format".into(), json!({ "type": "json_schema", "schema": s }));
    }
    if !output.is_empty() {
        body["output_config"] = output.into();
    }
    Ok(body)
}

/// Vertex AI has the model in the address, and the version in the body.
pub(super) fn on_vertex(ask: &Ask, setting: &Setting) -> Result<Value> {
    let mut body = request(ask, setting)?;
    if let Some(b) = body.as_object_mut() {
        b.remove("model");
        b.insert("anthropic_version".into(), VERSION.into());
    }
    Ok(body)
}

#[derive(Default)]
pub(super) struct Reply {
    /// The blocks as they came, and the JSON of a tool's input while it is written.
    blocks: Vec<(Value, String)>,
    tools: bool,
}

impl Assemble for Reply {
    fn event(&mut self, data: Value, out: &mut Progress) -> Result<()> {
        match data["type"].as_str().unwrap_or_default() {
            "message_start" => usage(&data["message"]["usage"], out),
            "content_block_start" => {
                let block = data["content_block"].clone();
                out.text.extend(block["text"].as_str().map(str::to_owned));
                self.blocks.push((block, String::new()));
            }
            "content_block_delta" => {
                let i = data["index"].as_u64().unwrap_or(u64::MAX) as usize;
                let Some((block, input)) = self.blocks.get_mut(i) else {
                    return Err(Error::unavailable("the model's answer has a part without a start"));
                };
                let delta = &data["delta"];
                let mut append = |name: &str| {
                    let more = delta[name].as_str().unwrap_or_default();
                    block[name] = (block[name].as_str().unwrap_or_default().to_owned() + more).into();
                    more.to_owned()
                };
                match delta["type"].as_str().unwrap_or_default() {
                    "text_delta" => out.text.push(append("text")),
                    "thinking_delta" => drop(append("thinking")),
                    "signature_delta" => drop(append("signature")),
                    "input_json_delta" => input.push_str(delta["partial_json"].as_str().unwrap_or_default()),
                    _ => {}
                }
            }
            "message_delta" => {
                usage(&data["usage"], out);
                if let Some(why) = data["delta"]["stop_reason"].as_str() {
                    out.stop = Some(match why {
                        "end_turn" | "stop_sequence" => Stop::End,
                        "tool_use" => Stop::Tools,
                        "max_tokens" | "model_context_window_exceeded" => Stop::Length,
                        "refusal" => Stop::Refused,
                        other => Stop::Other(other.to_owned()),
                    });
                    self.tools = why == "tool_use";
                }
            }
            "message_stop" => out.complete = true,
            _ => {} // `ping`, and what is added later
        }
        Ok(())
    }

    fn parts(&mut self) -> Result<Vec<Part>> {
        let mut parts = Vec::new();
        for (block, input) in self.blocks.drain(..) {
            let text = |n: &str| block[n].as_str().unwrap_or_default().to_owned();
            match block["type"].as_str().unwrap_or_default() {
                "text" if text("text").is_empty() => {}
                "text" => parts.push(Part::Text { text: text("text") }),
                "tool_use" if !self.tools => {}
                "tool_use" => parts.push(Part::ToolCall(ToolCall { id: text("id"), name: text("name"), input: super::openai::input(&input)? })),
                _ => parts.push(Part::Opaque { provider: "anthropic".into(), block }),
            }
        }
        Ok(parts)
    }
}

fn usage(u: &Value, out: &mut Progress) {
    let n = |name: &str| u[name].as_u64();
    if let Some(new) = n("input_tokens") {
        out.usage.cached = n("cache_read_input_tokens").unwrap_or(0);
        out.usage.input = new + out.usage.cached + n("cache_creation_input_tokens").unwrap_or(0);
    }
    if let Some(written) = n("output_tokens") {
        out.usage.output = written;
    }
}
