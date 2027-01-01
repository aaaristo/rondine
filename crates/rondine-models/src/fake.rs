//! `fake:any`: answers without a model, so that an app can be tried with `rondine start` and without a key.

use crate::testing::{Said, Say};
use crate::{Answer, Answers, Ask, Part, Piece, Role, Stop, ToolCall, Turn};
use futures::StreamExt;
use rondine::fetch::FetchRequest;
use rondine::http::Method;
use rondine::Result;
use serde_json::{json, Value};

pub(crate) async fn stream(ask: Ask, model: String) -> Result<Answers> {
    // only a local target agrees: nobody should get such an answer from an app in the cloud
    let may_i = FetchRequest { method: Method::GET, url: "/".into(), headers: Default::default(), body: Default::default(), timeout: ask.pause, follow_redirects: false, service: None, confidential: false, public_only: false };
    ask.ctx.platform().authorize(rondine::hosted::FAKE, may_i).await?;
    let say = say(&ask);
    let id = |i: usize| format!("fake-{}-{i}", ask.turns.len());
    let parts: Vec<Part> = say
        .parts
        .iter()
        .enumerate()
        .map(|(i, p)| match p {
            Said::Text(text) => Part::Text { text: text.clone() },
            Said::Tool(name, input) => Part::ToolCall(ToolCall { id: id(i), name: name.clone(), input: input.clone() }),
        })
        .collect();
    let stop = if parts.iter().any(|p| matches!(p, Part::ToolCall(_))) { Stop::Tools } else { Stop::End };
    // word by word, as a model writes
    let mut pieces: Vec<Result<Piece>> = Vec::new();
    for p in &parts {
        if let Part::Text { text } = p {
            pieces.extend(text.split_inclusive(' ').map(|w| Ok(Piece::Text(w.to_owned()))));
        }
    }
    pieces.push(Ok(Piece::Done(Answer { turn: Turn { role: Role::Assistant, parts }, stop, usage: say.usage, model })));
    Ok(futures::stream::iter(pieces).boxed())
}

fn say(ask: &Ask) -> Say {
    let last = ask.turns.last().map_or(&[][..], |t| &t.parts);
    let text = ask.turns.last().map(Turn::text).unwrap_or_default();
    let calls: Vec<Said> = text.lines().filter_map(|l| wish(ask, l)).collect();
    let results: Vec<&str> = last.iter().filter_map(|p| if let Part::ToolResult { content, .. } = p { Some(content.as_str()) } else { None }).collect();
    if !calls.is_empty() {
        let mut say = Say::text("");
        say.parts = calls;
        return say;
    }
    match &ask.schema {
        Some(s) => Say::json(&example(s, s, 0)),
        None if !results.is_empty() => Say::text(format!("The tool answered: {}", results.join("\n"))),
        None => Say::text(format!("This is a fake answer to: {text}")),
    }
}

/// `/find_order {"id": 7}`, if the app offers `find_order`.
fn wish(ask: &Ask, line: &str) -> Option<Said> {
    let line = line.trim().strip_prefix('/')?;
    let (name, input) = line.split_once(char::is_whitespace).unwrap_or((line, "{}"));
    let input: Value = serde_json::from_str(input.trim()).ok()?;
    ask.tools.iter().any(|t| t.name == name).then(|| Said::Tool(name.to_owned(), input))
}

/// The smallest value that fits a JSON Schema, as far as its usual words go.
fn example(s: &Value, root: &Value, depth: usize) -> Value {
    if depth > 16 {
        return Value::Null;
    }
    let of = |s: &Value| example(s, root, depth + 1);
    if let Some(at) = s["$ref"].as_str().and_then(|r| r.strip_prefix('#')) {
        return root.pointer(at).map_or(Value::Null, of);
    }
    if let Some(v) = s.get("const").or_else(|| s["enum"].get(0)) {
        return v.clone();
    }
    if let Some(one) = ["anyOf", "oneOf", "allOf"].iter().find_map(|n| s[n].get(0)) {
        return of(one);
    }
    let kind = s["type"].as_str().or_else(|| s["type"][0].as_str()).unwrap_or(if s["properties"].is_object() { "object" } else { "" });
    match kind {
        "object" => {
            let required = |n: &String| s["required"].as_array().is_some_and(|r| r.iter().any(|x| x == n));
            s["properties"].as_object().into_iter().flatten().filter(|(n, _)| required(n)).map(|(n, p)| (n.clone(), of(p))).collect::<serde_json::Map<_, _>>().into()
        }
        "array" => vec![of(&s["items"]); s["minItems"].as_u64().unwrap_or(0).min(100) as usize].into(),
        "string" => "fake".into(),
        "integer" | "number" => s.get("minimum").cloned().unwrap_or(json!(0)),
        "boolean" => false.into(),
        _ => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_smallest_answer() {
        let s = json!({
            "type": "object",
            "properties": {
                "who": { "enum": ["ada", "bob"] }, "n": { "type": "integer", "minimum": 3 }, "why": { "type": "string" }, "ok": { "type": "boolean" },
                "list": { "type": "array", "minItems": 2, "items": { "$ref": "#/$defs/Item" } }, "none": { "type": "array" },
                "maybe": { "type": ["null", "string"] }, "left_out": { "type": "string" },
            },
            "required": ["who", "n", "why", "ok", "list", "none", "maybe"],
            "$defs": { "Item": { "type": "object", "properties": { "self": { "anyOf": [{ "const": 7 }] } }, "required": ["self"] } },
        });
        assert_eq!(example(&s, &s, 0), json!({ "who": "ada", "n": 3, "why": "fake", "ok": false, "list": [{ "self": 7 }, { "self": 7 }], "none": [], "maybe": null }));
        let endless = json!({ "$ref": "#" });
        assert_eq!(example(&endless, &endless, 0), Value::Null);
    }
}
