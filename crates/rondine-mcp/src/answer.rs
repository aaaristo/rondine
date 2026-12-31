use crate::{clean, MAX_TEXT_BYTES};
use base64::prelude::{Engine, BASE64_STANDARD};
use rondine::{Error, Result};
use rondine_models::File;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// What a tool returned. All of it is untrusted.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolAnswer {
    pub content: Vec<Content>,
    /// The answer as data, if the tool has one. It isn't checked against the tool's own schema.
    pub structured: Option<Value>,
    /// The tool says that it failed; the text has the reason.
    pub failed: bool,
}

/// A part of an answer.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Content {
    Text(String),
    /// An image, a sound or another file. A model can look at it with
    /// [`Turn::attach`](rondine_models::Turn::attach), if it reads that kind.
    File(File),
    /// Something the server has. It isn't fetched.
    Link { uri: String, name: String },
}

impl ToolAnswer {
    pub(crate) fn read(mut v: Value) -> Result<Self> {
        match v.get("resultType").map(|t| t.as_str().unwrap_or_default()) {
            None | Some("complete") => {}
            Some("input_required") => return Err(Error::invalid("the tool wants to ask its user something before it goes on, which isn't supported")),
            Some(_) => return Err(Error::unavailable("the tool's answer is of an unknown kind")),
        }
        let content = match v.get_mut("content").map(Value::take) {
            Some(Value::Array(parts)) => parts.into_iter().filter_map(part).collect(),
            _ => Vec::new(),
        };
        let structured = v.get_mut("structuredContent").map(Value::take);
        Ok(ToolAnswer { content, structured, failed: v["isError"] == true })
    }

    /// Everything as text for a model: without invisible characters, and with the middle left out if it is longer
    /// than [`MAX_TEXT_BYTES`]. Files are only mentioned.
    pub fn text(&self) -> String {
        let parts: Vec<String> = self
            .content
            .iter()
            .map(|c| match c {
                Content::Text(t) => t.clone(),
                Content::File(f) => format!("[a file of type {}, not shown]", f.media_type()),
                Content::Link { uri, name } => format!("[{name}: {uri}]"),
            })
            .collect();
        // a tool with data should repeat it as text, but not all do
        let has_text = self.content.iter().any(|c| matches!(c, Content::Text(_)));
        let data = self.structured.as_ref().filter(|_| !has_text).map(Value::to_string);
        clean::ends(&parts.into_iter().chain(data).collect::<Vec<_>>().join("\n"), MAX_TEXT_BYTES)
    }

    /// The answer as data: [`structured`](ToolAnswer::structured), or else the text, which older servers fill with
    /// JSON. An error if the tool failed.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        if self.failed {
            return Err(self.error());
        }
        let read = match (&self.structured, &self.content[..]) {
            (Some(v), _) => T::deserialize(v),
            (None, [Content::Text(t)]) => serde_json::from_str(t),
            _ => return Err(Error::unavailable("the tool's answer is not JSON")),
        };
        // the reason may repeat a part of the answer
        read.map_err(|_| Error::unavailable("the tool's answer is not the expected JSON"))
    }

    pub(crate) fn error(&self) -> Error {
        Error::invalid(match self.text() {
            t if t.is_empty() => "the tool failed without a reason".to_owned(),
            t => t,
        })
    }
}

fn part(mut p: Value) -> Option<Content> {
    let text = |v: &mut Value| match v.take() {
        Value::String(s) => s,
        _ => String::new(),
    };
    let file = |media_type: &str, data: &str| match BASE64_STANDARD.decode(data) {
        Ok(bytes) => Content::File(File::new(clean::short(media_type, 100), bytes)),
        Err(_) => Content::Text("[a file that can't be read]".into()),
    };
    match p["type"].as_str()? {
        "text" => Some(Content::Text(text(&mut p["text"]))),
        "image" | "audio" => Some(file(p["mimeType"].as_str().unwrap_or("application/octet-stream"), p["data"].as_str()?)),
        "resource" => match p["resource"]["text"].is_string() {
            true => Some(Content::Text(text(&mut p["resource"]["text"]))),
            false => Some(file(p["resource"]["mimeType"].as_str().unwrap_or("application/octet-stream"), p["resource"]["blob"].as_str()?)),
        },
        "resource_link" => Some(Content::Link { uri: text(&mut p["uri"]), name: text(&mut p["name"]) }),
        _ => None, // what is added later
    }
}
