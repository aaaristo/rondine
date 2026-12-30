use crate::File;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    User,
    Assistant,
}

/// What one side said. A conversation is a list of these; it can be saved in a table and continued later,
/// also with another model.
///
/// Send all of its turns, unchanged. Newer Claude models refuse a conversation in which something before their
/// own reasoning was left out or edited. To shorten one, keep only the text of the answers:
/// `Turn::assistant(turn.text())`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Turn {
    pub role: Role,
    pub parts: Vec<Part>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Part {
    Text { text: String },
    /// Something the user shows the model. Saved with its turn, it takes a third more than its own size.
    File(File),
    /// The model wants a tool to run.
    ToolCall(ToolCall),
    /// What the tool returned.
    ToolResult { id: String, content: String, failed: bool },
    /// Something that only its provider understands, such as the model's reasoning. It goes back to it
    /// unchanged, and not to others.
    Opaque { provider: String, block: Value },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub input: Value,
}

impl ToolCall {
    /// The input as the type the tool expects. Models make mistakes, so always read it like this.
    pub fn input<T: serde::de::DeserializeOwned>(&self) -> rondine::Result<T> {
        serde_json::from_value(self.input.clone()).map_err(|e| rondine::Error::invalid(format!("the input of `{}` does not fit: {e}", self.name)))
    }

    /// The part to answer it with: pass all results of one answer to [`Turn::results`].
    pub fn result(&self, content: impl Into<String>) -> Part {
        Part::ToolResult { id: self.id.clone(), content: content.into(), failed: false }
    }

    /// Tells the model that the tool failed, and why.
    pub fn failed(&self, why: impl Into<String>) -> Part {
        Part::ToolResult { id: self.id.clone(), content: why.into(), failed: true }
    }
}

impl Turn {
    pub fn user(text: impl Into<String>) -> Self {
        Turn { role: Role::User, parts: vec![Part::Text { text: text.into() }] }
    }
    pub fn assistant(text: impl Into<String>) -> Self {
        Turn { role: Role::Assistant, parts: vec![Part::Text { text: text.into() }] }
    }
    /// Adds an image or a file, in front of the text, where models read it best. Only the user's turns can have
    /// one. A turn with tool results can too: that is how a tool shows something to the model.
    pub fn attach(mut self, file: File) -> Self {
        let at = self.parts.iter().position(|p| matches!(p, Part::Text { .. })).unwrap_or(self.parts.len());
        self.parts.insert(at, Part::File(file));
        self
    }
    /// The results of every tool call of the last answer.
    pub fn results(results: impl IntoIterator<Item = Part>) -> Self {
        Turn { role: Role::User, parts: results.into_iter().collect() }
    }
    /// All text in it.
    pub fn text(&self) -> String {
        self.parts.iter().filter_map(|p| if let Part::Text { text } = p { Some(text.as_str()) } else { None }).collect()
    }
}
