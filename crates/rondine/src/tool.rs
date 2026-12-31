//! [`Tool`]: something the app offers to a language model, or to code that a model wrote.

use serde_json::Value;

/// Something a model, or code that it wrote, can ask the app to do.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Tool {
    pub name: String,
    pub description: String,
    /// The JSON Schema of what the tool gets: an object.
    pub input: Value,
    pub strict: bool,
}

impl Tool {
    /// `input` is the JSON Schema of what the tool gets: an object.
    pub fn new(name: impl Into<String>, description: impl Into<String>, input: Value) -> Self {
        Tool { name: name.into(), description: description.into(), input, strict: false }
    }
    /// Holds the model to the schema. Then every object in it needs `"additionalProperties": false` and
    /// all its fields under `required`.
    pub fn strict(mut self) -> Self {
        self.strict = true;
        self
    }
}
