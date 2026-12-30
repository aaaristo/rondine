use base64::prelude::{Engine, BASE64_STANDARD};
use rondine::{Error, Result};
use serde::{Deserialize, Serialize};

/// An image or a file for the model to look at: add it with [`Ask::attach`](crate::Ask::attach).
///
/// Every provider takes JPEG, PNG, GIF and WebP images, for models that can see. PDFs work with Claude, Gemini and
/// OpenAI's models, also on Azure; on Bedrock only with Claude, and not on Workers AI, where Rondine refuses them. Other servers may
/// ignore a PDF without an error, so try it. Text, such as `text/csv` or `application/json`, works with every model, because it is sent as text.
/// Convert other formats, such as Word documents, to one of these first.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct File {
    media_type: String,
    /// Base64, which is what all providers want.
    data: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

/// How a file goes to a model.
pub(crate) enum Content {
    Image,
    Pdf,
    Text(String),
}

impl File {
    /// `media_type` is what the bytes are, such as `image/png` or `application/pdf`.
    pub fn new(media_type: impl AsRef<str>, bytes: impl AsRef<[u8]>) -> Self {
        let media_type = match media_type.as_ref().split(';').next().unwrap_or_default().trim().to_ascii_lowercase() {
            t if t == "image/jpg" => "image/jpeg".to_owned(),
            t => t,
        };
        File { media_type, data: BASE64_STANDARD.encode(bytes), name: None }
    }

    /// The file's name, for models that are told about it.
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn media_type(&self) -> &str {
        &self.media_type
    }

    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    pub fn bytes(&self) -> Result<Vec<u8>> {
        BASE64_STANDARD.decode(&self.data).map_err(|e| Error::invalid(format!("the file is not valid Base64: {e}")))
    }

    pub(crate) fn base64(&self) -> &str {
        &self.data
    }

    pub(crate) fn data_url(&self) -> String {
        format!("data:{};base64,{}", self.media_type, self.data)
    }

    pub(crate) fn content(&self) -> Result<Content> {
        let t = self.media_type.as_str();
        let text = t.starts_with("text/") || t.ends_with("+json") || t.ends_with("+xml") || ["application/json", "application/xml", "application/yaml"].contains(&t);
        match t {
            "image/jpeg" | "image/png" | "image/gif" | "image/webp" => Ok(Content::Image),
            "application/pdf" => Ok(Content::Pdf),
            _ if text => {
                let text = String::from_utf8(self.bytes()?).map_err(|_| Error::invalid(format!("the file of type `{t}` is not UTF-8 text")))?;
                let name = self.name().unwrap_or(t);
                Ok(Content::Text(format!("File `{name}`:\n\n{text}\n\nEnd of file `{name}`.")))
            }
            _ => Err(Error::invalid(format!("models can't read files of type `{t}`: use a JPEG, PNG, GIF or WebP image, a PDF or text"))),
        }
    }
}

impl std::fmt::Debug for File {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("File").field("media_type", &self.media_type).field("name", &self.name).field("base64_len", &self.data.len()).finish()
    }
}
