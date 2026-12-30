use crate::provider::{self, Setting};
use crate::turn::{Part, Role, ToolCall, Turn};
use crate::{File, Model};
use futures::stream::BoxStream;
use futures::StreamExt;
use rondine::limits::MAX_FETCH_TIMEOUT;
use rondine::{BoxFuture, Ctx, Error, ErrorKind, Result};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::future::{Future, IntoFuture};
use std::time::Duration;

/// How much a model thinks before it answers. Models without this setting ignore it or refuse the request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effort {
    Low,
    Medium,
    High,
    XHigh,
    Max,
}

impl Effort {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Effort::Low => "low",
            Effort::Medium => "medium",
            Effort::High => "high",
            Effort::XHigh => "xhigh",
            Effort::Max => "max",
        }
    }
}

/// Something the model can ask the app to do.
#[derive(Debug, Clone)]
pub struct Tool {
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) input: Value,
    pub(crate) strict: bool,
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

/// A question being built by [`ModelCtx::model`](crate::ModelCtx::model): `.await` it for the whole answer, or
/// call [`stream`](Ask::stream).
#[derive(Clone)]
pub struct Ask {
    pub(crate) ctx: Ctx,
    pub(crate) model: Model,
    pub(crate) system: Option<String>,
    pub(crate) turns: Vec<Turn>,
    pub(crate) tools: Vec<Tool>,
    pub(crate) schema: Option<Value>,
    pub(crate) effort: Option<Effort>,
    pub(crate) max_tokens: Option<u32>,
    pub(crate) options: Vec<(String, String, Value)>,
    pub(crate) pause: Duration,
}

impl Ask {
    pub(crate) fn new(ctx: Ctx, model: Model) -> Self {
        let pause = Duration::from_secs(120).min(MAX_FETCH_TIMEOUT);
        Ask { ctx, model, system: None, turns: Vec::new(), tools: Vec::new(), schema: None, effort: None, max_tokens: None, options: Vec::new(), pause }
    }
    /// What the model should know and how it should behave, apart from the conversation.
    pub fn system(mut self, text: impl Into<String>) -> Self {
        self.system = Some(text.into());
        self
    }
    /// Adds something the user says.
    pub fn user(self, text: impl Into<String>) -> Self {
        self.turn(Turn::user(text))
    }
    /// Shows the model an image or a file, together with what the user said last:
    /// `.user("What does it cost?").attach(File::new("application/pdf", bytes))`. Call it again for more.
    pub fn attach(mut self, file: File) -> Self {
        let turn = match self.turns.pop_if(|t| t.role == Role::User) {
            Some(t) => t,
            None => Turn { role: Role::User, parts: Vec::new() },
        };
        self.turn(turn.attach(file))
    }
    pub fn turn(mut self, turn: Turn) -> Self {
        self.turns.push(turn);
        self
    }
    /// Adds the conversation so far.
    pub fn turns(mut self, turns: impl IntoIterator<Item = Turn>) -> Self {
        self.turns.extend(turns);
        self
    }
    /// Lets the model ask for a tool. See [`Ask::run`].
    pub fn tool(mut self, tool: Tool) -> Self {
        self.tools.push(tool);
        self
    }
    /// The answer has to be JSON that fits this JSON Schema: read it with [`Answer::json`]. Every object in it
    /// needs `"additionalProperties": false` and all its fields under `required`.
    pub fn schema(mut self, schema: Value) -> Self {
        self.schema = Some(schema);
        self
    }
    pub fn effort(mut self, effort: Effort) -> Self {
        self.effort = Some(effort);
        self
    }
    /// The most the model may write, its thinking included. An answer that needs more is cut off
    /// ([`Stop::Length`]).
    pub fn max_tokens(mut self, tokens: u32) -> Self {
        self.max_tokens = Some(tokens);
        self
    }
    /// A field of the request that only one provider has. Others don't get it:
    /// `.option("anthropic", "cache_control", json!({"type": "ephemeral"}))`.
    pub fn option(mut self, provider: impl Into<String>, name: impl Into<String>, value: Value) -> Self {
        self.options.push((provider.into(), name.into(), value));
        self
    }
    /// The longest silence, before and during the answer. 2 minutes if not set, and at most
    /// [`MAX_FETCH_TIMEOUT`].
    pub fn timeout(mut self, d: Duration) -> Self {
        self.pause = d;
        self
    }

    /// The answer while it is written. The last item is [`Piece::Done`]; after an error nothing follows.
    pub async fn stream(self) -> Result<Answers> {
        provider::stream(self).await
    }

    /// Asks, runs the tools the model wants with `tool`, all calls of one answer at the same time, and goes on
    /// until it answers without any. Returns that answer and the turns that led to it, which a conversation
    /// needs to continue. After `max` answers that all want tools it gives up.
    ///
    /// An error of `tool` goes to the model, so that it can try something else; the details of an
    /// [internal](ErrorKind::Internal) one stay in the log. Tools run without asking anybody: check their
    /// input, and write your own loop with [`Answer::tool_calls`] if a person has to approve something.
    pub async fn run<F, Fut>(mut self, max: usize, tool: F) -> Result<(Answer, Vec<Turn>)>
    where
        F: Fn(ToolCall) -> Fut + Send + Sync,
        Fut: Future<Output = Result<String>> + Send,
    {
        let before = self.turns.len();
        for _ in 0..max {
            let answer = self.clone().await?;
            self.turns.push(answer.turn.clone());
            let calls = answer.tool_calls();
            if calls.is_empty() {
                return Ok((answer, self.turns.split_off(before)));
            }
            let results = futures::future::join_all(calls.iter().map(|c| tool(c.clone()))).await;
            let results: Vec<Part> = calls
                .iter()
                .zip(results)
                .map(|(call, done)| match done {
                    Ok(content) => call.result(content),
                    Err(e) if e.kind() == ErrorKind::Internal => {
                        rondine::error!(self.ctx, "a tool failed", tool = call.name, error = e.to_string());
                        call.failed("The tool failed.")
                    }
                    Err(e) => call.failed(e.to_string()),
                })
                .collect();
            self.turns.push(Turn::results(results));
        }
        Err(Error::limit_exceeded(format!("the model still wants tools after {max} answers")))
    }
}

impl IntoFuture for Ask {
    type Output = Result<Answer>;
    type IntoFuture = BoxFuture<'static, Result<Answer>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut pieces = self.stream().await?;
            while let Some(piece) = pieces.next().await {
                if let Piece::Done(answer) = piece? {
                    return Ok(answer);
                }
            }
            Err(Error::unavailable("the answer ended early"))
        })
    }
}

/// A part of an answer that is being written.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Piece {
    /// The next bit of text.
    Text(String),
    /// The complete answer.
    Done(Answer),
}

/// A streamed answer, from [`Ask::stream`]. Dropping it ends the request to the model.
pub type Answers = BoxStream<'static, Result<Piece>>;

/// Why the model stopped writing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Stop {
    /// It had finished.
    End,
    /// It wants tools to run: [`Answer::tool_calls`].
    Tools,
    /// The answer is cut off, by [`Ask::max_tokens`] or the model's own limit.
    Length,
    /// The model or its provider declined.
    Refused,
    Other(String),
}

/// Tokens, as the provider counted them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    /// All that the model read, including `cached`.
    pub input: u64,
    /// What it read from the provider's cache, usually at a lower price.
    pub cached: u64,
    /// All that it wrote, including what it thought.
    pub output: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    /// To continue the conversation, add this to it.
    pub turn: Turn,
    pub stop: Stop,
    pub usage: Usage,
    /// The setting that answered, such as `anthropic:claude-opus-5-6`.
    pub model: String,
}

impl Answer {
    fn finished(&self) -> Result<()> {
        match &self.stop {
            Stop::End | Stop::Tools => Ok(()),
            Stop::Length => Err(Error::limit_exceeded("the model's answer was cut off: raise max_tokens")),
            Stop::Refused => Err(Error::invalid("the model declined to answer")),
            Stop::Other(why) => Err(Error::unavailable(format!("the model stopped early: {why}"))),
        }
    }

    /// The text of a finished answer. An error if it was cut off or declined; what there is of it is in
    /// `turn.text()`.
    pub fn text(&self) -> Result<String> {
        self.finished()?;
        Ok(self.turn.text())
    }

    /// The answer to a question with a [schema](Ask::schema).
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        self.finished()?;
        let last = self.turn.parts.iter().rev().find_map(|p| if let Part::Text { text } = p { Some(text) } else { None });
        let text = last.map_or("", |t| t);
        // gpt-oss on Bedrock sometimes writes a word before the JSON: `You{"city": ..}`
        let inner = || text.get(text.find(['{', '['])?..=text.rfind(['}', ']'])?);
        let read = serde_json::from_str(text).or_else(|e| inner().and_then(|t| serde_json::from_str(t).ok()).ok_or(e));
        read.map_err(|e| Error::unavailable(format!("the model's answer is not the expected JSON: {e}")))
    }

    /// The tools the model wants to run. Empty unless it stopped for that, so a call is always complete.
    pub fn tool_calls(&self) -> Vec<ToolCall> {
        if self.stop != Stop::Tools {
            return Vec::new();
        }
        self.turn.parts.iter().filter_map(|p| if let Part::ToolCall(c) = p { Some(c.clone()) } else { None }).collect()
    }
}

impl std::fmt::Debug for Ask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ask").field("model", &self.model).field("turns", &self.turns.len()).finish_non_exhaustive()
    }
}

/// The setting of `model` in this environment.
pub(crate) fn setting(ctx: &Ctx, model: Model) -> Result<Setting> {
    let var = model.var();
    let text = ctx.var(&var).ok_or_else(|| Error::internal(format!("model `{}` is not registered: add it to `App::models`", model.name)))?;
    Setting::parse(&text).map_err(|e| Error::internal(format!("{var}: {}", e.message())))
}
