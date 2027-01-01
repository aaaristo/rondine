//! One question, sent in the way its provider expects.

mod anthropic;
mod openai;

use crate::ask::{Answer, Answers, Ask, Piece, Stop, Usage};
use crate::sse::Reader;
use crate::turn::{Part, Role, Turn};
use crate::AnyModel;
use futures::StreamExt;
use rondine::fetch::FetchStream;
use rondine::http::{Method, StatusCode};
use rondine::limits::MAX_FETCH_TIMEOUT;
use rondine::{Ctx, Error, ErrorKind, Result};
use serde_json::Value;
use std::collections::VecDeque;
use std::time::Duration;

/// Requests that fail before their answer starts are sent this often.
const ATTEMPTS: u32 = 3;
/// A provider that wants a longer pause gets no second request.
const MAX_WAIT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Anthropic,
    OpenAi,
    /// Answers without a model: see [`crate::fake`].
    Fake,
}

/// `provider:model@address`, or `service:model` for a model of the target's own cloud.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Setting {
    kind: Kind,
    model: String,
    base: String,
    /// Somebody else's server with the same protocol.
    elsewhere: bool,
    /// The cloud's service, reached with the app's identity. `base` is only a path then.
    service: Option<&'static str>,
}

impl Setting {
    pub fn parse(text: &str) -> Result<Self> {
        let wrong = |why: String| Error::invalid(format!("`{text}` is not `provider:model` or `provider:model@https://address`: {why}"));
        if let Some(h) = rondine::hosted::parse(text) {
            if h.model.is_empty() || h.model.contains(char::is_whitespace) || h.model.contains("@http") {
                return Err(wrong(format!("after `{}:` there has to be a model, without an address", h.service)));
            }
            let (kind, model, base) = match h.service {
                "vertex" => vertex(h.model).ok_or_else(|| wrong("after the location there has to be a model".into()))?,
                "foundry" => match h.model.split_once('/') {
                    Some((resource, model)) if !resource.is_empty() && !model.is_empty() => {
                        let (kind, api) = if model.contains("claude") { (Kind::Anthropic, "anthropic") } else { (Kind::OpenAi, "openai") };
                        (kind, model.to_owned(), format!("/{resource}/{api}/v1"))
                    }
                    _ => return Err(wrong("it has to be `foundry:<resource>/<deployment>`".into())),
                },
                rondine::hosted::FAKE => (Kind::Fake, h.model.to_owned(), String::new()),
                "workers-ai" => (Kind::OpenAi, h.model.to_owned(), format!("/{}", h.model)),
                _ if h.model.contains("anthropic.") => (Kind::Anthropic, h.model.to_owned(), "/anthropic/v1".to_owned()),
                _ => (Kind::OpenAi, h.model.to_owned(), "/openai/v1".to_owned()),
            };
            return Ok(Setting { kind, model, base, elsewhere: false, service: Some(h.service) });
        }
        let (provider, rest) = text.split_once(':').ok_or_else(|| wrong("there is no provider".into()))?;
        let (kind, own) = match provider {
            "anthropic" => (Kind::Anthropic, "https://api.anthropic.com/v1"),
            "openai" => (Kind::OpenAi, "https://api.openai.com/v1"),
            _ => return Err(wrong(format!("the provider `{provider}` is not `anthropic`, `openai`, `bedrock`, `vertex`, `foundry` or `workers-ai`"))),
        };
        // some model names contain `@`, for example for a date
        let at = rest.find("@https://").or_else(|| rest.find("@http://"));
        let (model, base) = at.map_or((rest, own), |i| (&rest[..i], rest[i + 1..].trim_end_matches('/')));
        if model.is_empty() || model.contains(char::is_whitespace) {
            return Err(wrong("there is no model".into()));
        }
        Ok(Setting { kind, model: model.to_owned(), base: base.to_owned(), elsewhere: at.is_some(), service: None })
    }

    /// Whose blocks these are, and what [`Ask::option`] calls it.
    fn provider(&self) -> &'static str {
        match self.kind {
            Kind::Anthropic => "anthropic",
            Kind::OpenAi => "openai",
            Kind::Fake => "fake",
        }
    }

    /// Whether the server gives tool calls a signature that it wants back.
    fn signs_calls(&self) -> bool {
        self.service == Some("vertex") || self.host().ends_with(".googleapis.com")
    }

    fn host(&self) -> &str {
        let rest = self.base.split_once("://").map_or("", |(_, r)| r);
        rest.split(['/', ':']).next().unwrap_or_default()
    }

    pub(crate) fn name(&self) -> String {
        format!("{}:{}", self.service.unwrap_or(self.provider()), self.model)
    }
}

/// `location/model`, or only the model for the target's own region. The adapter puts its host and project in
/// front of the path, and the region unless the path starts with a location.
fn vertex(text: &str) -> Option<(Kind, String, String)> {
    let region = |l: &str| l.contains('-') && l.ends_with(|c: char| c.is_ascii_digit()) && l.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    let (at, model) = match text.split_once('/') {
        Some((l, model)) if ["global", "eu", "us"].contains(&l) || region(l) => (format!("/locations/{l}"), model),
        _ => (String::new(), text),
    };
    if model.is_empty() {
        return None;
    }
    if model.starts_with("claude-") {
        return Some((Kind::Anthropic, model.to_owned(), format!("{at}/publishers/anthropic/models/{model}:streamRawPredict")));
    }
    // models of others have their publisher in front
    let model = if model.contains('/') { model.to_owned() } else { format!("google/{model}") };
    Some((Kind::OpenAi, model, format!("{at}/endpoints/openapi")))
}

/// Puts an answer together from the provider's events.
trait Assemble: Send {
    fn event(&mut self, data: Value, out: &mut Progress) -> Result<()>;
    /// The parts of the answer, once `out.stop` is known.
    fn parts(&mut self) -> Result<Vec<Part>>;
}

#[derive(Default)]
struct Progress {
    text: Vec<String>,
    stop: Option<Stop>,
    usage: Usage,
    /// Nothing follows.
    complete: bool,
}

pub(crate) async fn stream(ask: Ask) -> Result<Answers> {
    let setting = ask.model.setting(&ask.ctx)?;
    if !ask.turns.last().is_some_and(|t| t.role == Role::User) {
        return Err(Error::invalid("a question to a model has to end with something the user says"));
    }
    if ask.turns.iter().any(|t| t.role == Role::Assistant && t.parts.iter().any(|p| matches!(p, Part::File(_)))) {
        return Err(Error::invalid("only the user's turns can have files"));
    }
    if setting.kind == Kind::Fake {
        return crate::fake::stream(ask, setting.name()).await;
    }
    let (path, mut body, assemble): (_, _, Box<dyn Assemble>) = match setting.kind {
        // the model's whole address
        Kind::Anthropic if setting.service == Some("vertex") => ("", anthropic::on_vertex(&ask, &setting)?, Box::<anthropic::Reply>::default()),
        Kind::Anthropic => ("/messages", anthropic::request(&ask, &setting)?, Box::<anthropic::Reply>::default()),
        Kind::OpenAi if setting.service == Some("workers-ai") => ("", openai::request(&ask, &setting)?, Box::new(openai::Reply::new(&setting))),
        Kind::OpenAi | Kind::Fake => ("/chat/completions", openai::request(&ask, &setting)?, Box::new(openai::Reply::new(&setting))),
    };
    for (_, name, value) in ask.options.iter().filter(|(p, ..)| p == setting.provider()) {
        body[name] = value.clone();
    }
    let started = ask.ctx.now();
    let res = send(&ask.ctx, &ask.model, &setting, path, &body, ask.pause).await?;
    let state = State { ctx: ask.ctx, model: setting.name(), res, reader: Reader::default(), assemble, progress: Progress::default(), ready: VecDeque::new(), over: false, started };
    Ok(futures::stream::unfold(state, |mut s| async move { s.next().await.map(|p| (p, s)) }).boxed())
}

struct State {
    ctx: Ctx,
    model: String,
    res: FetchStream,
    reader: Reader,
    assemble: Box<dyn Assemble>,
    progress: Progress,
    ready: VecDeque<Piece>,
    over: bool,
    started: rondine::Timestamp,
}

impl State {
    async fn next(&mut self) -> Option<Result<Piece>> {
        loop {
            if let Some(p) = self.ready.pop_front() {
                return Some(Ok(p));
            }
            if self.over {
                return None;
            }
            let events = match self.res.body.next().await {
                Some(Ok(chunk)) => self.reader.push(&chunk),
                Some(Err(e)) => return self.fail(e),
                None => {
                    self.over = true;
                    self.reader.end()
                }
            };
            for event in events {
                if let Err(e) = self.event(&event) {
                    return self.fail(e);
                }
            }
            if self.progress.complete || self.over {
                self.over = true;
                match self.done() {
                    Ok(answer) => self.ready.push_back(Piece::Done(answer)),
                    Err(e) => return self.fail(e),
                }
            }
        }
    }

    fn fail(&mut self, e: Error) -> Option<Result<Piece>> {
        self.over = true;
        self.ready.clear();
        Some(Err(e))
    }

    fn event(&mut self, data: &str) -> Result<()> {
        if self.progress.complete {
            return Ok(());
        }
        if data == "[DONE]" {
            self.progress.complete = true;
            return Ok(());
        }
        let data: Value = serde_json::from_str(data).map_err(|e| Error::unavailable(format!("{}: an event is not JSON: {e}", self.model)))?;
        if let Some(e) = data.get("error").filter(|e| !e.is_null()) {
            return Err(Error::unavailable(format!("{}: {}", self.model, reason(e))));
        }
        self.assemble.event(data, &mut self.progress)?;
        self.ready.extend(self.progress.text.drain(..).filter(|t| !t.is_empty()).map(Piece::Text));
        Ok(())
    }

    fn done(&mut self) -> Result<Answer> {
        let stop = self.progress.stop.clone().ok_or_else(|| Error::unavailable(format!("{}: the answer ended early", self.model)))?;
        let mut parts = self.assemble.parts()?;
        if stop != Stop::Tools {
            // possibly cut off in the middle, and it would need a result
            parts.retain(|p| !matches!(p, Part::ToolCall(_)));
        }
        let usage = self.progress.usage;
        let ms = self.ctx.now().as_millis() - self.started.as_millis();
        rondine::debug!(self.ctx, "model answered", model = self.model, ms = ms, input_tokens = usage.input, cached_tokens = usage.cached, output_tokens = usage.output);
        Ok(Answer { turn: Turn { role: Role::Assistant, parts }, stop, usage, model: self.model.clone() })
    }
}

fn reason(e: &Value) -> String {
    let field = |n: &str| e.get(n).and_then(Value::as_str);
    match (field("type"), field("message")) {
        (Some(t), Some(m)) => format!("{t}: {m}"),
        (None, Some(m)) => m.to_owned(),
        _ => e.to_string(),
    }
}

/// Sends the request until its answer starts, and turns an error status into an error.
async fn send(ctx: &Ctx, model: &AnyModel, setting: &Setting, path: &str, body: &Value, pause: Duration) -> Result<FetchStream> {
    let key = match model.key().filter(|_| setting.service.is_none()) {
        Some(name) => Some(ctx.secret(name).await?),
        None => None,
    };
    let mut attempt = 1;
    loop {
        let mut req = ctx.fetch(Method::POST, format!("{}{path}", setting.base)).json(body).timeout(pause.min(MAX_FETCH_TIMEOUT));
        if setting.kind == Kind::Anthropic && setting.service != Some("vertex") {
            req = req.header("anthropic-version", anthropic::VERSION);
        }
        if let Some(service) = setting.service {
            req = req.service(service);
        }
        if let Some(key) = &key {
            req = if setting.kind == Kind::Anthropic { req.header("x-api-key", key.trim()) } else { req.bearer(key.trim()) };
        }
        let sent = ctx.now();
        let (e, wait) = match req.stream().await {
            Ok(res) if res.status.is_success() => return Ok(res),
            Ok(res) => {
                let (status, wait) = (res.status, res.header_str("retry-after").and_then(|v| v.parse().ok()).map(Duration::from_secs));
                let text = res.collect().await.map(|r| r.text()).unwrap_or_default();
                (refused(&setting.name(), status, &text), wait)
            }
            // a whole pause is long enough, and the provider may be working on it
            Err(e) if ctx.now().as_millis() - sent.as_millis() >= pause.as_millis() as i64 => return Err(e),
            Err(e) => (e, None),
        };
        let wait = wait.unwrap_or(Duration::from_millis(500 * (1 << attempt) + (ctx.platform().random_u128() % 500) as u64));
        if e.kind() != ErrorKind::Unavailable || attempt == ATTEMPTS || wait > MAX_WAIT {
            return Err(e);
        }
        let after = ctx.now().as_millis() - sent.as_millis();
        rondine::warn!(ctx, "asking the model again", attempt = attempt, after_ms = after, wait_ms = wait.as_millis() as u64, error = e.to_string());
        attempt += 1;
        ctx.platform().pause(wait).await;
    }
}

/// `Unavailable` is worth another try. The rest is a mistake in the app or its settings, so what the provider
/// says goes to the log and not to the app's users.
fn refused(model: &str, status: StatusCode, body: &str) -> Error {
    let why = serde_json::from_str::<Value>(body).ok().and_then(|v| v.get("error").or_else(|| v.get(0)?.get("error")).or_else(|| v.get("message").map(|_| &v)).map(reason)).unwrap_or_else(|| body.chars().take(300).collect());
    let text = format!("{model} answered {}: {why}", status.as_u16());
    match status.as_u16() {
        408 | 409 | 429 | 500.. => Error::unavailable(text),
        413 => Error::limit_exceeded(text),
        _ => Error::internal(text),
    }
}

/// Requests for vectors at the same time.
const AT_ONCE: usize = 8;

/// Bedrock and Vertex AI have their own format for embeddings, with one text in a request: the address, and
/// the name of the field with the text.
fn one_by_one(setting: &Setting) -> Option<(String, &'static str)> {
    match setting.service? {
        "bedrock" => Some((format!("/model/{}/invoke", setting.model.replace(':', "%3A")), "inputText")),
        "vertex" => {
            let (publisher, model) = setting.model.split_once('/')?;
            let at = setting.base.strip_suffix("/endpoints/openapi")?;
            Some((format!("{at}/publishers/{publisher}/models/{model}:predict"), "content"))
        }
        _ => None,
    }
}

pub(crate) async fn embed(ctx: &Ctx, model: AnyModel, texts: Vec<String>) -> Result<Vec<Vec<f32>>> {
    let setting = model.setting(ctx)?;
    if texts.is_empty() {
        return Ok(Vec::new());
    }
    if setting.kind == Kind::Fake {
        return Err(Error::internal(format!("{}: `fake` has no vectors; in tests, answer with a fetch handler", model.var())));
    }
    if setting.kind == Kind::Anthropic {
        return Err(Error::internal(format!("{}: Anthropic has no embedding models", model.var())));
    }
    if let Some((url, field)) = one_by_one(&setting) {
        let known = field == "content" || setting.model.starts_with("amazon.titan-embed-text");
        if !known {
            return Err(Error::internal(format!("{}: on Bedrock, Rondine can only use Amazon's Titan text embedding models, not `{}`", model.var(), setting.model)));
        }
        let (setting, model) = (&Setting { base: url, ..setting }, &model);
        let each = texts.into_iter().map(|text| async move {
            let body = if field == "content" { serde_json::json!({ "instances": [{ "content": text }] }) } else { serde_json::json!({ "inputText": text }) };
            let res = send(ctx, model, setting, "", &body, Duration::from_secs(60)).await?.collect().await?;
            openai::single_vector(&res.body).ok_or_else(|| Error::unavailable(format!("{}: the answer has no vector", setting.name())))
        });
        let all: Vec<Result<Vec<f32>>> = futures::stream::iter(each).buffered(AT_ONCE).collect().await;
        return all.into_iter().collect();
    }
    if setting.service == Some("workers-ai") {
        let body = serde_json::json!({ "text": texts });
        let res = send(ctx, &model, &setting, "", &body, Duration::from_secs(60)).await?.collect().await?;
        return openai::plain_vectors(&res.body, texts.len()).map_err(|why| Error::unavailable(format!("{}: {why}", setting.name())));
    }
    let body = serde_json::json!({ "model": setting.model, "input": texts, "encoding_format": "float" });
    let res = send(ctx, &model, &setting, "/embeddings", &body, Duration::from_secs(60)).await?.collect().await?;
    openai::vectors(&res.body, texts.len()).map_err(|why| Error::unavailable(format!("{}: {why}", setting.name())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings() {
        let s = |t: &str| Setting::parse(t).map(|s| (s.name(), s.base, s.elsewhere));
        assert_eq!(s("anthropic:claude-opus-5-6").unwrap(), ("anthropic:claude-opus-5-6".into(), "https://api.anthropic.com/v1".into(), false));
        assert_eq!(s("openai:llama3.3:70b@http://localhost:11434/v1/").unwrap(), ("openai:llama3.3:70b".into(), "http://localhost:11434/v1".into(), true));
        assert_eq!(s("openai:a@20260101").unwrap().0, "openai:a@20260101");
        let v = |t: &str| s(t).map(|(name, base, _)| (name, base)).unwrap();
        let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        assert_eq!(v("vertex:gemini-3.8-flash"), pair("vertex:google/gemini-3.8-flash", "/endpoints/openapi"));
        assert_eq!(v("vertex:europe-west1/openai/gpt-oss-120b-maas"), pair("vertex:openai/gpt-oss-120b-maas", "/locations/europe-west1/endpoints/openapi"));
        assert_eq!(v("vertex:openai/gpt-oss-120b-maas").1, "/endpoints/openapi");
        assert_eq!(v("vertex:eu/claude-opus-5-6"), pair("vertex:claude-opus-5-6", "/locations/eu/publishers/anthropic/models/claude-opus-5-6:streamRawPredict"));
        assert_eq!(v("foundry:acme/gpt-next"), pair("foundry:gpt-next", "/acme/openai/v1"));
        assert_eq!(v("foundry:acme/claude-opus-5-6"), pair("foundry:claude-opus-5-6", "/acme/anthropic/v1"));
        assert_eq!(v("workers-ai:@cf/google/gemma"), pair("workers-ai:@cf/google/gemma", "/@cf/google/gemma"));
        for wrong in ["workers-ai:", "foundry:gpt", "foundry:/gpt", "vertex:", "vertex:eu/", "claude-opus-5-6", "mistral:x", "anthropic:", "openai:@https://example.com", "openai:a b"] {
            assert_eq!(s(wrong).unwrap_err().kind(), ErrorKind::Invalid, "{wrong}");
        }
    }
}
