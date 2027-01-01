//! Endpoints that are also tools for others, and endpoints that need the whole app to answer. The protocol is in the crate
//! `rondine-mcp`; here is only what it needs from the core.

use super::{App, EndpointDef};
use crate::ctx::Ctx;
use crate::http::{header, ApiError, Body, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use crate::log::{Level, Line};
use crate::sign_in::{TakesUser, User};
use crate::BoxFuture;
use futures::future::{select, Either};
use futures::StreamExt;
use serde::Serialize;
use serde_json::{Map, Value};
use std::time::Duration;

/// What `mcp(..)` in `#[endpoint]` says: others may use the endpoint as a tool.
#[derive(Debug, Clone, Serialize)]
pub struct EndpointTool {
    pub name: &'static str,
    /// The name for people.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<&'static str>,
    pub description: &'static str,
    pub hints: Hints,
    /// Descriptions of single inputs, which win over those in the schema.
    #[serde(skip)]
    pub described: &'static [(&'static str, &'static str)],
    #[serde(skip)]
    pub inputs: fn() -> Inputs,
}

/// What a tool does, as far as the app says it. They are only hints, and protect nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Hints {
    /// Changes nothing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
    /// May change or delete what is there, and not only add to it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub destructive: Option<bool>,
    /// A second call with the same input changes nothing more.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotent: Option<bool>,
    /// Touches something outside the app.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_world: Option<bool>,
}

impl Hints {
    /// What the method says. It leaves out what it can't know: the careful assumption applies then.
    #[doc(hidden)]
    pub fn of(method: &Method) -> Self {
        let yes = |on: bool| on.then_some(true);
        Hints { read_only: yes([Method::GET, Method::HEAD].contains(method)), idempotent: yes([Method::PUT, Method::DELETE].contains(method)), ..Default::default() }
    }
}

/// Where the inputs of a tool go in the request, each with its JSON Schema.
#[doc(hidden)]
#[derive(Debug, Clone, Default)]
pub struct Inputs {
    /// Parameters of the path, in the order of the route.
    pub path: Vec<(&'static str, Value)>,
    /// An object for the query string.
    pub query: Option<Value>,
    /// An object for the JSON body.
    pub body: Option<Value>,
    /// What the schemas refer to in `#/$defs/`.
    pub definitions: Map<String, Value>,
}

/// Answers requests with the help of the whole app, and checks the user by itself.
#[doc(hidden)]
pub trait AppHandler: Send + Sync {
    /// What is wrong with the app for it.
    fn problems(&self, app: &App) -> Vec<String>;
    fn handle<'a>(&'a self, app: &'a App, ctx: &'a Ctx, req: RawRequest) -> BoxFuture<'a, RawResponse>;
}

/// The largest answer of an endpoint that was called as a tool.
#[doc(hidden)]
pub const MAX_TOOL_ANSWER: usize = 1024 * 1024;

/// What the headers say about the request around the call, and not about the call.
const AROUND: [header::HeaderName; 9] = [
    header::ACCEPT, header::CONTENT_TYPE, header::CONTENT_LENGTH, header::CONTENT_ENCODING, header::TRANSFER_ENCODING, header::RANGE, header::IF_MATCH,
    header::IF_NONE_MATCH, header::IF_MODIFIED_SINCE,
];

impl App {
    /// The endpoints that are tools.
    #[doc(hidden)]
    pub fn tools(&self) -> impl Iterator<Item = (&EndpointDef, &EndpointTool)> {
        self.endpoints.iter().filter_map(|e| e.tool.as_ref().map(|t| (e, t)))
    }

    /// Whose token a request has, or the answer if it has no good one.
    #[doc(hidden)]
    pub async fn signed_in(&self, ctx: &Ctx, req: &RawRequest) -> Result<Option<User>, Box<RawResponse>> {
        self.sign_in.check(ctx, req, TakesUser::Required).await
    }

    /// Calls an endpoint that is a tool, with the same checks as over HTTP, for the sender of `around`. It isn't routed: with the
    /// right value for a parameter, the path may be that of another endpoint. The answer is complete.
    #[doc(hidden)]
    pub async fn call_tool(&self, ctx: &Ctx, e: &EndpointDef, around: &RawRequest, params: Vec<(String, String)>, query: Option<String>, body: Option<Value>) -> RawResponse {
        let mut req = around.clone();
        (req.method, req.query, req.body) = (e.method.clone(), query, Default::default());
        let encoded = e.path.split('/').map(|seg| {
            let value = seg.strip_prefix('{').and_then(|n| n.strip_suffix('}')).and_then(|n| params.iter().find(|(k, _)| k == n));
            value.map_or_else(|| seg.to_owned(), |(_, v)| percent_encode(v))
        });
        req.path = encoded.collect::<Vec<_>>().join("/");
        req.headers = around.headers.iter().filter(|(k, _)| !AROUND.contains(k) && !k.as_str().starts_with("mcp-") && *k != "last-event-id").map(|(k, v)| (k.clone(), v.clone())).collect();
        if let Some(b) = body {
            req = req.json(&b);
        }
        let started = ctx.now();
        // the request around it may take as long as the slowest tool
        let own = &ctx.until(started + e.timeout.min(ctx.time_left()));
        let done = Box::pin(async {
            let res = self.run(own, e, req, params).await;
            complete(res).await
        });
        let res = match select(done, ctx.platform().sleep(e.timeout)).await {
            Either::Left((res, _)) => res,
            Either::Right(_) => ApiError::new(StatusCode::GATEWAY_TIMEOUT, super::too_late(e.timeout)).into_response(),
        };
        if ctx.logs(Level::Info) {
            let line = Line::new(ctx, Level::Info, format!("{} {}", e.method, e.path)).field("kind", "tool").field("tool", e.tool.as_ref().map_or(e.name, |t| t.name));
            ctx.write(line.field("status", &res.status.as_u16()).field("ms", &super::work::elapsed(ctx, started)));
        }
        res
    }
}

/// Reads an answer that arrives in pieces.
async fn complete(mut res: RawResponse) -> RawResponse {
    let too_large = || ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, format!("the answer is larger than {} MB", MAX_TOOL_ANSWER / 1024 / 1024)).into_response();
    let mut stream = match res.body {
        Body::Full(ref b) => return if b.len() > MAX_TOOL_ANSWER { too_large() } else { res },
        Body::Stream(s) => s,
    };
    let mut all = Vec::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(c) if all.len() + c.len() > MAX_TOOL_ANSWER => return too_large(),
            Ok(c) => all.extend_from_slice(&c),
            Err(e) => return ApiError::from(crate::Error::internal(format!("the answer broke off: {}", e.message()))).into_response(),
        }
    }
    res.body = all.into();
    res
}

/// One segment of a path.
fn percent_encode(s: &str) -> String {
    let keep = |b: u8| b.is_ascii_alphanumeric() || b"-_.~".contains(&b);
    s.bytes().map(|b| if keep(b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}

pub(super) fn check(app: &App) -> Vec<String> {
    let mut errs = Vec::new();
    let served = app.endpoints.iter().any(|e| matches!(e.handler, super::handlers::Handler::OfApp(_)));
    let mut names = std::collections::HashSet::new();
    for (e, t) in app.tools() {
        let valid = |b: u8| b.is_ascii_alphanumeric() || b"_-.".contains(&b);
        if !(1..=128).contains(&t.name.len()) || !t.name.bytes().all(valid) {
            errs.push(format!("tool `{}`: the name has 1 to 128 characters of [A-Za-z0-9_.-]", t.name));
        }
        if !names.insert(t.name) {
            errs.push(format!("two tools are named `{}`", t.name));
        }
        if t.description.trim().is_empty() {
            errs.push(format!("tool `{}` has no description", t.name));
        }
        if e.user != TakesUser::Required {
            errs.push(format!("endpoint `{}` is a tool, so it has to take a `User`", e.name));
        }
        if t.hints.read_only == Some(true) && t.hints.destructive == Some(true) {
            errs.push(format!("tool `{}` can't be both `read_only` and `destructive`", t.name));
        }
        if !served {
            errs.push(format!("endpoint `{}` is a tool, but the app has no `.mcp_server(\"/mcp\")` of the crate `rondine-mcp`", e.name));
        }
    }
    for e in &app.endpoints {
        if let super::handlers::Handler::OfApp(h) = &e.handler {
            errs.extend(h.problems(app));
        }
    }
    errs
}

/// The time limit of an endpoint that calls tools: that of the slowest one.
pub(super) fn slowest(app: &App) -> Duration {
    app.tools().map(|(e, _)| e.timeout).max().unwrap_or(crate::limits::RESPONSE_DEADLINE)
}
