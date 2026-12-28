//! Calls to other Rondine apps: `ctx.app("billing").post("/invoices").json(&order).await?`.
//!
//! The calling app declares the other app by name, `App::new("orders").calls("billing")`; the deploy
//! crate says where it runs. The cloud checks the caller's own identity, so apps share no
//! secret and the called app can be private (`Env::new().private()`): AWS invokes the function
//! through IAM, Google Cloud sends an identity token, Cloudflare uses a service binding. Azure uses
//! a function key per caller, or tokens for an app registration.
//!
//! Two ways to call the same endpoints:
//! - `.await` waits for the answer. An error status is still `Ok`, as with [`crate::fetch`].
//! - `.send_later().await` returns once the call is safely queued. It is retried until the other app
//!   answers with a success status, so it may arrive more than once; [`CALL_ID_HEADER`] stays the
//!   same for every attempt. After the last attempt it goes to the dead-letter queue.

use crate::app::MessageHandlerDef;
use crate::ctx::{Ctx, Platform};
use crate::fetch::{Fetch, FetchResponse};
use crate::http::Method;
use crate::limits::MAX_MESSAGE_BYTES;
use crate::log::{Trace, TRACEPARENT};
use crate::queue::Message;
use crate::{BoxFuture, Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::sync::Arc;
use std::time::Duration;

/// Environment variable with the address of every app this one calls (JSON: name → address). An
/// address is an `http(s)` URL, or what the adapter's [`Platform::call`] understands.
pub const CALLS_VAR: &str = "RONDINE_CALLS";
/// Environment variable that is `1` where the app is private: whoever reaches it was let in by the cloud.
pub const PRIVATE_VAR: &str = "RONDINE_PRIVATE";
/// The queue Rondine adds for `.send_later()`. Apps can't declare one with this name.
pub const QUEUE: &str = "app-calls";
/// Identifies one call; the same for every attempt. Use it to notice repeats.
pub const CALL_ID_HEADER: &str = "rondine-call-id";

/// Where a called app runs, as the deploy crate declares it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Callee {
    /// Its environment; the caller's if not set.
    #[serde(default)]
    pub env: Option<String>,
    /// Its target; the caller's if not set.
    #[serde(default)]
    pub target: Option<String>,
    /// The suffix of its target, if it has one.
    #[serde(default)]
    pub suffix: Option<String>,
    /// A plain address instead: called over HTTPS without any identity.
    #[serde(default)]
    pub url: Option<String>,
}

/// The value of [`CALLS_VAR`]; `address` gives the address of an app deployed by Rondine.
pub fn addresses(calls: &[String], callees: &BTreeMap<String, Callee>, address: impl Fn(&str, &Callee) -> String) -> Option<String> {
    if calls.is_empty() {
        return None;
    }
    let all: BTreeMap<&str, String> = calls
        .iter()
        .map(|name| {
            let c = callees.get(name).cloned().unwrap_or_default();
            (name.as_str(), c.url.clone().unwrap_or_else(|| address(name, &c)))
        })
        .collect();
    serde_json::to_string(&all).ok()
}

/// Another app; see [`Ctx::app`].
pub struct OtherApp {
    platform: Arc<dyn Platform>,
    name: String,
    id: String,
    trace: Trace,
}

impl OtherApp {
    pub(crate) fn new(ctx: &Ctx, name: &str) -> Self {
        OtherApp { platform: ctx.platform().clone(), name: name.to_owned(), id: ctx.ulid().to_string(), trace: ctx.trace() }
    }
    /// `path` may have a query string: `/invoices?customer=42`.
    pub fn call(self, method: Method, path: impl Into<String>) -> Call {
        let request = Fetch::new(self.platform.clone(), method, path).header(CALL_ID_HEADER, &self.id).header(TRACEPARENT, &self.trace.traceparent());
        Call { platform: self.platform, name: self.name, request, trace: self.trace }
    }
    pub fn get(self, path: impl Into<String>) -> Call {
        self.call(Method::GET, path)
    }
    pub fn post(self, path: impl Into<String>) -> Call {
        self.call(Method::POST, path)
    }
    pub fn put(self, path: impl Into<String>) -> Call {
        self.call(Method::PUT, path)
    }
    pub fn patch(self, path: impl Into<String>) -> Call {
        self.call(Method::PATCH, path)
    }
    pub fn delete(self, path: impl Into<String>) -> Call {
        self.call(Method::DELETE, path)
    }
}

/// A call being built; `.await` it for the answer, or [`Call::send_later`].
pub struct Call {
    platform: Arc<dyn Platform>,
    name: String,
    request: Fetch,
    trace: Trace,
}

impl Call {
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.request = self.request.header(name, value);
        self
    }
    pub fn json<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        self.request = self.request.json(value);
        self
    }
    pub fn body(mut self, body: impl Into<bytes::Bytes>) -> Self {
        self.request = self.request.body(body);
        self
    }
    /// How long to wait for the answer; at most [`crate::limits::MAX_FETCH_TIMEOUT`].
    pub fn timeout(mut self, d: Duration) -> Self {
        self.request = self.request.timeout(d);
        self
    }

    /// Queues the call and returns. The body must be text (JSON is), up to 64 KB with the headers.
    pub async fn send_later(self) -> Result<()> {
        // fail now, not in the background
        address(&*self.platform, &self.name)?;
        let req = self.request.checked()?;
        check_path(&req.url)?;
        let text = |v: &[u8]| String::from_utf8(v.to_vec()).map_err(|_| Error::invalid("a call to send later must have a text body and text headers"));
        let mut headers = Vec::new();
        for (k, v) in &req.headers {
            headers.push((k.as_str().to_owned(), text(v.as_bytes())?));
        }
        let queued = QueuedCall {
            app: self.name,
            method: req.method.as_str().to_owned(),
            path: req.url,
            headers,
            body: text(&req.body)?,
            timeout_ms: req.timeout.as_millis() as u64,
        };
        let body = serde_json::to_vec(&queued).map_err(|e| Error::invalid(e.to_string()))?;
        if body.len() > MAX_MESSAGE_BYTES {
            return Err(Error::limit_exceeded("a call to send later is larger than the portable 64 KB; put the data in a bucket and send its key"));
        }
        let body = crate::log::into_message(self.trace, body);
        self.platform.queues().send(QUEUE, body.into(), Duration::ZERO).await
    }
}

impl IntoFuture for Call {
    type Output = Result<FetchResponse>;
    type IntoFuture = BoxFuture<'static, Result<FetchResponse>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(send(self.platform, self.name, self.request))
    }
}

fn check_path(path: &str) -> Result<()> {
    if path.starts_with('/') && !path.starts_with("//") {
        return Ok(());
    }
    Err(Error::invalid(format!("a call to another app needs a path such as `/invoices`, got `{path}`")))
}

fn address(platform: &dyn Platform, name: &str) -> Result<String> {
    let all: BTreeMap<String, String> = platform.var(CALLS_VAR).and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default();
    all.get(name).cloned().ok_or_else(|| {
        Error::internal(format!(
            "no address for the app `{name}`: declare it with `App::calls(\"{name}\")`; environments on this computer also need \
             `Env::callee(\"{name}\", Callee::url(..))`"
        ))
    })
}

async fn send(platform: Arc<dyn Platform>, name: String, request: Fetch) -> Result<FetchResponse> {
    let to = address(&*platform, &name)?;
    let mut req = request.checked()?;
    check_path(&req.url)?;
    // an answer that points elsewhere is for the caller to judge; the identity must not follow it
    req.follow_redirects = false;
    let res = if to.starts_with("http://") || to.starts_with("https://") {
        req.url = format!("{}{}", to.trim_end_matches('/'), req.url);
        platform.fetch(req).await
    } else {
        platform.call(&to, req).await
    };
    res.map_err(|e| Error::new(e.kind(), format!("call to app `{name}`: {}", e.message())))
}

/// What waits in [`QUEUE`].
#[derive(Serialize, Deserialize)]
struct QueuedCall {
    app: String,
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: String,
    timeout_ms: u64,
}

impl Message for QueuedCall {
    const QUEUE: &'static str = QUEUE;
    const MAX_ATTEMPTS: u32 = 5;
}

/// The consumer Rondine adds to an app that calls others.
pub(crate) fn handler() -> MessageHandlerDef {
    MessageHandlerDef::new::<QueuedCall, _>("rondine-app-calls", |ctx, q| {
        Box::pin(async move {
            let method = Method::from_bytes(q.method.as_bytes()).map_err(|e| Error::invalid(e.to_string()))?;
            let platform = ctx.platform().clone();
            let mut request = Fetch::new(platform.clone(), method, q.path).body(q.body).timeout(Duration::from_millis(q.timeout_ms));
            for (k, v) in &q.headers {
                request = request.header(k, v);
            }
            let res = send(platform, q.app.clone(), request).await?;
            if !res.status.is_success() {
                let text: String = res.text().chars().take(200).collect();
                return Err(Error::unavailable(format!("app `{}` answered {}: {text}", q.app, res.status)));
            }
            Ok(())
        })
    })
}
