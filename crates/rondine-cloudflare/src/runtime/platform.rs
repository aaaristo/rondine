use super::blobs::R2Blobs;
use super::docs::PartitionDocs;
use super::queues::CfQueues;
use super::send::{send, SendWrapper};
use super::worker_err;
use crate::bindings::{Bindings, AI_BINDING, BINDINGS_VAR, EMAIL_BINDING};
use rondine::app::VarDescriptor;
use rondine::fetch::{FetchRequest, FetchResponse, FetchStream};
use rondine::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use rondine::limits::MAX_FETCH_RESPONSE_BYTES;
use futures::future::{select, Either};
use futures::StreamExt;
use rondine::blob::BlobStore;
use rondine::queue::QueueStore;
use rondine::store::DocStore;
use rondine::{BoxFuture, Error, Platform, Result, Timestamp};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use worker::Env;

/// The host of requests that come through a service binding. Cloudflare only routes a script's own
/// hosts to it, so a request from the internet can never carry this one.
pub(crate) const INTERNAL_HOST: &str = "app.rondine.internal";

/// Only names the model in messages: these requests never leave through `fetch`.
const AI_ADDRESS: &str = "https://workers-ai.internal/";
const EMAIL_ADDRESS: &str = "https://email-sending.internal/";

/// What a request goes through.
enum Via {
    Internet,
    /// Another Worker of the same account.
    Worker(worker::Fetcher),
    /// The Workers AI binding. The path is the model, the body what the model gets.
    Ai(js_sys::Object),
    /// The Email Sending binding. The body is what it gets.
    Email(js_sys::Object),
}

/// Outbound HTTP with the runtime's `fetch`: redirects followed, the whole exchange (headers
/// and body) bounded by the request's timeout, which aborts it; network failures and timeouts
/// are `Unavailable`; bodies over [`MAX_FETCH_RESPONSE_BYTES`] are `LimitExceeded`.
async fn fetch(req: FetchRequest, via: Via) -> Result<FetchResponse> {
    let url = req.url.clone();
    let timeout = req.timeout;
    let controller = worker::AbortController::default();
    let signal = controller.signal();
    let exchange = Box::pin(exchange(req, signal, via));
    match select(exchange, worker::Delay::from(timeout)).await {
        Either::Left((res, _)) => res,
        Either::Right(_) => {
            controller.abort();
            Err(Error::unavailable(format!("fetch {url}: no complete response within {} ms", timeout.as_millis())))
        }
    }
}

/// Ends the request when the app stops reading its answer.
struct AbortOnDrop(Option<worker::AbortController>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(c) = self.0.take() {
            c.abort();
        }
    }
}

/// The same, returned when the answer starts. The core applies the timeouts and limits.
async fn fetch_stream(req: FetchRequest, via: Via) -> Result<FetchStream> {
    let what = format!("fetch {}", req.url);
    let controller = worker::AbortController::default();
    let signal = controller.signal();
    let guard = AbortOnDrop(Some(controller));
    let (status, headers, mut res) = start(req, signal, via).await?;
    let chunks = match res.stream() {
        Ok(s) => s,
        Err(_) => return Ok(FetchResponse { status, headers, body: Default::default() }.into()),
    };
    let body = futures::stream::unfold(SendWrapper::new((chunks, guard)), move |mut state| {
        let what = what.clone();
        send(async move {
            match state.0 .0.next().await {
                Some(chunk) => Some((chunk.map(Into::into).map_err(|e| Error::unavailable(format!("{what}: {e}"))), state)),
                None => {
                    drop(state.0 .1 .0.take()); // complete, nothing to abort
                    None
                }
            }
        })
    });
    Ok(FetchStream { status, headers, body: Box::pin(body) })
}

/// Sends the request and waits until its answer starts.
async fn start(req: FetchRequest, signal: worker::AbortSignal, via: Via) -> Result<(StatusCode, HeaderMap, worker::Response)> {
    req.check_address()?;
    let what = format!("fetch {}", req.url);
    let failed = |e: worker::Error| Error::unavailable(format!("{what}: {e}"));
    let headers = worker::Headers::new();
    for (k, v) in req.headers.iter() {
        let v = v.to_str().map_err(|_| Error::invalid(format!("header `{k}` is not visible ASCII")))?;
        headers.append(k.as_str(), v).map_err(|e| Error::invalid(format!("header `{k}`: {e}")))?;
    }
    let mut init = worker::RequestInit::new();
    init.with_method(worker::Method::from(req.method.as_str().to_owned()))
        .with_headers(headers)
        .with_redirect(if req.follow_redirects && !req.public_only { worker::RequestRedirect::Follow } else { worker::RequestRedirect::Manual });
    if !req.body.is_empty() {
        init.with_body(Some(js_sys::Uint8Array::from(&req.body[..]).into()));
    }
    let request = || worker::Request::new_with_init(&req.url, &init).map_err(|e| Error::invalid(format!("{what}: {e}")));
    let res = match via {
        Via::Worker(s) => s.fetch_request(request()?).await,
        Via::Internet => worker::Fetch::Request(request()?).send_with_signal(&signal).await,
        Via::Ai(ai) => run_model(&ai, &req).await,
        Via::Email(sender) => send_email(&sender, &req).await,
    }
    .map_err(failed)?;
    let status = StatusCode::from_u16(res.status_code()).map_err(|e| Error::unavailable(format!("{what}: bad status: {e}")))?;
    let mut out_headers = HeaderMap::new();
    for (k, v) in res.headers().entries() {
        if let (Ok(k), Ok(v)) = (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(&v)) {
            out_headers.append(k, v);
        }
    }
    Ok((status, out_headers, res))
}

/// `env.AI.run(model, input, { returnRawResponse: true })`: with that option, errors come as a response with
/// a status too, and a stream as it is.
async fn run_model(ai: &js_sys::Object, req: &FetchRequest) -> worker::Result<worker::Response> {
    let model = req.url.strip_prefix(AI_ADDRESS).unwrap_or_default();
    let input = js_sys::JSON::parse(&String::from_utf8_lossy(&req.body))?;
    let options = js_sys::Object::new();
    js_sys::Reflect::set(&options, &"returnRawResponse".into(), &true.into())?;
    let run: js_sys::Function = js_sys::Reflect::get(ai, &"run".into())?.dyn_into()?;
    let answer: js_sys::Promise = run.call3(ai, &model.into(), &input, &options)?.dyn_into()?;
    let res: worker::web_sys::Response = wasm_bindgen_futures::JsFuture::from(answer).await?.dyn_into()?;
    Ok(res.into())
}

#[wasm_bindgen]
extern "C" {
    /// `env.EMAIL`. It can be a stub of another service, on which only `sender.send(..)` works: `send.call(sender, ..)` would call a
    /// method named `call` there. What it returns can be awaited, but isn't always a `Promise`.
    type Sender;
    #[wasm_bindgen(method, catch)]
    fn send(this: &Sender, message: &JsValue) -> std::result::Result<JsValue, JsValue>;
}

/// `env.EMAIL.send(message)`. What it throws becomes a 400 with only its code: its words can repeat an address.
async fn send_email(sender: &js_sys::Object, req: &FetchRequest) -> worker::Result<worker::Response> {
    let message = js_sys::JSON::parse(&String::from_utf8_lossy(&req.body))?;
    let sent = async { wasm_bindgen_futures::JsFuture::from(js_sys::Promise::resolve(&sender.unchecked_ref::<Sender>().send(&message)?)).await };
    let text = |of: &JsValue, name: &str| js_sys::Reflect::get(of, &name.into()).ok().and_then(|v| v.as_string());
    let (status, answer) = match sent.await {
        Ok(done) => (200, serde_json::json!({ "messageId": text(&done, "messageId") })),
        // a wrong argument has no code
        Err(e) => (400, serde_json::json!({ "code": text(&e, "code").or_else(|| text(&e, "name").filter(|n| n == "TypeError")) })),
    };
    // only the runtime's own response has a stream to read
    let res: worker::web_sys::Response = worker::Response::from_json(&answer)?.with_status(status).into();
    Ok(res.into())
}

async fn exchange(req: FetchRequest, signal: worker::AbortSignal, via: Via) -> Result<FetchResponse> {
    let what = format!("fetch {}", req.url);
    let failed = |e: worker::Error| Error::unavailable(format!("{what}: {e}"));
    let (status, out_headers, mut res) = start(req, signal, via).await?;
    let too_large = || Error::limit_exceeded(format!("{what}: response is larger than the portable 20 MB"));
    let declared = out_headers.get("content-length").and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<usize>().ok());
    if declared.is_some_and(|n| n > MAX_FETCH_RESPONSE_BYTES) {
        return Err(too_large());
    }
    let mut body = Vec::with_capacity(declared.unwrap_or(0));
    if let Ok(mut stream) = res.stream() {
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(failed)?;
            if body.len() + chunk.len() > MAX_FETCH_RESPONSE_BYTES {
                return Err(too_large());
            }
            body.extend_from_slice(&chunk);
        }
    }
    Ok(FetchResponse { status, headers: out_headers, body: body.into() })
}

/// Milliseconds since the epoch from the Workers clock (it advances on I/O).
pub fn now() -> Timestamp {
    Timestamp::from_millis(js_sys::Date::now() as i64)
}

/// The Cloudflare implementation of [`rondine::Platform`]: documents in partition
/// Durable Objects (+ D1 for indexes), blobs in R2, Cloudflare Queues, Workers secrets and
/// variables. Built per invocation from the script's `env`.
pub struct CloudflarePlatform {
    env: Env,
    bindings: Arc<Bindings>,
    docs: Arc<PartitionDocs>,
    blobs: Arc<R2Blobs>,
    queues: Arc<CfQueues>,
    var_defaults: Arc<HashMap<String, String>>,
    /// Where the request comes from, such as `EU-`; empty if there is none.
    near: String,
}

impl CloudflarePlatform {
    /// Reads [`Bindings`] from the `RONDINE_BINDINGS` variable.
    pub fn from_env(env: Env, vars: &[VarDescriptor]) -> Result<Self> {
        let json = env
            .var(BINDINGS_VAR)
            .map_err(|_| Error::internal(format!("the script has no `{BINDINGS_VAR}` binding")))?
            .to_string();
        Ok(Self::new(env, Bindings::from_json(&json)?, vars))
    }

    pub fn new(env: Env, bindings: Bindings, vars: &[VarDescriptor]) -> Self {
        let defaults = vars.iter().filter_map(|v| Some((v.name.to_owned(), v.default_on(Some(rondine::app::Cloud::Cloudflare))?.to_owned()))).collect();
        Self::build(env, Arc::new(bindings), Arc::new(defaults))
    }

    fn build(env: Env, bindings: Arc<Bindings>, var_defaults: Arc<HashMap<String, String>>) -> Self {
        CloudflarePlatform {
            docs: Arc::new(PartitionDocs::new(env.clone(), bindings.clone())),
            blobs: Arc::new(R2Blobs::new(env.clone(), bindings.clone())),
            queues: Arc::new(CfQueues::new(env.clone(), bindings.clone())),
            env,
            bindings,
            var_defaults,
            near: String::new(),
        }
    }

    /// The same platform with physical tables in another namespace (see [`Bindings::namespace`]).
    pub fn with_namespace(&self, namespace: &str) -> Self {
        let mut p = Self::build(self.env.clone(), Arc::new(self.bindings.with_namespace(namespace)), self.var_defaults.clone());
        p.near.clone_from(&self.near);
        if let Some(origin) = self.blobs.fallback_origin() {
            p.blobs.set_fallback_origin(&origin);
        }
        p
    }

    /// The same platform, with presigned URLs based at `url` when no `public_url` is bound.
    pub fn with_request_origin(self, url: &str) -> Self {
        self.blobs.set_fallback_origin(url);
        self
    }

    /// The same platform, for a request from this continent.
    pub fn with_continent(mut self, continent: Option<String>) -> Self {
        self.near = continent.map(|c| format!("{c}-")).unwrap_or_default();
        self
    }

    pub fn bindings(&self) -> &Arc<Bindings> {
        &self.bindings
    }

    pub fn env(&self) -> &Env {
        &self.env
    }

    pub fn partition_docs(&self) -> &Arc<PartitionDocs> {
        &self.docs
    }

    pub fn r2(&self) -> &Arc<R2Blobs> {
        &self.blobs
    }

    fn via(&self, req: &FetchRequest) -> Result<Via> {
        if req.service.is_none() {
            return Ok(Via::Internet);
        }
        let (name, via): (_, fn(js_sys::Object) -> Via) = match req.service {
            Some(rondine::email::CLOUDFLARE) => (EMAIL_BINDING, Via::Email),
            _ => (AI_BINDING, Via::Ai),
        };
        let binding = js_sys::Reflect::get(&self.env, &name.into()).ok().and_then(|b| b.dyn_into().ok());
        binding.map(via).ok_or_else(|| Error::internal(format!("the script has no `{name}` binding; run `rondine up`")))
    }
}

impl Platform for CloudflarePlatform {
    fn fetch(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        let via = self.via(&req);
        Box::pin(send(async move { fetch(req, via?).await }))
    }
    fn fetch_stream(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchStream>> {
        let via = self.via(&req);
        Box::pin(send(async move { fetch_stream(req, via?).await }))
    }
    /// These need no credentials: the request goes through a binding that only this script has.
    fn authorize(&self, service: &str, mut req: FetchRequest) -> BoxFuture<'static, Result<FetchRequest>> {
        let address = match service {
            "workers-ai" => Ok(AI_ADDRESS),
            rondine::email::CLOUDFLARE => Ok(EMAIL_ADDRESS),
            _ => Err(Error::internal(format!("Cloudflare has no `{service}`"))),
        };
        let done = address.map(|a| {
            req.url = format!("{a}{}", req.url.trim_start_matches('/'));
            req
        });
        Box::pin(async move { done })
    }
    /// `service:<binding>`: a service binding, which only this script has.
    fn call(&self, address: &str, mut req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        let service = address
            .strip_prefix("service:")
            .ok_or_else(|| Error::internal(format!("unknown address `{address}`")))
            .and_then(|b| self.env.service(b).map_err(|e| Error::internal(format!("service binding `{b}`: {e}"))));
        req.url = format!("https://{INTERNAL_HOST}{}", req.url);
        Box::pin(send(async move { fetch(req, Via::Worker(service?)).await }))
    }
    fn run_piece(&self, call: rondine::fan_out::PieceCall) -> BoxFuture<'static, rondine::fan_out::Outcome> {
        super::pieces::run(&self.env, &self.bindings.namespace, self.blobs.fallback_origin(), &self.near, self.random_u128(), call)
    }
    fn docs(&self) -> Arc<dyn DocStore> {
        self.docs.clone()
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.blobs.clone()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.queues.clone()
    }
    fn jobs(&self) -> Option<Arc<dyn rondine::jobs::JobRunner>> {
        super::jobs::Containers::new(&self.env).map(|c| Arc::new(c) as Arc<dyn rondine::jobs::JobRunner>)
    }
    fn email_service(&self) -> Option<&'static str> {
        Some(rondine::email::CLOUDFLARE)
    }
    fn region(&self) -> &str {
        &self.bindings.region
    }
    fn target(&self) -> &str {
        &self.bindings.target
    }
    fn now(&self) -> Timestamp {
        now()
    }
    fn random_u128(&self) -> u128 {
        let mut b = [0u8; 16];
        getrandom::getrandom(&mut b).expect("crypto.getRandomValues");
        u128::from_le_bytes(b)
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(send(crate::waking::WakesLast::new(worker::Delay::from(d))))
    }
    fn log(&self, line: &rondine::log::Line) {
        use rondine::log::Level;
        let json = line.json();
        match line.level {
            Level::Debug => worker::console_debug!("{json}"),
            Level::Info => worker::console_log!("{json}"),
            Level::Warn => worker::console_warn!("{json}"),
            Level::Error => worker::console_error!("{json}"),
        }
    }
    fn var(&self, name: &str) -> Option<String> {
        match self.env.var(name) {
            Ok(v) => Some(v.to_string()),
            Err(_) => self.var_defaults.get(name).cloned(),
        }
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        // Workers secrets are bindings: read synchronously, nothing to cache
        let value = self.env.secret(name).map(|s| s.to_string()).map_err(|e| {
            Error::internal(format!(
                "secret `{name}` is not configured for this target ({}); run `rondine secret set <env> {name}`",
                worker_err("env")(e).message()
            ))
        });
        Box::pin(async move { value })
    }
}
