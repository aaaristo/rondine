//! The Workers runtime: entry points for `fetch`, `queue` and `scheduled` events and the
//! partition Durable Object. Compiled for `wasm32` only.

pub mod blobs;
pub mod changes;
mod d1;
pub mod docs;
pub mod jobs;
pub mod partition;
pub mod pieces;
pub mod platform;
pub mod queues;
mod rollback;
pub mod send;

use crate::bindings::Bindings;
use crate::cron::{same_cron, to_cloudflare_cron};
use crate::presign::{BLOB_ROUTE, MARK};
use rondine::cors::Cors;
use rondine::http::{HeaderName, HeaderValue, Method as HttpMethod, RawRequest, StatusCode};
use rondine::limits::MAX_BODY_BYTES;
use rondine::schedule::Tick;
use rondine::{App, Ctx, Error, Timestamp};
use futures::future::{select, Either};
use platform::CloudflarePlatform;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use wasm_bindgen::JsValue;
use worker::{Env, MessageBatch, Request, Response, ScheduledEvent};

/// Turns a `worker` error into a portable one (`Unavailable`: the platform failed).
pub fn worker_err(what: &str) -> impl Fn(worker::Error) -> Error + '_ {
    move |e| Error::unavailable(format!("{what}: {e}"))
}

thread_local! {
    static RUNTIME: RefCell<Option<Rc<Runtime>>> = const { RefCell::new(None) };
}

/// What a fetch hook decided: answer itself, or pass the request on to the app.
pub enum Hooked {
    Response(Response),
    Pass(Request),
}

/// The default fetch hook: everything goes to the app.
pub async fn no_hook(_: &Rc<Runtime>, req: Request, _: Env) -> worker::Result<Hooked> {
    Ok(Hooked::Pass(req))
}

/// One per isolate: the validated app.
pub struct Runtime {
    app: Arc<App>,
}

impl Runtime {
    /// The isolate's runtime, built (and the app validated) on first use.
    pub fn get(app: fn() -> App) -> worker::Result<Rc<Runtime>> {
        if let Some(rt) = RUNTIME.with(|r| r.borrow().clone()) {
            return Ok(rt);
        }
        let app = app();
        if let Err(errs) = app.validate() {
            let msg = format!("rondine: app is invalid: {}", errs.join("; "));
            worker::console_error!("{msg}");
            return Err(worker::Error::RustError(msg));
        }
        let rt = Rc::new(Runtime { app: Arc::new(app) });
        RUNTIME.with(|r| *r.borrow_mut() = Some(rt.clone()));
        Ok(rt)
    }

    pub fn app(&self) -> &Arc<App> {
        &self.app
    }

    /// The platform for one invocation.
    pub fn platform(&self, env: Env) -> rondine::Result<CloudflarePlatform> {
        CloudflarePlatform::from_env(env, self.app.var_descriptors())
    }

    /// Sends telemetry after the answer, with `wait_until`.
    pub async fn flush(self: Rc<Self>, env: Env) {
        if let Ok(p) = self.platform(env) {
            self.app.flush(&Ctx::new(Arc::new(p))).await;
        }
    }

    /// The `fetch` event: presigned blob requests, then the app's endpoints, with a deadline.
    pub async fn fetch(&self, req: Request, env: Env) -> worker::Result<Response> {
        let res = self.answer(req, env).await?;
        // Workers Cache keeps answers without this header for hours
        if res.headers().has("cache-control")? || res.headers().has("expires")? {
            return Ok(res);
        }
        let headers = res.headers().clone();
        headers.set("cache-control", "no-store")?;
        Ok(res.with_headers(headers))
    }

    async fn answer(&self, mut req: Request, env: Env) -> worker::Result<Response> {
        let url = req.url()?;
        if let Some(to) = crate::https::redirect(url.as_str()) {
            return Response::redirect_with_status(to.parse()?, 308);
        }
        if let Some(key) = rollback::key(&env) {
            if url.path() == crate::rollback::ROUTE && rollback::allowed(&req, &key) {
                return rollback::serve(req, &env).await;
            }
            return Response::error("the app is paused for a moment", 503);
        }
        let platform = match self.platform(env) {
            Ok(p) => p.with_request_origin(&url.origin().ascii_serialization()).with_continent(req.cf().and_then(|cf| cf.continent())),
            Err(e) => {
                worker::console_error!("rondine: {e}");
                return Response::error("internal error", 500);
            }
        };
        if url.path().starts_with(BLOB_ROUTE) {
            return self.presigned(platform, req).await;
        }
        if url.path() == rondine::operate::ROUTE {
            return self.operate(platform, req).await;
        }
        use rondine::Platform;
        if platform.var(rondine::calls::PRIVATE_VAR).is_some_and(|v| v == "1") && url.host_str() != Some(platform::INTERNAL_HOST) {
            return Response::error("not found", 404);
        }
        let too_large = || Response::error("request body is larger than the portable 6 MB", 413);
        if req.headers().get("content-length")?.and_then(|l| l.parse::<usize>().ok()).is_some_and(|l| l > MAX_BODY_BYTES) {
            return too_large();
        }
        let method = HttpMethod::from_bytes(req.method().to_string().as_bytes())
            .map_err(|e| worker::Error::RustError(format!("method: {e}")))?;
        let uri = match url.query() {
            Some(q) => format!("{}?{q}", url.path()),
            None => url.path().to_owned(),
        };
        let mut raw = RawRequest::new(method, &uri);
        raw.headers = header_map(&req);
        // Cloudflare passes on what the visitor made up; `host` is the real one
        raw.headers.remove("x-forwarded-host");
        let body = req.bytes().await?;
        if body.len() > MAX_BODY_BYTES {
            return too_large();
        }
        raw.body = body.into();
        let ctx = Ctx::new(Arc::new(platform));
        let cors = Cors::new(&ctx, &raw.headers);
        let deadline = self.app.deadline(&raw);
        let handled = Box::pin(self.app.handle_http(&ctx, raw));
        let res = match select(handled, worker::Delay::from(deadline)).await {
            Either::Left((res, _)) => res,
            Either::Right(_) => {
                worker::console_error!("rondine: {} {} exceeded the {} s deadline", req.method(), url.path(), deadline.as_secs());
                let res = Response::error(rondine::app::too_late(deadline), StatusCode::GATEWAY_TIMEOUT.as_u16())?;
                return with_cors(&cors, res);
            }
        };
        let res = self.app.flush_after_stream(&ctx, res);
        let headers = worker::Headers::new();
        for (k, v) in res.headers.iter() {
            if let Ok(v) = v.to_str() {
                headers.append(k.as_str(), v)?;
            }
        }
        let response = match res.body {
            // Cloudflare logs a warning when a 204 has a body, even one without content
            rondine::http::Body::Full(b) if b.is_empty() => Response::empty()?,
            rondine::http::Body::Full(b) => Response::from_bytes(b.to_vec())?,
            // the Workers runtime keeps pulling the stream after this handler returns
            rondine::http::Body::Stream(s) => {
                use futures::TryStreamExt;
                Response::from_stream(s.map_ok(|b| b.to_vec()).map_err(|e| worker::Error::RustError(e.to_string())))?
            }
        };
        Ok(response.with_status(res.status.as_u16()).with_headers(headers))
    }

    /// What the `rondine` command asks (see [`rondine::operate`]).
    async fn operate(&self, platform: CloudflarePlatform, mut req: Request) -> worker::Result<Response> {
        let mut raw = RawRequest::new(HttpMethod::from_bytes(req.method().to_string().as_bytes()).unwrap_or_default(), rondine::operate::ROUTE);
        raw.headers = header_map(&req);
        let mut allowed = false;
        if let (Some(key), Some(db)) = (rondine::operate::key(&raw), &platform.bindings().index) {
            use sha2::Digest;
            let hash: String = sha2::Sha256::digest(key.as_bytes()).iter().map(|b| format!("{b:02x}")).collect();
            let find = platform.env().d1(db)?.prepare("SELECT until FROM rn_operate WHERE hash = ?1").bind(&[hash.as_str().into()])?;
            // without the table there are no tickets
            let until = find.first::<f64>(Some("until")).await.ok().flatten().unwrap_or(0.0) as i64;
            allowed = rondine::operate::Ticket { hash: hash.clone(), until }.allows(&hash, Timestamp::from_millis(worker::Date::now().as_millis() as i64));
        }
        let res = if allowed {
            raw.body = req.bytes().await?.into();
            self.app.handle_operation_http(&Ctx::new(Arc::new(platform)), &raw).await
        } else {
            rondine::operate::refused()
        };
        let body = match res.body {
            rondine::http::Body::Full(b) => b.to_vec(),
            rondine::http::Body::Stream(_) => Vec::new(),
        };
        Ok(Response::from_bytes(body)?.with_status(res.status.as_u16()))
    }

    /// A presigned blob request, including the preflight a browser sends before it.
    async fn presigned(&self, platform: CloudflarePlatform, req: Request) -> worker::Result<Response> {
        let mut raw = RawRequest::new(HttpMethod::from_bytes(req.method().to_string().as_bytes()).unwrap_or_default(), BLOB_ROUTE);
        raw.headers = header_map(&req);
        let platform = Arc::new(platform);
        let cors = Cors::new(&Ctx::new(platform.clone()), &raw.headers);
        if let Some(res) = cors.preflight(&raw, &[HttpMethod::GET, HttpMethod::PUT]) {
            let headers = worker::Headers::new();
            for (k, v) in res.headers.iter() {
                if let Ok(v) = v.to_str() {
                    headers.append(k.as_str(), v)?;
                }
            }
            return Ok(Response::empty()?.with_status(res.status.as_u16()).with_headers(headers));
        }
        let res = with_cors(&cors, blobs::serve(platform.r2(), req).await?)?;
        let headers = res.headers().clone();
        headers.set(MARK, "1")?;
        // a cache would answer after the URL has expired
        headers.set("cache-control", "private, no-store")?;
        Ok(res.with_headers(headers))
    }

    /// The `queue` event: app queues and the internal change-feed queue.
    pub async fn queue(&self, batch: MessageBatch<JsValue>, env: Env) -> worker::Result<()> {
        if rollback::key(&env).is_some() {
            batch.retry_all_with_options(&worker::QueueRetryOptionsBuilder::new().with_delay_seconds(60).build());
            return Ok(());
        }
        let platform = self.platform(env).map_err(|e| worker::Error::RustError(e.to_string()))?;
        let physical = batch.queue();
        let bindings: Arc<Bindings> = platform.bindings().clone();
        if bindings.changes.as_ref().is_some_and(|c| c.name == physical) {
            return changes::consume(&self.app, &platform, batch).await;
        }
        match bindings.logical_queue(&physical) {
            Some(logical) => queues::consume(&self.app, &platform, batch, logical).await,
            None => {
                worker::console_error!("rondine: no logical queue is bound to `{physical}`; retrying the batch");
                batch.retry_all();
                Ok(())
            }
        }
    }

    /// The `email` event: an email for one recipient. An error makes Cloudflare ask the sending server to try again.
    pub async fn email(&self, message: worker::ForwardableEmailMessage, env: Env) -> worker::Result<()> {
        use rondine::mailbox::{new_key, Arrived, Checks, BUCKET, CLOUDFLARE, MAX_BYTES};
        // never an address in the log, nor in what the sender gets
        let later = |e: Error| {
            worker::console_error!("rondine: an email could not be taken: {e}");
            worker::Error::RustError("the app can't take emails at the moment".to_owned())
        };
        if rollback::key(&env).is_some() {
            return Err(later(Error::unavailable("the app is paused for a rollback")));
        }
        let platform = self.platform(env).map_err(later)?;
        let bucket = platform.bindings().buckets.get(BUCKET).cloned();
        let Some(bucket) = bucket.filter(|_| !self.app.mailboxes().is_empty()) else {
            message.set_reject("no such mailbox");
            return Ok(());
        };
        let bucket = platform.env().bucket(&bucket)?;
        let ctx = Ctx::new(Arc::new(platform));
        let to = message.to();
        if !self.app.has_mailbox(&ctx, &to) {
            message.set_reject("no such mailbox");
            return Ok(());
        }
        let size = message.raw_size() as u64;
        if size > MAX_BYTES as u64 {
            message.set_reject("the email is too large");
            return Ok(());
        }
        let key = new_key(&ctx);
        // R2 has to know the length of a stream; the email never is in the Worker's memory
        let body = worker::FixedLengthStream::wrap(message.raw_byte_stream(), size);
        bucket.put(&key, body).execute().await.map_err(|e| later(worker_err("R2 put")(e)))?;
        let arrived = Arrived { key, to, returns_to: Some(message.from()), checks: Checks::default(), results_by: Some(CLOUDFLARE.to_owned()) };
        self.app.email_stored(&ctx, &arrived).await.map_err(later)
    }

    /// The `scheduled` event: runs every schedule of this target whose cron the trigger matches.
    pub async fn scheduled(&self, event: ScheduledEvent, env: Env) {
        if rollback::key(&env).is_some() {
            return worker::console_warn!("rondine: a schedule was skipped, because the app is paused for a rollback");
        }
        let platform = match self.platform(env) {
            Ok(p) => p,
            Err(e) => return worker::console_error!("rondine: {e}"),
        };
        let cron = event.cron();
        let scheduled_at = Timestamp::from_millis(event.schedule() as i64);
        let bindings = platform.bindings().clone();
        let ctx = Ctx::new(Arc::new(platform));
        for s in self.app.schedules() {
            let matches = s.cron.as_ref().ok().and_then(|c| to_cloudflare_cron(c.expr()).ok()).is_some_and(|c| same_cron(&c, &cron));
            if !matches || !bindings.runs_schedule(s.name) {
                continue;
            }
            if let Err(e) = self.app.handle_tick(&ctx, Tick::new(s.name.to_owned(), scheduled_at)).await {
                worker::console_error!("rondine: schedule {} failed: {e}", s.name);
            }
        }
    }
}

fn header_map(req: &Request) -> rondine::http::HeaderMap {
    let mut out = rondine::http::HeaderMap::new();
    for (k, v) in req.headers().entries() {
        if let (Ok(k), Ok(v)) = (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(&v)) {
            out.append(k, v);
        }
    }
    out
}

/// Adds the CORS headers to a response the adapter made itself.
fn with_cors(cors: &Cors, res: Response) -> worker::Result<Response> {
    let headers = res.headers().clone();
    for (k, v) in cors.apply(rondine::http::RawResponse::new(StatusCode::OK)).headers.iter() {
        if let Ok(v) = v.to_str() {
            headers.append(k.as_str(), v)?;
        }
    }
    Ok(res.with_headers(headers))
}
