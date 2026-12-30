//! The portable description of an application and the dispatch entry points
//! that adapters call.

use crate::log::{Level, Line, Trace, TRACEPARENT};
use crate::blob::{Bucket, BucketDescriptor};
use crate::change::{Change, ChangeOrigin, RawChange};
use crate::cors::Cors;
use crate::ctx::Ctx;
use crate::entity::{Entity, TableDescriptor};
use crate::error::{Error, Result};
use crate::time::Timestamp;
use crate::http::{ApiError, Body, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use crate::limits::MAX_BODY_BYTES;
use crate::otel::{Otel, Work};
use crate::names::{validate_config_name, validate_resource_name};
use crate::queue::{Message, QueueDescriptor, RawMessage};
use crate::schedule::{Cron, RunPolicy, Tick};
use crate::BoxFuture;
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;

type HttpHandler = Arc<dyn Fn(Ctx, RawRequest) -> BoxFuture<'static, RawResponse> + Send + Sync>;
type ChangeFn = Arc<dyn Fn(Ctx, RawChange) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type MessageFn = Arc<dyn Fn(Ctx, RawMessage) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type TickFn = Arc<dyn Fn(Ctx, Tick) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Return type of change, message and schedule handlers: `Result<(), E>` or `()`.
pub trait HandlerResult {
    fn into_result(self) -> Result<()>;
}
impl HandlerResult for () {
    fn into_result(self) -> Result<()> {
        Ok(())
    }
}
impl<E: Into<Error>> HandlerResult for std::result::Result<(), E> {
    fn into_result(self) -> Result<()> {
        self.map_err(Into::into)
    }
}

/// The message of the 504 when a request took longer than `deadline`.
pub fn too_late(deadline: Duration) -> String {
    format!("the request took longer than {} s", deadline.as_secs())
}

/// An HTTP endpoint. Created by `#[endpoint]`.
#[derive(Clone)]
pub struct EndpointDef {
    pub method: Method,
    pub path: &'static str,
    pub name: &'static str,
    /// How long it may take until the response starts.
    pub timeout: Duration,
    handler: HttpHandler,
}

impl EndpointDef {
    #[doc(hidden)]
    pub fn new<F>(method: Method, path: &'static str, name: &'static str, handler: F) -> Self
    where
        F: Fn(Ctx, RawRequest) -> BoxFuture<'static, RawResponse> + Send + Sync + 'static,
    {
        EndpointDef { method, path, name, timeout: crate::limits::RESPONSE_DEADLINE, handler: Arc::new(handler) }
    }

    /// At most [`MAX_RESPONSE_DEADLINE`](crate::limits::MAX_RESPONSE_DEADLINE).
    #[doc(hidden)]
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = d;
        self
    }
}

/// Implemented by the unit struct that `#[endpoint]` generates.
pub trait IntoEndpoint {
    fn into_endpoint(self) -> EndpointDef;
}
impl IntoEndpoint for EndpointDef {
    fn into_endpoint(self) -> EndpointDef {
        self
    }
}

/// A change feed handler. Created by `#[on_change]`.
#[derive(Clone)]
pub struct ChangeHandlerDef {
    pub name: &'static str,
    pub table: &'static str,
    pub origin: ChangeOrigin,
    handler: ChangeFn,
}

impl ChangeHandlerDef {
    #[doc(hidden)]
    pub fn new<T, F>(name: &'static str, origin: ChangeOrigin, f: F) -> Self
    where
        T: Entity,
        F: Fn(Ctx, Change<T>) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        let handler: ChangeFn = Arc::new(move |ctx, raw| {
            let f = f.clone();
            Box::pin(async move {
                let mut raw = raw;
                crate::encrypted::Seal::new(ctx.platform().clone(), T::ENCRYPTED).open(T::TABLE, [&mut raw.doc]).await?;
                let change = Change::<T>::from_raw(&raw)?;
                f(ctx, change).await
            })
        });
        ChangeHandlerDef { name, table: T::TABLE, origin, handler }
    }
}

pub trait IntoChangeHandler {
    fn into_change_handler(self) -> ChangeHandlerDef;
}
impl IntoChangeHandler for ChangeHandlerDef {
    fn into_change_handler(self) -> ChangeHandlerDef {
        self
    }
}

/// A queue consumer. Created by `#[on_message]`.
#[derive(Clone)]
pub struct MessageHandlerDef {
    pub name: &'static str,
    pub queue: QueueDescriptor,
    handler: MessageFn,
}

impl MessageHandlerDef {
    #[doc(hidden)]
    pub fn new<M, F>(name: &'static str, f: F) -> Self
    where
        M: Message,
        F: Fn(Ctx, M) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        let handler: MessageFn = Arc::new(move |ctx, raw| {
            let f = f.clone();
            Box::pin(async move {
                let msg: M = serde_json::from_slice(&raw.body)
                    .map_err(|e| Error::invalid(format!("{}: message does not match the type: {e}", M::QUEUE)))?;
                f(ctx, msg).await
            })
        });
        MessageHandlerDef { name, queue: M::descriptor(), handler }
    }
}

pub trait IntoMessageHandler {
    fn into_message_handler(self) -> MessageHandlerDef;
}
impl IntoMessageHandler for MessageHandlerDef {
    fn into_message_handler(self) -> MessageHandlerDef {
        self
    }
}

/// A cron job. Created by `#[schedule]`.
#[derive(Clone)]
pub struct ScheduleDef {
    pub name: &'static str,
    pub cron: std::result::Result<Cron, String>,
    pub run: RunPolicy,
    handler: TickFn,
}

impl ScheduleDef {
    #[doc(hidden)]
    pub fn new<F>(name: &'static str, cron: &'static str, run: RunPolicy, f: F) -> Self
    where
        F: Fn(Ctx, Tick) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    {
        ScheduleDef { name, cron: cron.parse(), run, handler: Arc::new(f) }
    }
}

pub trait IntoSchedule {
    fn into_schedule(self) -> ScheduleDef;
}
impl IntoSchedule for ScheduleDef {
    fn into_schedule(self) -> ScheduleDef {
        self
    }
}

/// What the generator and the CLI read: every logical resource the app declares.
#[derive(Debug, Clone, Serialize)]
pub struct Manifest {
    pub app: String,
    pub rondine_version: &'static str,
    pub endpoints: Vec<EndpointInfo>,
    pub tables: Vec<TableDescriptor>,
    pub buckets: Vec<BucketDescriptor>,
    pub queues: Vec<QueueDescriptor>,
    pub change_handlers: Vec<ChangeHandlerInfo>,
    pub message_handlers: Vec<MessageHandlerInfo>,
    pub schedules: Vec<ScheduleInfo>,
    pub vars: Vec<VarDescriptor>,
    pub secrets: Vec<SecretDescriptor>,
    /// Other apps this one calls.
    pub calls: Vec<&'static str>,
    pub models: Vec<crate::hosted::ModelInfo>,
}

/// A configuration variable the app reads with `ctx.var(..)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VarDescriptor {
    pub name: &'static str,
    /// `None`: every environment must provide it.
    pub default: Option<&'static str>,
}

/// A secret the app reads with `ctx.secret(..)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SecretDescriptor {
    pub name: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct EndpointInfo {
    pub name: &'static str,
    pub method: String,
    pub path: &'static str,
}
#[derive(Debug, Clone, Serialize)]
pub struct ChangeHandlerInfo {
    pub name: &'static str,
    pub table: &'static str,
    pub origin: ChangeOrigin,
}
#[derive(Debug, Clone, Serialize)]
pub struct MessageHandlerInfo {
    pub name: &'static str,
    pub queue: &'static str,
}
#[derive(Debug, Clone, Serialize)]
pub struct ScheduleInfo {
    pub name: &'static str,
    pub cron: String,
    pub run: RunPolicy,
}

/// The portable description of an app: endpoints, tables, buckets, queues,
/// change handlers and schedules. It says *what* exists, never *where* it runs.
#[derive(Clone)]
pub struct App {
    name: String,
    endpoints: Vec<EndpointDef>,
    tables: Vec<TableDescriptor>,
    buckets: Vec<BucketDescriptor>,
    queues: Vec<QueueDescriptor>,
    change_handlers: Vec<ChangeHandlerDef>,
    message_handlers: Vec<MessageHandlerDef>,
    schedules: Vec<ScheduleDef>,
    vars: Vec<VarDescriptor>,
    secrets: Vec<SecretDescriptor>,
    calls: Vec<&'static str>,
    models: Vec<crate::hosted::ModelInfo>,
    assets: crate::assets::Assets,
    sensitive: Vec<&'static str>,
    pub(crate) operations: Vec<(&'static str, crate::operate::Handler)>,
    otel: Arc<Otel>,
}

impl App {
    pub fn new(name: impl Into<String>) -> Self {
        App {
            name: name.into(),
            endpoints: Vec::new(),
            tables: Vec::new(),
            buckets: Vec::new(),
            queues: Vec::new(),
            change_handlers: Vec::new(),
            message_handlers: Vec::new(),
            schedules: Vec::new(),
            vars: Vec::new(),
            secrets: Vec::new(),
            calls: Vec::new(),
            models: Vec::new(),
            assets: Default::default(),
            sensitive: Vec::new(),
            operations: Vec::new(),
            otel: Default::default(),
        }
    }

    /// Declares a required configuration variable; every environment must set it.
    pub fn var(mut self, name: &'static str) -> Self {
        self.vars.push(VarDescriptor { name, default: None });
        self
    }

    /// Declares a configuration variable with a default used when an environment does not set it.
    pub fn var_or(mut self, name: &'static str, default: &'static str) -> Self {
        self.vars.push(VarDescriptor { name, default: Some(default) });
        self
    }

    /// Declares a secret; every environment must provide it from its secret store.
    pub fn secret(mut self, name: &'static str) -> Self {
        self.secrets.push(SecretDescriptor { name });
        self
    }

    /// Fields that never show up in logged contents, in any body, document or message:
    /// `.sensitive(["iban", "birth_date"])`. Case, `-` and `_` make no difference. See [`crate::watch`]
    /// for what is hidden anyway.
    pub fn sensitive(mut self, fields: impl IntoIterator<Item = &'static str>) -> Self {
        self.sensitive.extend(fields);
        self
    }

    pub fn var_descriptors(&self) -> &[VarDescriptor] {
        &self.vars
    }

    pub fn secret_descriptors(&self) -> &[SecretDescriptor] {
        &self.secrets
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Registers endpoints: `.endpoints(endpoints![create_order, get_order])`.
    pub fn endpoints(mut self, endpoints: Vec<EndpointDef>) -> Self {
        self.endpoints.extend(endpoints);
        self
    }

    /// Registers one endpoint.
    pub fn endpoint(mut self, endpoint: impl IntoEndpoint) -> Self {
        self.endpoints.push(endpoint.into_endpoint());
        self
    }

    /// Registers tables: `.tables(tables![Customer, Order])`.
    pub fn tables(mut self, tables: Vec<TableDescriptor>) -> Self {
        self.tables.extend(tables);
        self
    }

    /// Registers one table.
    pub fn table<T: Entity>(mut self) -> Self {
        self.tables.push(T::descriptor());
        self
    }

    pub fn bucket<B: Bucket>(mut self) -> Self {
        self.buckets.push(B::descriptor());
        self
    }

    /// Registers a queue that this app only sends to (consumers register it themselves).
    pub fn queue<M: Message>(mut self) -> Self {
        self.add_queue(M::descriptor());
        self
    }

    fn add_queue(&mut self, q: QueueDescriptor) {
        if !self.queues.iter().any(|x| x.name == q.name) {
            self.queues.push(q);
        }
    }

    pub fn on_change(mut self, handler: impl IntoChangeHandler) -> Self {
        self.change_handlers.push(handler.into_change_handler());
        self
    }

    /// Registers a queue consumer and its queue.
    pub fn on_message(mut self, handler: impl IntoMessageHandler) -> Self {
        let h = handler.into_message_handler();
        self.add_queue(h.queue.clone());
        self.message_handlers.push(h);
        self
    }

    pub fn schedule(mut self, schedule: impl IntoSchedule) -> Self {
        self.schedules.push(schedule.into_schedule());
        self
    }

    pub fn schedules(&self) -> &[ScheduleDef] {
        &self.schedules
    }

    pub fn queue_descriptors(&self) -> &[QueueDescriptor] {
        &self.queues
    }

    pub fn table_descriptors(&self) -> &[TableDescriptor] {
        &self.tables
    }

    pub fn bucket_descriptors(&self) -> &[BucketDescriptor] {
        &self.buckets
    }

    /// Notes that a declared variable chooses a model. `rondine-models` does this for apps.
    #[doc(hidden)]
    pub fn model_info(mut self, model: crate::hosted::ModelInfo) -> Self {
        self.models.push(model);
        self
    }

    /// Declares that this app calls another Rondine app, by that app's name; the code then uses
    /// `ctx.app("billing")`. See [`crate::calls`].
    pub fn calls(mut self, app: &'static str) -> Self {
        if self.calls.is_empty() {
            self = self.on_message(crate::calls::handler());
        }
        self.calls.push(app);
        self
    }

    /// Checks names, routes and references. Adapters call this at startup.
    pub fn validate(&self) -> std::result::Result<(), Vec<String>> {
        let mut errs = Vec::new();
        if let Err(e) = validate_resource_name("app", &self.name) {
            errs.push(e);
        }
        let mut seen = std::collections::HashSet::new();
        for c in &self.calls {
            if let Err(e) = validate_resource_name("called app", c) {
                errs.push(e);
            }
            if !seen.insert(("called app", *c)) {
                errs.push(format!("called app `{c}` is declared twice"));
            }
        }
        if self.calls.is_empty() && self.queues.iter().any(|q| q.name == crate::calls::QUEUE) {
            errs.push(format!("queue name `{}` is reserved for calls to other apps", crate::calls::QUEUE));
        }
        for t in &self.tables {
            if let Err(e) = validate_resource_name("table", t.name) {
                errs.push(e);
            }
            if !seen.insert(("table", t.name)) {
                errs.push(format!("table `{}` is registered twice", t.name));
            }
        }
        for b in &self.buckets {
            if b.name == crate::assets::BUCKET {
                errs.push(format!("bucket name `{}` is reserved for the app's static files", b.name));
            }
            if let Err(e) = validate_resource_name("bucket", b.name) {
                errs.push(e);
            }
            if !seen.insert(("bucket", b.name)) {
                errs.push(format!("bucket `{}` is registered twice", b.name));
            }
        }
        for q in &self.queues {
            if let Err(e) = validate_resource_name("queue", q.name) {
                errs.push(e);
            }
        }
        let mut consumers = std::collections::HashSet::new();
        for h in &self.message_handlers {
            if !consumers.insert(h.queue.name) {
                errs.push(format!("queue `{}` has more than one consumer", h.queue.name));
            }
        }
        for h in &self.change_handlers {
            if !self.tables.iter().any(|t| t.name == h.table) {
                errs.push(format!("change handler `{}` watches table `{}`, which is not registered", h.name, h.table));
            }
        }
        let mut names = std::collections::HashSet::new();
        for s in &self.schedules {
            if let Err(e) = &s.cron {
                errs.push(format!("schedule `{}`: {e}", s.name));
            }
            if !names.insert(s.name) {
                errs.push(format!("schedule `{}` is registered twice", s.name));
            }
        }
        let mut config_names = std::collections::HashSet::new();
        for (kind, name) in self.vars.iter().map(|v| ("variable", v.name)).chain(self.secrets.iter().map(|s| ("secret", s.name))) {
            if let Err(e) = validate_config_name(kind, name) {
                errs.push(e);
            }
            if !config_names.insert(name) {
                errs.push(format!("`{name}` is declared twice (variables and secrets share one namespace)"));
            }
        }
        let mut routes = std::collections::HashSet::new();
        for e in &self.endpoints {
            if let Err(msg) = parse_route(e.path) {
                errs.push(format!("endpoint `{}`: {msg}", e.name));
            }
            if e.timeout.is_zero() || e.timeout > crate::limits::MAX_RESPONSE_DEADLINE {
                errs.push(format!("endpoint `{}`: the timeout must be 1 to {} seconds", e.name, crate::limits::MAX_RESPONSE_DEADLINE.as_secs()));
            }
            let shape: Vec<String> = e
                .path
                .split('/')
                .map(|s| if s.starts_with('{') { "{}".to_owned() } else { s.to_owned() })
                .collect();
            if !routes.insert((e.method.clone(), shape)) {
                errs.push(format!("route {} {} is registered twice", e.method, e.path));
            }
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(errs)
        }
    }

    pub fn manifest(&self) -> Manifest {
        Manifest {
            app: self.name.clone(),
            rondine_version: env!("CARGO_PKG_VERSION"),
            endpoints: self
                .endpoints
                .iter()
                .map(|e| EndpointInfo { name: e.name, method: e.method.to_string(), path: e.path })
                .collect(),
            tables: self.tables.clone(),
            buckets: self.buckets.clone(),
            queues: self.queues.clone(),
            change_handlers: self
                .change_handlers
                .iter()
                .map(|h| ChangeHandlerInfo { name: h.name, table: h.table, origin: h.origin })
                .collect(),
            message_handlers: self
                .message_handlers
                .iter()
                .map(|h| MessageHandlerInfo { name: h.name, queue: h.queue.name })
                .collect(),
            schedules: self
                .schedules
                .iter()
                .map(|s| ScheduleInfo {
                    name: s.name,
                    cron: s.cron.as_ref().map(|c| c.expr().to_owned()).unwrap_or_default(),
                    run: s.run,
                })
                .collect(),
            vars: self.vars.clone(),
            secrets: self.secrets.clone(),
            calls: self.calls.clone(),
            models: self.models.clone(),
        }
    }

    // ------------------------------------------------------------ dispatch

    /// The context of one piece of work; it notices what the work does if telemetry or the log level
    /// asks for it.
    pub(crate) async fn work(&self, ctx: &Ctx, trace: Option<Trace>) -> Ctx {
        let otel = self.otel.config(&**ctx.platform()).map(|_| self.otel.clone());
        let ctx = ctx.for_work(trace, otel);
        let lines = ctx.logs(Level::Debug);
        if !lines && ctx.otel.is_none() {
            return ctx;
        }
        if !crate::watch::payloads(&**ctx.platform()) {
            return ctx.watched(lines, None);
        }
        match crate::watch::secrets(&**ctx.platform(), self.secrets.iter().map(|s| s.name)).await {
            Ok(secrets) => {
                // an encrypted field also comes in requests, by the same name
                let encrypted = self.tables.iter().flat_map(|t| t.encrypted);
                let fields: Vec<&'static str> = self.sensitive.iter().chain(encrypted).copied().collect();
                ctx.watched(true, Some(crate::watch::Hide::new(&fields, secrets)))
            }
            Err(e) => {
                crate::warn!(ctx, "contents are not logged: a secret could not be read, so it could not be hidden", error = e.message());
                ctx.watched(true, None)
            }
        }
    }

    /// Sends the telemetry that waits, if the environment has any (see [`crate::otel`]). Adapters call it
    /// when a piece of work is done. Never fails, and takes a few seconds at most.
    pub fn flush(&self, ctx: &Ctx) -> BoxFuture<'static, ()> {
        crate::otel::flush(self.otel.clone(), self.name.clone(), ctx.platform().clone())
    }

    /// Lets a streaming response send the telemetry with its end.
    pub fn flush_after_stream(&self, ctx: &Ctx, mut res: RawResponse) -> RawResponse {
        if self.otel.config(&**ctx.platform()).is_some() {
            res.body = match res.body {
                Body::Stream(s) => Body::Stream(s.then(self.flush(ctx))),
                full => full,
            };
        }
        res
    }

    /// Sends the telemetry before the response is complete: for targets that stop the process then.
    pub async fn flush_with(&self, ctx: &Ctx, res: RawResponse) -> RawResponse {
        if matches!(res.body, Body::Full(_)) {
            self.flush(ctx).await;
        }
        self.flush_after_stream(ctx, res)
    }

    /// How long this request may take until its response starts. Adapters stop it after that.
    pub fn deadline(&self, req: &RawRequest) -> Duration {
        let endpoint = self.endpoints.iter().find(|e| e.method == req.method && match_route(e.path, &req.path).is_some());
        endpoint.map_or(crate::limits::RESPONSE_DEADLINE, |e| e.timeout)
    }

    /// Routes and runs an HTTP request. Also answers browsers' preflight requests and adds the
    /// CORS headers for the websites the environment allows (see [`crate::cors`]).
    pub async fn handle_http(&self, ctx: &Ctx, req: RawRequest) -> RawResponse {
        // only callers the cloud has let in may name the trace; for others it is noted, not used
        let caller = req.header_str(TRACEPARENT).and_then(Trace::parse);
        let trusted = ctx.var(crate::calls::PRIVATE_VAR).is_some_and(|v| v == "1");
        let ctx = &self.work(ctx, caller.filter(|_| trusted)).await;
        let copy = ctx.watch.as_ref().map(|w| (w, crate::watch::Request::of(&req)));
        let (method, path, started) = (req.method.clone(), req.path.clone(), ctx.now());
        // the route, not the path: paths have customer numbers and the like in them
        let route = self.endpoints.iter().find(|e| e.method == method && match_route(e.path, &path).is_some()).map(|e| e.path);
        let res = self.answer_http(ctx, req).await.with_header(crate::log::TRACE_HEADER, &ctx.trace().id());
        if let Some((w, req)) = copy {
            w.received(&req, &res);
        }
        let status = res.status.as_u16();
        // files and unknown paths are only noise, unless something broke
        let level = match (status, route) {
            (500.., _) => Level::Error,
            (_, Some(_)) => Level::Info,
            _ => Level::Debug,
        };
        if let Some(o) = ctx.otel.as_ref().filter(|_| level != Level::Debug) {
            let mut about = vec![("http.request.method", method.to_string()), ("http.response.status_code", status.to_string())];
            about.extend(route.map(|r| ("http.route", r.to_owned())));
            let error = (status >= 500).then(|| (status.to_string(), res.cause.clone().unwrap_or_else(|| format!("HTTP {status}"))));
            let name = route.map_or_else(|| method.to_string(), |r| format!("{method} {r}"));
            o.work(ctx, Work { name, kind: "http", started, about, error });
        }
        if ctx.logs(level) {
            let mut line = Line::new(ctx, level, format!("{method} {}", route.unwrap_or("(no route)")))
                .field("kind", "http")
                .field("status", &status)
                .field("ms", &elapsed(ctx, started));
            if let Some(c) = &res.cause {
                line = line.field("error", c);
            }
            if let Some(c) = caller.filter(|_| !trusted) {
                line = line.field("caller_trace", &c.id());
            }
            ctx.write(line);
        }
        res
    }

    async fn answer_http(&self, ctx: &Ctx, req: RawRequest) -> RawResponse {
        let cors = Cors::new(ctx, &req.headers);
        if req.method == Method::OPTIONS {
            let methods: Vec<Method> =
                self.endpoints.iter().filter(|e| match_route(e.path, &req.path).is_some()).map(|e| e.method.clone()).collect();
            // an endpoint the app declares for OPTIONS answers itself
            if !methods.is_empty() && !methods.contains(&Method::OPTIONS) {
                if let Some(res) = cors.preflight(&req, &methods) {
                    return res;
                }
            }
        }
        cors.apply(self.route_http(ctx, req).await)
    }

    async fn route_http(&self, ctx: &Ctx, mut req: RawRequest) -> RawResponse {
        if req.body.len() > MAX_BODY_BYTES {
            return ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "request body is larger than the portable 6 MB")
                .into_response();
        }
        let mut path_matched = false;
        let mut has_get = false;
        for e in &self.endpoints {
            if let Some(params) = match_route(e.path, &req.path) {
                path_matched = true;
                has_get |= e.method == Method::GET;
                if e.method == req.method {
                    req.set_params(params);
                    let mut res = (e.handler)(ctx.clone(), req).await;
                    match res.body {
                        Body::Full(ref b) if b.len() > MAX_BODY_BYTES => {
                            return ApiError::internal("response body is larger than the portable 6 MB").into_response();
                        }
                        Body::Stream(s) => res.body = Body::Stream(crate::stream::enforce_limits(ctx, s)),
                        Body::Full(_) => {}
                    }
                    return res;
                }
            }
        }
        if !has_get && (req.method == Method::GET || req.method == Method::HEAD) {
            if let Some(res) = self.assets.serve(ctx, &req).await {
                return res;
            }
        }
        if path_matched {
            ApiError::new(StatusCode::METHOD_NOT_ALLOWED, format!("{} is not allowed here", req.method)).into_response()
        } else {
            ApiError::not_found(format!("no route for {}", req.path)).into_response()
        }
    }

    /// Delivers a change to the matching change handlers. Writes made in other regions
    /// only reach handlers registered with `origin = any`.
    pub async fn handle_change(&self, ctx: &Ctx, change: RawChange) -> Result<()> {
        let trace = change.doc.meta.trace.as_deref().and_then(Trace::parse);
        let mut delivered = false;
        let local = change.doc.meta.origin == ctx.region();
        let mut first_err = None;
        for h in self.change_handlers.iter().filter(|h| h.table == change.table) {
            if h.origin == ChangeOrigin::Local && !local {
                continue;
            }
            // each handler is a piece of work of its own
            let ctx = &self.work(ctx, trace).await;
            if let Some(w) = ctx.watch.as_ref().filter(|_| !std::mem::replace(&mut delivered, true)) {
                w.delivered("change", &change.table, || change.doc.body.clone().unwrap_or_default());
            }
            let started = ctx.now();
            let done = (h.handler)(ctx.clone(), change.clone()).await;
            finished(ctx, "change", h.name, started, &done, &[("table", change.table.as_str().into())]);
            if let Err(e) = done {
                first_err.get_or_insert(Error::new(e.kind(), format!("{}: {}", h.name, e.message())));
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Whether some handler consumes this queue.
    pub fn has_consumer(&self, queue: &str) -> bool {
        self.message_handlers.iter().any(|h| h.queue.name == queue)
    }

    pub fn max_attempts(&self, queue: &str) -> u32 {
        self.queues.iter().find(|q| q.name == queue).map_or(1, |q| q.max_attempts)
    }

    /// Delivers a queue message to its consumer.
    pub async fn handle_message(&self, ctx: &Ctx, mut message: RawMessage) -> Result<()> {
        let (trace, body) = crate::log::out_of_message(message.body);
        message.body = body;
        let ctx = &self.work(ctx, trace).await;
        if let Some(w) = &ctx.watch {
            w.delivered("message", &message.queue, || serde_json::from_slice(&message.body).unwrap_or_else(|_| "(not valid JSON)".into()));
        }
        let h = self
            .message_handlers
            .iter()
            .find(|h| h.queue.name == message.queue)
            .ok_or_else(|| Error::not_found(format!("no consumer for queue `{}`", message.queue)))?;
        let (started, about) = (ctx.now(), [("message_id", message.id.as_str().into()), ("attempt", message.attempt.into())]);
        let done = (h.handler)(ctx.clone(), message).await;
        finished(ctx, "message", h.queue.name, started, &done, &about);
        done
    }

    /// Runs a schedule by name.
    pub async fn handle_tick(&self, ctx: &Ctx, mut tick: Tick) -> Result<()> {
        let ctx = &self.work(ctx, None).await;
        tick.deadline = Timestamp::from_millis(ctx.now().as_millis() + crate::limits::MAX_TICK_DURATION.as_millis() as i64);
        let s = self
            .schedules
            .iter()
            .find(|s| s.name == tick.name)
            .ok_or_else(|| Error::not_found(format!("no schedule named `{}`", tick.name)))?;
        let started = ctx.now();
        let done = (s.handler)(ctx.clone(), tick).await;
        finished(ctx, "schedule", s.name, started, &done, &[]);
        done
    }
}

/// Checks a route pattern: starts with `/`, `{name}` segments are identifiers.
pub fn parse_route(path: &str) -> std::result::Result<Vec<String>, String> {
    if !path.starts_with('/') {
        return Err(format!("route `{path}` must start with `/`"));
    }
    let mut params = Vec::new();
    for seg in path.split('/').skip(1) {
        if let Some(inner) = seg.strip_prefix('{') {
            let name = inner.strip_suffix('}').ok_or_else(|| format!("route `{path}`: unclosed `{{`"))?;
            if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(format!("route `{path}`: bad parameter name `{name}`"));
            }
            if params.iter().any(|p| p == name) {
                return Err(format!("route `{path}`: parameter `{name}` appears twice"));
            }
            params.push(name.to_owned());
        } else if seg.contains('{') || seg.contains('}') {
            return Err(format!("route `{path}`: a parameter must be a whole segment"));
        }
    }
    Ok(params)
}

fn match_route(pattern: &str, path: &str) -> Option<Vec<(String, String)>> {
    let pattern_segs: Vec<&str> = pattern.trim_end_matches('/').split('/').collect();
    let path_segs: Vec<&str> = path.trim_end_matches('/').split('/').collect();
    if pattern_segs.len() != path_segs.len() {
        return None;
    }
    let mut params = Vec::new();
    for (p, s) in pattern_segs.iter().zip(&path_segs) {
        if let Some(name) = p.strip_prefix('{').and_then(|n| n.strip_suffix('}')) {
            if s.is_empty() {
                return None;
            }
            params.push((name.to_owned(), percent_decode(s)?));
        } else if p != s {
            return None;
        }
    }
    Some(params)
}

/// Decodes `%XX` escapes; `None` if the result is not UTF-8.
pub fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn elapsed(ctx: &Ctx, since: Timestamp) -> i64 {
    (ctx.now().as_millis() - since.as_millis()).max(0)
}

/// The line about a piece of work that isn't a request.
fn finished(ctx: &Ctx, kind: &str, name: &str, started: Timestamp, done: &Result<()>, about: &[(&str, serde_json::Value)]) {
    if let Some(o) = &ctx.otel {
        let about = match kind {
            "message" => vec![("messaging.destination.name", name.to_owned()), ("messaging.operation.name", "process".to_owned())],
            "change" => vec![("rondine.handler", name.to_owned())],
            _ => vec![("rondine.schedule", name.to_owned())],
        };
        let error = done.as_ref().err().map(|e| (format!("{:?}", e.kind()), e.message().to_owned()));
        o.work(ctx, Work { name: format!("{kind} {name}"), kind, started, about, error });
    }
    let level = if done.is_ok() { Level::Info } else { Level::Error };
    if !ctx.logs(level) {
        return;
    }
    let mut line = Line::new(ctx, level, format!("{kind} {name}")).field("kind", kind).field("ok", &done.is_ok()).field("ms", &elapsed(ctx, started));
    for (k, v) in about {
        line = line.field(k, v);
    }
    if let Err(e) = done {
        line = line.field("error", e.message());
    }
    ctx.write(line);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes() {
        assert_eq!(parse_route("/a/{x}/b/{y}").unwrap(), vec!["x", "y"]);
        assert!(parse_route("a").is_err());
        assert!(parse_route("/a/{x").is_err());
        assert!(parse_route("/a/x{y}").is_err());
        let p = match_route("/customers/{id}/orders", "/customers/c%201/orders").unwrap();
        assert_eq!(p, vec![("id".to_owned(), "c 1".to_owned())]);
        assert!(match_route("/customers/{id}", "/customers/").is_none());
        assert!(match_route("/a", "/b").is_none());
    }
}
