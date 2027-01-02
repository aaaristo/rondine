//! The portable description of an application and the dispatch entry points
//! that adapters call.

mod as_tool;
mod deliver;
mod handlers;
mod manifest;
mod routing;
mod work;

pub use as_tool::{AppHandler, EndpointTool, Hints, Inputs, MAX_TOOL_ANSWER};
pub use handlers::{
    ChangeHandlerDef, EndpointDef, HandlerResult, IntoChangeHandler, IntoEndpoint, IntoMessageHandler, IntoSchedule, IntoUploadHandler,
    MessageHandlerDef, ScheduleDef, UploadHandlerDef,
};
pub use manifest::{ChangeHandlerInfo, EndpointInfo, Manifest, MessageHandlerInfo, PieceInfo, ScheduleInfo, SecretDescriptor, UploadHandlerInfo, VarDescriptor};
pub use manifest::{manifest_on, var_default, Cloud};
pub use routing::{parse_route, percent_decode, too_late};

use crate::blob::{Bucket, BucketDescriptor};
use crate::entity::{Entity, TableDescriptor};
use crate::fan_out::{Piece, PieceDef};
use crate::names::{validate_config_name, validate_resource_name};
use crate::otel::Otel;
use crate::queue::{Message, QueueDescriptor};
use std::sync::Arc;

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
    upload_handlers: Vec<UploadHandlerDef>,
    schedules: Vec<ScheduleDef>,
    pieces: Arc<Vec<PieceDef>>,
    vars: Vec<VarDescriptor>,
    /// What is wrong with calls of [`App::var_on`].
    var_errors: Vec<String>,
    secrets: Vec<SecretDescriptor>,
    jobs: Vec<crate::jobs::JobDef>,
    calls: Vec<&'static str>,
    models: Vec<crate::hosted::ModelInfo>,
    emails: Vec<crate::email::EmailInfo>,
    mailboxes: Vec<crate::mailbox::MailboxInfo>,
    mcp: Vec<&'static str>,
    assets: crate::assets::Assets,
    sensitive: Vec<&'static str>,
    pub(crate) operations: Vec<(&'static str, crate::operate::Handler)>,
    otel: Arc<Otel>,
    sign_in: Arc<crate::sign_in::SignIn>,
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
            upload_handlers: Vec::new(),
            schedules: Vec::new(),
            pieces: Default::default(),
            var_errors: Vec::new(),
            vars: Vec::new(),
            secrets: Vec::new(),
            jobs: Vec::new(),
            calls: Vec::new(),
            models: Vec::new(),
            emails: Vec::new(),
            mailboxes: Vec::new(),
            mcp: Vec::new(),
            assets: Default::default(),
            sensitive: Vec::new(),
            operations: Vec::new(),
            otel: Default::default(),
            sign_in: Default::default(),
        }
    }

    /// Declares a required configuration variable; every environment must set it.
    pub fn var(mut self, name: &'static str) -> Self {
        self.vars.push(VarDescriptor { name, default: None, on: Default::default() });
        self
    }

    /// Declares a configuration variable with a default used when an environment does not set it.
    pub fn var_or(mut self, name: &'static str, default: &'static str) -> Self {
        self.vars.push(VarDescriptor { name, default: Some(default), on: Default::default() });
        self
    }

    /// Another default of a variable on one cloud, for an app that others deploy too, and whose author knows the limits of each
    /// cloud. Comes after the variable itself:
    ///
    /// ```
    /// # use rondine::{App, app::Cloud};
    /// App::new("search").var_or("GROUP_MB", "300").var_on(Cloud::Cloudflare, "GROUP_MB", "32")
    /// # ;
    /// ```
    ///
    /// What an environment or a target sets wins. Local targets and tests use the default of [`App::var_or`]. In your own
    /// project, say such differences in the deploy crate instead, with `.var(..)` on a target.
    pub fn var_on(mut self, cloud: Cloud, name: &'static str, default: &'static str) -> Self {
        match self.vars.iter_mut().find(|v| v.name == name) {
            None => self.var_errors.push(format!("`.var_on(..)` is for the variable `{name}`, which isn't declared before it with `.var(..)` or `.var_or(..)`")),
            Some(v) => {
                if v.on.insert(cloud, default).is_some() {
                    self.var_errors.push(format!("variable `{name}` has two defaults on {}", cloud.name()));
                }
            }
        }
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

    /// Registers a handler for new files in a bucket. See [`crate::arrivals`].
    pub fn on_upload(mut self, handler: impl IntoUploadHandler) -> Self {
        self.add_queue(crate::arrivals::DESCRIPTOR);
        self.upload_handlers.push(handler.into_upload_handler());
        self
    }

    pub fn upload_handlers(&self) -> &[UploadHandlerDef] {
        &self.upload_handlers
    }

    pub fn schedule(mut self, schedule: impl IntoSchedule) -> Self {
        self.schedules.push(schedule.into_schedule());
        self
    }

    /// Registers a handler that [`Ctx::fan_out`](crate::Ctx::fan_out) runs for many inputs at the same time.
    pub fn piece<P: Piece>(mut self, _piece: P) -> Self {
        Arc::make_mut(&mut self.pieces).push(PieceDef::of::<P>());
        self
    }

    pub fn piece_defs(&self) -> &[PieceDef] {
        &self.pieces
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

    /// Registers a job. `rondine-jobs` does this for apps.
    #[doc(hidden)]
    pub fn job(mut self, job: crate::jobs::JobDef) -> Self {
        self.jobs.push(job);
        self
    }

    pub fn job_defs(&self) -> &[crate::jobs::JobDef] {
        &self.jobs
    }

    /// Notes that a declared variable chooses a model. `rondine-models` does this for apps.
    #[doc(hidden)]
    pub fn model_info(mut self, model: crate::hosted::ModelInfo) -> Self {
        self.models.push(model);
        self
    }

    /// Notes that a declared variable chooses who sends emails. `rondine-email` does this for apps.
    #[doc(hidden)]
    pub fn email_info(mut self, email: crate::email::EmailInfo) -> Self {
        self.emails.push(email);
        self
    }

    /// Registers a mailbox: the handler gets the message about each of its emails. `rondine-email` does this for apps.
    #[doc(hidden)]
    pub fn mailbox(mut self, mailbox: crate::mailbox::MailboxInfo, handler: MessageHandlerDef) -> Self {
        self.mailboxes.push(mailbox);
        self.on_message(handler)
    }

    pub fn mailboxes(&self) -> &[crate::mailbox::MailboxInfo] {
        &self.mailboxes
    }

    /// Notes the name of an MCP server that the app uses. `rondine-mcp` does this for apps.
    #[doc(hidden)]
    pub fn mcp_info(mut self, server: &'static str) -> Self {
        self.mcp.push(server);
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
        let declared = self.queues.iter().any(|q| q.name == crate::arrivals::QUEUE && self.upload_handlers.is_empty());
        if declared || self.message_handlers.iter().any(|h| h.queue.name == crate::arrivals::QUEUE) {
            errs.push(format!("queue name `{}` is reserved for new files", crate::arrivals::QUEUE));
        }
        for (i, h) in self.upload_handlers.iter().enumerate() {
            if !self.buckets.iter().any(|b| b.name == h.bucket) {
                errs.push(format!("upload handler `{}` watches bucket `{}`, which is not registered", h.name, h.bucket));
            }
            if let Err(e) = crate::arrivals::check_prefix(h.prefix) {
                errs.push(format!("upload handler `{}`: {e}", h.name));
            }
            if self.upload_handlers[..i].iter().any(|o| o.name == h.name) {
                errs.push(format!("there are two upload handlers `{}`", h.name));
            }
            // S3 and R2 refuse this, and a retry would run both again
            let both = |o: &&UploadHandlerDef| o.bucket == h.bucket && (o.prefix.starts_with(h.prefix) || h.prefix.starts_with(o.prefix));
            if let Some(o) = self.upload_handlers[..i].iter().find(both) {
                errs.push(format!("upload handlers `{}` and `{}` would both get the same files of bucket `{}`; give them prefixes that don't overlap", o.name, h.name, h.bucket));
            }
        }
        let of_mailbox = |q: &str| self.mailboxes.iter().any(|m| crate::mailbox::queue(&m.name) == q);
        for q in self.queues.iter().filter(|q| crate::mailbox::is_queue(q.name) && !of_mailbox(q.name)) {
            errs.push(format!("queue name `{}` is reserved for emails that arrive", q.name));
        }
        if self.mailboxes.is_empty() && self.buckets.iter().any(|b| b.name == crate::mailbox::BUCKET) {
            errs.push(format!("bucket name `{}` is reserved for emails that arrive", crate::mailbox::BUCKET));
        }
        if self.mailboxes.len() > crate::mailbox::MAX_MAILBOXES {
            errs.push(format!("the app has {} mailboxes, the portable limit is {}", self.mailboxes.len(), crate::mailbox::MAX_MAILBOXES));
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
        for (i, p) in self.pieces.iter().enumerate() {
            errs.extend(p.check().err());
            if self.pieces[..i].iter().any(|o| o.name == p.name) {
                errs.push(format!("piece `{}` is registered twice", p.name));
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
        errs.extend(self.var_errors.iter().cloned());
        errs.extend(as_tool::check(self));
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
}
