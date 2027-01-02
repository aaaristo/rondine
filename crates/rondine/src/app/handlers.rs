//! What `#[endpoint]`, `#[on_change]`, `#[on_message]`, `#[on_upload]` and `#[schedule]` create.

use crate::blob::{BlobRef, Bucket};
use crate::change::{Change, ChangeOrigin, RawChange};
use crate::ctx::Ctx;
use crate::entity::Entity;
use crate::error::{Error, Result};
use crate::http::{Method, RawRequest, RawResponse};
use crate::queue::{Message, QueueDescriptor, RawMessage};
use crate::schedule::{Cron, RunPolicy, Tick};
use crate::sign_in::TakesUser;
use crate::BoxFuture;
use std::sync::Arc;
use std::time::Duration;

type HttpHandler = Arc<dyn Fn(Ctx, RawRequest) -> BoxFuture<'static, RawResponse> + Send + Sync>;
/// Who answers the requests of an endpoint.
#[derive(Clone)]
pub(super) enum Handler {
    Own(HttpHandler),
    OfApp(Arc<dyn super::AppHandler>),
}

type ChangeFn = Arc<dyn Fn(Ctx, RawChange) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type MessageFn = Arc<dyn Fn(Ctx, RawMessage) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type UploadFn = Arc<dyn Fn(Ctx, BlobRef) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type TickFn = Arc<dyn Fn(Ctx, Tick) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Return type of change, message, upload and schedule handlers: `Result<(), E>` or `()`.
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

/// An HTTP endpoint. Created by `#[endpoint]`.
#[derive(Clone)]
pub struct EndpointDef {
    pub method: Method,
    pub path: &'static str,
    pub name: &'static str,
    /// How long it may take until the response starts.
    pub timeout: Duration,
    /// Whether it takes a [`User`](crate::User).
    pub user: TakesUser,
    /// Whether others may use it as a tool.
    pub tool: Option<super::EndpointTool>,
    pub(super) handler: Handler,
}

impl EndpointDef {
    #[doc(hidden)]
    pub fn new<F>(method: Method, path: &'static str, name: &'static str, handler: F) -> Self
    where
        F: Fn(Ctx, RawRequest) -> BoxFuture<'static, RawResponse> + Send + Sync + 'static,
    {
        EndpointDef { method, path, name, timeout: crate::limits::RESPONSE_DEADLINE, user: TakesUser::No, tool: None, handler: Handler::Own(Arc::new(handler)) }
    }

    /// One that answers with the help of the whole app. It needs a user, and checks that by itself.
    #[doc(hidden)]
    pub fn of_app(method: Method, path: &'static str, name: &'static str, handler: Arc<dyn super::AppHandler>) -> Self {
        EndpointDef { method, path, name, timeout: crate::limits::RESPONSE_DEADLINE, user: TakesUser::Required, tool: None, handler: Handler::OfApp(handler) }
    }

    #[doc(hidden)]
    pub fn tool(mut self, tool: super::EndpointTool) -> Self {
        self.tool = Some(tool);
        self
    }

    /// At most [`MAX_RESPONSE_DEADLINE`](crate::limits::MAX_RESPONSE_DEADLINE).
    #[doc(hidden)]
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = d;
        self
    }

    /// What its arguments say.
    #[doc(hidden)]
    pub fn takes(mut self, user: TakesUser) -> Self {
        self.user = self.user.max(user);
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
    pub(super) handler: ChangeFn,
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
    pub(super) handler: MessageFn,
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

    /// For a queue that is only known when the app is built, with the messages as they are.
    #[doc(hidden)]
    pub fn on_queue<F>(name: &'static str, queue: QueueDescriptor, f: F) -> Self
    where
        F: Fn(Ctx, RawMessage) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    {
        MessageHandlerDef { name, queue, handler: Arc::new(f) }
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

/// Runs for new files in a bucket. Created by `#[on_upload]`.
#[derive(Clone)]
pub struct UploadHandlerDef {
    pub name: &'static str,
    pub bucket: &'static str,
    /// Only files whose key starts with this; empty for all.
    pub prefix: &'static str,
    pub(super) handler: UploadFn,
}

impl UploadHandlerDef {
    #[doc(hidden)]
    pub fn new<B, F>(name: &'static str, prefix: &'static str, f: F) -> Self
    where
        B: Bucket,
        F: Fn(Ctx, BlobRef) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    {
        UploadHandlerDef { name, bucket: B::NAME, prefix, handler: Arc::new(f) }
    }

    pub fn wants(&self, bucket: &str, key: &str) -> bool {
        self.bucket == bucket && key.starts_with(self.prefix)
    }
}

pub trait IntoUploadHandler {
    fn into_upload_handler(self) -> UploadHandlerDef;
}
impl IntoUploadHandler for UploadHandlerDef {
    fn into_upload_handler(self) -> UploadHandlerDef {
        self
    }
}

/// A cron job. Created by `#[schedule]`.
#[derive(Clone)]
pub struct ScheduleDef {
    pub name: &'static str,
    pub cron: std::result::Result<Cron, String>,
    pub run: RunPolicy,
    pub(super) handler: TickFn,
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
