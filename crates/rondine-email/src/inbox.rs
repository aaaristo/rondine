//! Mailboxes: how the emails that arrive get to the app's handlers.

use crate::parse::Received;
use rondine::app::MessageHandlerDef;
use rondine::blob::{Bucket, BucketDescriptor};
use rondine::mailbox::{self, Arrived, MailboxInfo, Setting};
use rondine::queue::QueueDescriptor;
use rondine::{App, BoxFuture, Ctx, Error, Result};
use std::sync::Arc;

/// Something the app receives emails for. Make it a constant, and name it in `#[on_email(SUPPORT)]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mailbox {
    pub(crate) name: &'static str,
}

impl Mailbox {
    /// `name` is what the app uses it for, such as `support`.
    pub const fn new(name: &'static str) -> Self {
        Mailbox { name }
    }

    /// The variable an environment sets to the address: `MAILBOX_SUPPORT`.
    pub fn var(&self) -> String {
        format!("MAILBOX_{}", self.name.replace('-', "_").to_ascii_uppercase())
    }
}

/// Where the emails are until they are handled.
struct Inbox;
impl Bucket for Inbox {
    const NAME: &'static str = mailbox::BUCKET;
    fn descriptor() -> BucketDescriptor {
        // one target receives, and its queue is there
        BucketDescriptor { name: Self::NAME, replicate: false }
    }
}

type EmailFn = Arc<dyn Fn(Ctx, Received) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Runs for the emails of a mailbox. Created by `#[on_email]`.
#[derive(Clone)]
pub struct EmailHandler {
    name: &'static str,
    mailbox: Mailbox,
    handler: EmailFn,
}

impl EmailHandler {
    #[doc(hidden)]
    pub fn new<F>(name: &'static str, mailbox: Mailbox, f: F) -> Self
    where
        F: Fn(Ctx, Received) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    {
        EmailHandler { name, mailbox, handler: Arc::new(f) }
    }
}

pub trait IntoEmailHandler {
    fn into_email_handler(self) -> EmailHandler;
}
impl IntoEmailHandler for EmailHandler {
    fn into_email_handler(self) -> EmailHandler {
        self
    }
}

/// `App::new("shop").on_email(ticket)`.
pub trait OnEmail {
    /// Registers the handler of a mailbox. Declares the variable with its address.
    ///
    /// # Panics
    /// If the mailbox has a handler already, or its name isn't 1 to 30 lowercase letters, digits and single `-` in between.
    fn on_email(self, handler: impl IntoEmailHandler) -> Self;
}

impl OnEmail for App {
    fn on_email(mut self, handler: impl IntoEmailHandler) -> Self {
        let EmailHandler { name, mailbox, handler } = handler.into_email_handler();
        let plain = |w: &str| !w.is_empty() && w.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
        let good = mailbox.name.len() <= 30 && mailbox.name.split('-').all(plain);
        assert!(good, "mailbox `{}`: a name has 1 to 30 lowercase letters, digits and single `-` in between", mailbox.name);
        assert!(!self.mailboxes().iter().any(|m| m.name == mailbox.name), "mailbox `{}` has two handlers", mailbox.name);
        if self.mailboxes().is_empty() {
            self = self.bucket::<Inbox>();
        }
        let var = mailbox.var();
        // an app is built once per process
        let queue: &'static str = Box::leak(mailbox::queue(mailbox.name).into_boxed_str());
        self = self.var_or(Box::leak(var.clone().into_boxed_str()), Setting::DEFAULT);
        let queue = QueueDescriptor { name: queue, max_attempts: mailbox::MAX_ATTEMPTS };
        let on_message = MessageHandlerDef::on_queue(name, queue, move |ctx, message| {
            let handler = handler.clone();
            Box::pin(async move {
                let arrived = Arrived::from_message(&message.body)?;
                let gone = || Error::not_found(format!("the email is not stored anymore: after {} days it is deleted", mailbox::KEEP_DAYS));
                let stored = ctx.bucket::<Inbox>().try_get(arrived.key.as_str()).await?.ok_or_else(gone)?;
                let mail = Received::read(arrived, stored.bytes);
                if let Some(problem) = mail.problem() {
                    rondine::warn!(ctx, "an email arrived that is not complete", problem = problem);
                }
                handler(ctx, mail).await
            })
        });
        self.mailbox(MailboxInfo { name: mailbox.name.to_owned(), var }, on_message)
    }
}
