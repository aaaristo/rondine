use crate::provider;
use crate::{Address, Attachment, Mailer};
use rondine::email::{Email, Provider, Setting};
use rondine::{Ctx, Error, Result};

/// An email being written: [`EmailCtx::email`](crate::EmailCtx::email) starts it and [`send`](Draft::send) sends it.
#[derive(Clone)]
#[must_use = "an email is only sent by `.send().await`"]
pub struct Draft {
    ctx: Ctx,
    mailer: Mailer,
    email: Email,
}

/// An email that the provider has taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    /// The provider's ID for it, to find it on the provider's page. Empty if the provider didn't say.
    pub message: String,
}

impl Draft {
    pub(crate) fn new(ctx: Ctx, mailer: Mailer) -> Self {
        Draft { ctx, mailer, email: Email { mailer: mailer.name.to_owned(), ..Email::default() } }
    }

    /// A recipient: `"ada@example.com"`, or `("Ada", "ada@example.com")` with a name. Call it again for more; they see
    /// each other's addresses.
    pub fn to(mut self, address: impl Into<Address>) -> Self {
        self.email.to.push(address.into());
        self
    }
    pub fn cc(mut self, address: impl Into<Address>) -> Self {
        self.email.cc.push(address.into());
        self
    }
    /// A recipient that the others don't see.
    pub fn bcc(mut self, address: impl Into<Address>) -> Self {
        self.email.bcc.push(address.into());
        self
    }
    /// Where answers go, if not to the sender.
    pub fn reply_to(mut self, address: impl Into<Address>) -> Self {
        self.email.reply_to.push(address.into());
        self
    }
    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.email.subject = subject.into();
        self
    }
    /// Escape everything in it that comes from users.
    pub fn html(mut self, html: impl Into<String>) -> Self {
        self.email.html = Some(html.into());
        self
    }
    /// The same without formatting, for programs that don't show HTML. Send both if you can.
    pub fn text(mut self, text: impl Into<String>) -> Self {
        self.email.text = Some(text.into());
        self
    }
    /// Adds a file. Providers refuse some types, such as programs.
    pub fn attach(mut self, file: Attachment) -> Self {
        self.email.attachments.push(file);
        self
    }
    /// The same for every attempt to send this email and different for every other one, such as `receipt-17`, or `s.key()`
    /// in a workflow step. A provider that knows IDs doesn't send it twice: Resend for 24 hours, if everything else
    /// in the email is the same as well. Postmark ignores it (see the [crate]).
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.email.id = Some(id.into());
        self
    }

    /// Hands the email to the provider of this environment, or keeps it on a local target.
    pub async fn send(self) -> Result<Sent> {
        let Draft { ctx, mailer, mut email } = self;
        let var = mailer.var();
        let setting = ctx.var(&var).ok_or_else(|| Error::internal(format!("the mailer `{}` is not registered: add it to `App::mailers`", mailer.name)))?;
        let setting = Setting::parse(&setting).map_err(|e| Error::internal(format!("`{var}`: {e}")))?;
        email.from = setting.from;
        email.check()?;
        let started = ctx.now();
        let message = match (ctx.platform().outbox(), setting.provider) {
            (Some(outbox), _) => outbox.keep(email)?,
            (None, Provider::Local) => return Err(Error::internal(format!("`{var}` is not set on this target, so nobody sends the emails of `{}`", mailer.name))),
            (None, by) => provider::send(&ctx, mailer, by, &email).await?,
        };
        let ms = ctx.now().as_millis() - started.as_millis();
        rondine::debug!(ctx, "email sent", mailer = mailer.name, message = message, ms = ms);
        Ok(Sent { message })
    }
}
