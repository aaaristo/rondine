//! # rondine-email
//!
//! Email for Rondine apps. The app says what it sends emails for; every environment says from which address,
//! and its cloud sends them. On a local target nothing is sent.
//!
//! ```ignore
//! use rondine_email::prelude::*;
//!
//! const RECEIPTS: Mailer = Mailer::new("receipts");
//!
//! pub fn app() -> App {
//!     App::new("shop").mailers([RECEIPTS]).on_message(send_receipt)
//! }
//!
//! // in any handler
//! ctx.email(RECEIPTS)
//!     .to((&customer.name, &customer.email))
//!     .subject("Your receipt")
//!     .text("Thank you for your order.")
//!     .html("<p>Thank you for your order.</p>")
//!     .attach(Attachment::new("receipt.pdf", "application/pdf", pdf))
//!     .send()
//!     .await?;
//! ```
//!
//! **The sender.** In the deploy crate, each environment sets the variable `EMAIL_<NAME>` to the sender's address:
//! `Env::new().var("EMAIL_RECEIPTS", "Acme <orders@acme.com>")`. The target decides who sends:
//!
//! | Target | Who sends | What it needs |
//! |---|---|---|
//! | AWS | [Amazon SES](https://aws.amazon.com/ses/) | nothing: the app has its own identity |
//! | Cloudflare | [Cloudflare Email Sending](https://developers.cloudflare.com/email-service/) | nothing: the app has its own binding |
//! | Kubernetes, if the variable `EMAIL_SMTP` is set | your own mail server, by SMTP: `smtp://shop@mail.acme.com:587`, or `smtps://` for port 465 | the secret `EMAIL_KEY` with the password, if there is a name before the `@` |
//! | Azure, Google Cloud, servers, Kubernetes | Cloudflare Email Sending | the variable `EMAIL_CLOUDFLARE_ACCOUNT`, and the secret `EMAIL_KEY` with an API token that may only send emails |
//! | local | nobody | nothing |
//!
//! [`Mailer::key`] chooses another name for the secret. If no address is set, the deploy check refuses a cloud target.
//!
//! `rondine preview` looks up what a person still has to do before the provider delivers, such as adding DNS records.
//!
//! **Locally** nothing is ever sent, whatever the setting is, and no key is needed. `rondine start` shows the emails at
//! `/_rondine/emails`. In tests, `rt.emails()?` has them, with every address and attachment.
//!
//! **Never twice.** A handler can run more than once, and an answer can get lost after the email has left. Neither Amazon SES nor
//! Cloudflare takes an ID that would protect against that. If an email must not arrive twice, send it in a workflow, in a
//! step with `.at_most_once()` from `rondine-workflows`:
//!
//! ```ignore
//! wf.step("receipt", move |s| send_receipt(s, order.clone())).at_most_once().await?;
//! ```
//!
//! **When sending fails**, `ErrorKind::Unavailable` means that another attempt may help, but also that the email may
//! have been sent. Before that, [`Draft::send`] itself has repeated a request where the provider said that it sent nothing.
//! `Invalid` is about this email, `LimitExceeded` about its size or a quota, and `Internal` about the key or the provider's account.
//!
//! **What users type in** can't add a recipient or a header: one text is one address, and an address, a name, a
//! subject or a file name with a line break is refused. Escape it yourself in the HTML.
//!
//! **Logs** never have a key, an address or contents of an email, even while `.log_payloads_until(..)` is on. What the
//! app logs itself, and the contents of its own messages and tables, are up to the app.
//!
//! **Not here:** receiving emails, templates and newsletters. `Ok` means that the provider took the email, not that it
//! arrived; bounces are on the provider's page.

mod draft;
mod provider;

pub use draft::{Draft, Sent};
pub use rondine::email::{Address, Attachment, Email, MAX_EMAIL_BYTES, MAX_RECIPIENTS};

use rondine::email::{EmailInfo, Setting, ACCOUNT_VAR, SMTP_VAR};
use rondine::{App, Ctx};

pub mod prelude {
    pub use crate::{Address, AppEmail, Attachment, EmailCtx, Mailer};
}

/// Something the app sends emails for. Make it a constant, and register it with [`AppEmail::mailers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mailer {
    pub(crate) name: &'static str,
    pub(crate) key: &'static str,
}

impl Mailer {
    /// `name` is what the app uses it for, such as `receipts`.
    pub const fn new(name: &'static str) -> Self {
        Mailer { name, key: "EMAIL_KEY" }
    }

    /// Another secret than `EMAIL_KEY` for the provider's key. Only environments with a target that needs a key
    /// have to provide it.
    pub const fn key(mut self, secret: &'static str) -> Self {
        self.key = secret;
        self
    }

    /// The variable an environment sets to the sender's address: `EMAIL_RECEIPTS`.
    pub fn var(&self) -> String {
        format!("EMAIL_{}", self.name.replace('-', "_").to_ascii_uppercase())
    }
}

/// `App::new("shop").mailers([RECEIPTS])`.
pub trait AppEmail {
    /// Registers all mailers of the app, in one call. Declares a variable for each one, and their secrets.
    ///
    /// # Panics
    /// If two mailers have the same name, or a name isn't 1 to 40 lowercase letters, digits and `-`.
    fn mailers(self, mailers: impl IntoIterator<Item = Mailer>) -> Self;
}

impl AppEmail for App {
    fn mailers(mut self, mailers: impl IntoIterator<Item = Mailer>) -> Self {
        let mut keys = Vec::new();
        for m in mailers {
            let good = (1..=40).contains(&m.name.len()) && m.name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
            assert!(good, "mailer `{}`: a name has 1 to 40 lowercase letters, digits and `-`", m.name);
            let var = m.var();
            assert!(!self.var_descriptors().iter().any(|v| v.name == var), "two mailers are named `{}`", m.name);
            // an app is built once per process
            let var: &'static str = Box::leak(var.into_boxed_str());
            self = self.var_or(var, Setting::DEFAULT);
            if !self.var_descriptors().iter().any(|v| v.name == ACCOUNT_VAR) {
                self = self.var_or(ACCOUNT_VAR, "none").var_or(SMTP_VAR, "");
            }
            if !self.secret_descriptors().iter().any(|s| s.name == m.key) {
                self = self.secret(m.key);
                keys.push(m.key);
            }
            // a secret that the app uses for something else, too, is always needed
            self = self.email_info(EmailInfo { var, key: Some(m.key).filter(|k| keys.contains(k)) });
        }
        self
    }
}

/// `ctx.email(RECEIPTS)`.
pub trait EmailCtx {
    /// Starts an email.
    fn email(&self, mailer: Mailer) -> Draft;
}

impl EmailCtx for Ctx {
    fn email(&self, mailer: Mailer) -> Draft {
        Draft::new(self.clone(), mailer)
    }
}
