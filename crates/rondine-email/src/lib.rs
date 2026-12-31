//! # rondine-email
//!
//! Email for Rondine apps. The app says what it sends emails for; every environment chooses who sends them,
//! without a change to the code. On a local target nothing is sent.
//!
//! ```ignore
//! use rondine_email::prelude::*;
//!
//! const RECEIPTS: Mailer = Mailer::new("receipts").key("EMAIL_KEY");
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
//!     .id(format!("receipt-{}", order.id))
//!     .send()
//!     .await?;
//! ```
//!
//! **Choosing a provider.** In the deploy crate, each environment sets the variable `EMAIL_<NAME>` to the provider and
//! the sender's address, and has its own value of the key:
//! `Env::new().var("EMAIL_RECEIPTS", "postmark:Acme <orders@acme.com>").secret("EMAIL_KEY")`.
//!
//! | Setting | |
//! |---|---|
//! | `postmark:<address>` | [Postmark](https://postmarkapp.com). The key is a server API token |
//! | `resend:<address>` | [Resend](https://resend.com). The key is an API key; one that may only send is enough |
//! | `local` | what a mailer has if nothing is set: only for local targets, and refused for others |
//!
//! `rondine preview` says what a person has to do at the provider before it delivers.
//!
//! **Locally** nothing is ever sent, whatever the setting is, and no key is needed. `rondine start` shows the emails at
//! `/_rondine/emails`. In tests, `rt.emails()?` has them, with every address and attachment.
//!
//! **Never twice.** A handler can run more than once, and an answer can get lost after the email has left. Give every email
//! an ID that is the same for each attempt: [`Draft::id`]. Resend remembers it for 24 hours and doesn't send the email again.
//! **Postmark has nothing like that** and ignores it. If an email must not arrive twice there, send it in a workflow, in a step
//! with `.at_most_once()` from `rondine-workflows`:
//!
//! ```ignore
//! wf.step("receipt", move |s| send_receipt(s, order.clone())).at_most_once().await?;
//! ```
//!
//! **When sending fails**, `ErrorKind::Unavailable` means that another attempt may help, but also that the email may
//! have been sent: only the ID makes another attempt safe. Before that, [`Draft::send`] itself has repeated a request
//! where that can't send anything twice. `Invalid` is about this email, `LimitExceeded` about its size or a quota, `Conflict`
//! about an ID that was used for another email, and `Internal` about the key or the provider's account.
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

use rondine::email::{EmailInfo, Setting};
use rondine::{App, Ctx};

pub mod prelude {
    pub use crate::{Address, AppEmail, Attachment, EmailCtx, Mailer};
}

/// Something the app sends emails for. Make it a constant, and register it with [`AppEmail::mailers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mailer {
    pub(crate) name: &'static str,
    pub(crate) key: Option<&'static str>,
}

impl Mailer {
    /// `name` is what the app uses it for, such as `receipts`.
    pub const fn new(name: &'static str) -> Self {
        Mailer { name, key: None }
    }

    /// The secret with the provider's key. Several mailers can share one.
    pub const fn key(mut self, secret: &'static str) -> Self {
        self.key = Some(secret);
        self
    }

    /// The variable an environment sets to choose the provider and the sender: `EMAIL_RECEIPTS`.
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
            if let Some(key) = m.key.filter(|k| !self.secret_descriptors().iter().any(|s| s.name == *k)) {
                self = self.secret(key);
                keys.push(key);
            }
            // a secret that the app uses for something else, too, is always needed
            self = self.email_info(EmailInfo { var, key: m.key.filter(|k| keys.contains(k)), has_key: m.key.is_some() });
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
