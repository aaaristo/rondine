//! Emails that arrive: what the adapters, the deploy crate and `rondine-email` share about them.
//!
//! `rondine-email` is what apps use. On every target an email is stored in the app's bucket [`BUCKET`] first. Then
//! a message about it, [`Arrived`], goes into the [`queue`] of its mailbox. So a handler gets the retries and the
//! dead-letter queue that messages have, and no message has to carry a whole email.
//!
//! Azure and Google Cloud have no service that receives emails. There a small generated Worker at Cloudflare gets them, and
//! gives them to the app in two requests to [`ROUTE`]: it asks where to store an email ([`Ask`]), uploads it straight to the
//! bucket, and then says that it is there.

use crate::blob::PresignMethod;
use crate::ctx::Ctx;
use crate::email::Address;
use crate::error::{Error, ErrorKind, Result};
use crate::http::{ApiError, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use crate::App;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::Duration;

/// Where emails are until they are handled. The app's own code can't declare a bucket with this name.
pub const BUCKET: &str = "app-emails";
/// The days after which a cloud deletes a stored email: as long as a dead-letter queue keeps the message about it.
pub const KEEP_DAYS: u32 = 14;
/// The whole email as it travels, in which Base64 makes a file a third larger.
pub const MAX_BYTES: usize = 25 * 1024 * 1024;
/// How often an email is tried before its message moves to the dead-letter queue.
pub const MAX_ATTEMPTS: u32 = 5;
pub const MAX_MAILBOXES: usize = 50;
/// Where the generated Worker talks to the app.
pub const ROUTE: &str = "/_rondine/email";
/// The header with which the Worker proves that it is the app's.
pub const HEADER: &str = "x-rondine-mail";
/// The secret with the header's value. `rondine up` creates it.
pub const SECRET: &str = "RONDINE_MAIL_SECRET";
/// What Cloudflare calls itself in `Authentication-Results`, in the first one of an email.
pub const CLOUDFLARE: &str = "mx.cloudflare.net";
const QUEUE_PREFIX: &str = "app-email-";

/// The queue of a mailbox.
pub fn queue(mailbox: &str) -> String {
    format!("{QUEUE_PREFIX}{mailbox}")
}
/// Whether the messages of a queue are about emails, and so have addresses of people.
pub fn is_queue(queue: &str) -> bool {
    queue.starts_with(QUEUE_PREFIX)
}

/// A mailbox the app declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailboxInfo {
    pub name: String,
    /// The variable with its address.
    pub var: String,
}

/// What an environment says about a mailbox.
#[derive(Clone, PartialEq, Eq)]
pub enum Setting {
    /// Nobody said anything: fine for a local target only.
    Unset,
    /// It doesn't receive here, on purpose.
    Nowhere,
    At(Address),
}

impl Setting {
    /// What a mailbox has until an environment says an address.
    pub const DEFAULT: &'static str = "local";
    pub const NOWHERE: &'static str = "none";

    /// The error doesn't repeat the setting, because it has an address.
    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        match text {
            Self::DEFAULT => return Ok(Setting::Unset),
            Self::NOWHERE => return Ok(Setting::Nowhere),
            _ => {}
        }
        let address = Address::new(text.to_ascii_lowercase());
        if let Some(why) = address.problem() {
            return Err(format!("the mailbox's address is not valid: {why}. It has to be like `support@in.acme.com`"));
        }
        if text.contains('+') {
            return Err("a mailbox's address has no `+`: everything after one belongs to the address before it".to_owned());
        }
        Ok(Setting::At(address))
    }
    pub fn address(&self) -> Option<&Address> {
        match self {
            Setting::At(a) => Some(a),
            _ => None,
        }
    }
}

/// An address without its `+tag`, in lowercase, and the tag as it was written.
pub fn without_tag(address: &str) -> (String, Option<&str>) {
    let Some((user, domain)) = address.rsplit_once('@') else { return (address.to_ascii_lowercase(), None) };
    let (user, tag) = user.split_once('+').map_or((user, None), |(u, t)| (u, Some(t)));
    (format!("{user}@{domain}").to_ascii_lowercase(), tag.filter(|t| !t.is_empty()))
}

/// The mailbox that an email to `recipient` is for. `setting` reads the variable of a mailbox.
pub fn find<'a>(mailboxes: &'a [MailboxInfo], setting: impl Fn(&str) -> Option<String>, recipient: &str) -> Option<&'a MailboxInfo> {
    let (wanted, _) = without_tag(recipient);
    mailboxes.iter().find(|m| {
        let set = setting(&m.var).and_then(|s| Setting::parse(&s).ok());
        set.as_ref().and_then(Setting::address).is_some_and(|a| a.email() == wanted)
    })
}

/// The mailboxes that have an address, with it.
pub fn addresses(mailboxes: &[MailboxInfo], setting: impl Fn(&str) -> Option<String>) -> Vec<(String, String)> {
    let at = |m: &MailboxInfo| Some((m.name.clone(), Setting::parse(&setting(&m.var)?).ok()?.address()?.email().to_owned()));
    mailboxes.iter().filter_map(at).collect()
}

/// What a provider found out about the sender in the email's `From`, by DMARC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SenderCheck {
    /// The email really comes from the domain in `From`.
    Passed,
    /// Somebody else may have written the address there.
    Failed,
    /// The domain doesn't say who may send for it, or nobody checked.
    #[default]
    Unknown,
}

/// What a provider found when it looked for something bad.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scan {
    Clean,
    Found,
    /// Nobody looked, or couldn't tell.
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Checks {
    pub sender: SenderCheck,
    pub spam: Scan,
    pub virus: Scan,
}

/// The message about a stored email. Its `Debug` output has no address.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Arrived {
    /// In [`BUCKET`].
    pub key: String,
    /// For whom this delivery is, from the SMTP envelope.
    pub to: String,
    /// Where an error goes, from the SMTP envelope. Empty for an email that is such an error itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub returns_to: Option<String>,
    #[serde(default)]
    pub checks: Checks,
    /// The server whose `Authentication-Results` at the top of the email says what it found out about the sender. Without
    /// one, `checks` says it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub results_by: Option<String>,
}

impl Arrived {
    pub fn to_message(&self) -> Bytes {
        serde_json::to_vec(self).unwrap_or_default().into()
    }
    pub fn from_message(body: &[u8]) -> Result<Self> {
        // the cause could repeat an address
        serde_json::from_slice(body).map_err(|e| Error::invalid(format!("not a message about an email (line {}, column {})", e.line(), e.column())))
    }
}

impl fmt::Debug for Arrived {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Arrived").field("key", &self.key).field("checks", &self.checks).finish_non_exhaustive()
    }
}

/// What the generated Worker asks. Its `Debug` output would have an address, so there is none.
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Ask {
    /// Where to store an email to this address.
    Store { to: String },
    /// The email is stored.
    Stored { key: String, to: String, returns_to: Option<String> },
}

/// The key of a new email.
pub fn new_key(ctx: &Ctx) -> String {
    format!("{}.eml", ctx.ulid())
}

impl App {
    /// Whether an email to `recipient` is for one of the app's mailboxes.
    pub fn has_mailbox(&self, ctx: &Ctx, recipient: &str) -> bool {
        find(self.mailboxes(), |v| ctx.var(v), recipient).is_some()
    }

    /// Tells the handler of its mailbox about an email that is in [`BUCKET`]. `NotFound` if it is for none of them, and
    /// `LimitExceeded` if it is too large, which doesn't change with another attempt. No error has an address.
    pub async fn email_stored(&self, ctx: &Ctx, arrived: &Arrived) -> Result<()> {
        let mailbox = find(self.mailboxes(), |v| ctx.var(v), &arrived.to).ok_or_else(|| Error::not_found("an email is for none of the app's mailboxes"))?;
        let stored = ctx.platform().blobs().head(BUCKET, &arrived.key).await?.ok_or_else(|| Error::unavailable("an email is not in its bucket"))?;
        if stored.size > MAX_BYTES as u64 {
            return Err(Error::limit_exceeded(format!("an email has {} bytes, the portable limit is {MAX_BYTES}", stored.size)));
        }
        ctx.platform().queues().send(&queue(&mailbox.name), arrived.to_message(), Duration::ZERO).await
    }

    /// Answers the generated Worker. Adapters whose cloud can't receive emails call this for [`ROUTE`]. Without such a mailbox the
    /// answer is `{"refuse": true}`. Everything but success means that the email has to come again later, also 404: a cloud can say
    /// that too, while the app isn't there.
    pub async fn handle_email_http(&self, ctx: &Ctx, req: &RawRequest) -> RawResponse {
        let nothing = || ApiError::not_found(format!("no route for {ROUTE}")).into_response();
        if self.mailboxes().is_empty() || req.method != Method::POST {
            return nothing();
        }
        let want = ctx.secret(SECRET).await.unwrap_or_default();
        if want.is_empty() || !req.headers.get(HEADER).is_some_and(|h| crate::front::same(h.as_bytes(), want.as_bytes())) {
            return ApiError::forbidden("only the app's own Worker may use this").into_response();
        }
        let done = async {
            match serde_json::from_slice(&req.body).map_err(|_| Error::invalid("not a question about an email"))? {
                Ask::Store { to } => {
                    if !self.has_mailbox(ctx, &to) {
                        return Err(Error::not_found("no such mailbox"));
                    }
                    let key = new_key(ctx);
                    let upload = ctx.platform().blobs().presign(BUCKET, &key, PresignMethod::Put, Duration::from_secs(600)).await?;
                    Ok(serde_json::json!({ "key": key, "upload": upload }))
                }
                Ask::Stored { key, to, returns_to } => {
                    if !key.strip_suffix(".eml").is_some_and(|k| k.len() == 26 && k.bytes().all(|b| b.is_ascii_alphanumeric())) {
                        return Err(Error::invalid("not the key of an email"));
                    }
                    let arrived = Arrived { key, to, returns_to, checks: Checks::default(), results_by: Some(CLOUDFLARE.to_owned()) };
                    self.email_stored(ctx, &arrived).await.map(|()| serde_json::json!({}))
                }
            }
        };
        match done.await {
            Ok(v) => crate::front::no_store(RawResponse::text(StatusCode::OK, v.to_string())),
            Err(e) if e.kind() == ErrorKind::NotFound => crate::front::no_store(RawResponse::text(StatusCode::OK, r#"{"refuse":true}"#)),
            Err(e) => {
                crate::warn!(ctx, "an email could not be taken", error = e.message());
                crate::front::no_store(e.into_response())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mailbox_has_one_exact_address() {
        assert!(Setting::parse("local") == Ok(Setting::Unset) && Setting::parse("none") == Ok(Setting::Nowhere));
        assert_eq!(Setting::parse("Support@In.Acme.com").ok().unwrap().address().unwrap().email(), "support@in.acme.com");
        for bad in ["", "helpdesk", "@acme.com", "*@acme.com ", "support+x@acme.com", "Support <support@acme.com>", "a@b.com,c@d.com", "a@b.com\n"] {
            let Err(e) = Setting::parse(bad) else { panic!("{bad:?}") };
            assert!(bad.is_empty() || !e.contains(bad), "{e}");
        }
    }

    #[test]
    fn an_email_finds_its_mailbox() {
        let all = ["support", "orders", "off"].map(|n| MailboxInfo { name: n.to_owned(), var: n.to_uppercase() });
        let setting = |v: &str| Some(if v == "OFF" { "none".to_owned() } else { format!("{}@in.acme.com", v.to_lowercase()) });
        let of = |to: &str| find(&all, setting, to).map(|m| m.name.as_str());
        assert_eq!(of("support@in.acme.com"), Some("support"));
        assert_eq!(of("ORDERS+Ab+c@IN.acme.com"), Some("orders"));
        for other in ["support@acme.com", "off@in.acme.com", "none", "x@in.acme.com", "", "+support@in.acme.com"] {
            assert_eq!(of(other), None, "{other}");
        }
        assert_eq!(without_tag("a+B+c@x.com").1, Some("B+c"));
        assert_eq!(without_tag("a+@x.com"), ("a@x.com".to_owned(), None));
    }

    #[test]
    fn a_message_says_no_address_in_errors_and_debug() {
        let a = Arrived { key: "k".into(), to: "ada@example.com".into(), returns_to: Some(String::new()), checks: Checks::default(), results_by: None };
        assert_eq!(Arrived::from_message(&a.to_message()).unwrap(), a);
        assert!(!format!("{a:?}").contains("ada"));
        let e = Arrived::from_message(br#"{"key":"k","to":"a","checks":"ada@example.com"}"#).unwrap_err();
        assert!(!e.message().contains("ada"), "{}", e.message());
        // one that JavaScript wrote
        assert_eq!(Arrived::from_message(br#"{"key":"k","to":"a@b.c"}"#).unwrap().checks, Checks::default());
    }
}
