//! What an email is, the setting that says who sends it, and where a local target keeps it instead.
//!
//! `rondine-email` is what apps use. This is the part that the local adapter, the deploy crate and the
//! `rondine` command share with it. [`Email::check`] is the only way to a provider or to the local page, so
//! what it refuses is refused everywhere.

use crate::error::{Error, Result};
use crate::time::Timestamp;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

/// `to`, `cc` and `bcc` together.
pub const MAX_RECIPIENTS: usize = 50;
/// The texts and the files of an email, as they are sent: Base64 makes a file a third larger.
pub const MAX_EMAIL_BYTES: usize = 5 * 1024 * 1024;
/// In characters.
pub const MAX_SUBJECT: usize = 998;
pub const MAX_ATTACHMENTS: usize = 32;

/// Whether a text could start a new header, or hide something in one.
fn breaks_header(text: &str) -> bool {
    text.chars().any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
}

/// One address, with a name or without. What users type in is only checked when the email is sent, and one text is
/// never more than one address.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(description = "An email address, with a name or without"))]
pub struct Address {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    email: String,
}

impl Address {
    pub fn new(email: impl Into<String>) -> Self {
        Address { name: None, email: email.into() }
    }
    pub fn named(name: impl Into<String>, email: impl Into<String>) -> Self {
        Address { name: Some(name.into()).filter(|n: &String| !n.is_empty()), email: email.into() }
    }
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }
    pub fn email(&self) -> &str {
        &self.email
    }
    pub fn domain(&self) -> &str {
        self.email.rsplit_once('@').map_or("", |(_, d)| d)
    }

    /// `a@example.com` or `Name <a@example.com>`, only for settings: the app says a name with [`Address::named`].
    fn parse(text: &str) -> std::result::Result<Self, &'static str> {
        let text = text.trim();
        let a = match text.strip_suffix('>').and_then(|t| t.split_once('<')) {
            Some((name, email)) => Address::named(name.trim().trim_matches('"'), email.trim()),
            None => Address::new(text),
        };
        a.problem().map_or(Ok(a), Err)
    }

    /// Never says what the address is, because errors are logged.
    fn problem(&self) -> Option<&'static str> {
        if self.name.as_deref().is_some_and(|n| breaks_header(n) || n.len() > 200) {
            return Some("its name has a line break or another control character, or more than 200 bytes");
        }
        let Some((user, domain)) = self.email.split_once('@') else { return Some("it has no `@`") };
        let atom = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-/=?^_`{|}~".contains(c);
        let label = |l: &str| !l.is_empty() && l.len() <= 63 && !l.starts_with('-') && !l.ends_with('-') && l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
        if user.len() > 64 || self.email.len() > 254 {
            return Some("it is too long");
        }
        if !user.split('.').all(|a| !a.is_empty() && a.chars().all(atom)) {
            return Some("the part before the `@` has characters that aren't allowed: one text is one address, and its name goes in `(name, address)`");
        }
        if !domain.contains('.') || !domain.split('.').all(label) {
            return Some("the part after the `@` is not a domain in ASCII, such as `example.com`");
        }
        None
    }
}

/// `"Ada, Countess" <ada@example.com>`, as in a header. Quotes, `\\`, `<` and `>` in a name are replaced instead of
/// escaped: not every provider may read an escape the same way, and a name must never become an address.
impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.name {
            Some(n) => write!(f, "\"{}\" <{}>", n.replace('"', "'").replace(['\\', '<', '>'], " "), self.email),
            None => f.write_str(&self.email),
        }
    }
}

impl fmt::Debug for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Address(hidden)")
    }
}

impl From<&str> for Address {
    fn from(email: &str) -> Self {
        Address::new(email)
    }
}
impl From<String> for Address {
    fn from(email: String) -> Self {
        Address::new(email)
    }
}
impl From<&String> for Address {
    fn from(email: &String) -> Self {
        Address::new(email)
    }
}
/// The name and the address.
impl<N: Into<String>, E: Into<String>> From<(N, E)> for Address {
    fn from((name, email): (N, E)) -> Self {
        Address::named(name, email)
    }
}

/// A file that goes with an email.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    name: String,
    media_type: String,
    #[serde(with = "base64_bytes")]
    bytes: Bytes,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content_id: Option<String>,
}

mod base64_bytes {
    use super::*;
    pub fn serialize<S: serde::Serializer>(b: &Bytes, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(b))
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Bytes, D::Error> {
        let text = String::deserialize(d)?;
        STANDARD.decode(text).map(Bytes::from).map_err(serde::de::Error::custom)
    }
}

impl Attachment {
    /// `media_type` is what the bytes are, such as `application/pdf`.
    pub fn new(name: impl Into<String>, media_type: impl Into<String>, bytes: impl Into<Bytes>) -> Self {
        Attachment { name: name.into(), media_type: media_type.into(), bytes: bytes.into(), content_id: None }
    }
    /// An image for the HTML itself, which shows it with `<img src="cid:logo">` if `id` is `logo`.
    pub fn inline(mut self, id: impl Into<String>) -> Self {
        self.content_id = Some(id.into());
        self
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn media_type(&self) -> &str {
        &self.media_type
    }
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
    pub fn content_id(&self) -> Option<&str> {
        self.content_id.as_deref()
    }
    pub fn base64(&self) -> String {
        STANDARD.encode(&self.bytes)
    }

    fn problem(&self) -> Option<&'static str> {
        if self.name.is_empty() || self.name.len() > 255 || breaks_header(&self.name) || self.name.contains(['/', '\\', '"']) {
            return Some("its name must have 1 to 255 bytes, without line breaks, quotes and slashes");
        }
        let token = |t: &str| !t.is_empty() && t.chars().all(|c| c.is_ascii_alphanumeric() || "!#$&^_.+-".contains(c));
        if !self.media_type.split_once('/').is_some_and(|(a, b)| token(a) && token(b)) {
            return Some("its type must look like `application/pdf`");
        }
        if self.content_id.as_deref().is_some_and(|c| c.is_empty() || c.len() > 78 || !c.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))) {
            return Some("its ID in the HTML must have 1 to 78 letters, digits, `.`, `_` or `-`");
        }
        None
    }
}

impl fmt::Debug for Attachment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Attachment({} bytes)", self.bytes.len())
    }
}

/// A complete email. Its `Debug` output has no address and no contents.
#[derive(Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Email {
    /// The name of the mailer it was sent with.
    pub mailer: String,
    /// `None` on a local target whose setting has no address.
    pub from: Option<Address>,
    pub to: Vec<Address>,
    pub cc: Vec<Address>,
    pub bcc: Vec<Address>,
    pub reply_to: Vec<Address>,
    pub subject: String,
    pub html: Option<String>,
    pub text: Option<String>,
    pub attachments: Vec<Attachment>,
}

impl fmt::Debug for Email {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let to = self.to.len() + self.cc.len() + self.bcc.len();
        f.debug_struct("Email").field("mailer", &self.mailer).field("recipients", &to).field("attachments", &self.attachments).finish_non_exhaustive()
    }
}

impl Email {
    /// Refuses what no provider takes, and everything that could add a header or a recipient. No error repeats an
    /// address or the contents.
    pub fn check(&self) -> Result<()> {
        if self.to.is_empty() {
            return Err(Error::invalid("the email has no recipient: add `.to(..)`"));
        }
        let lists = [("to", &self.to), ("cc", &self.cc), ("bcc", &self.bcc), ("reply_to", &self.reply_to)];
        for (list, addresses) in lists {
            for (i, a) in addresses.iter().enumerate() {
                if let Some(why) = a.problem() {
                    return Err(Error::invalid(format!("address {} of `{list}` is not valid: {why}", i + 1)));
                }
            }
        }
        if let Some(why) = self.from.as_ref().and_then(Address::problem) {
            return Err(Error::invalid(format!("the sender's address is not valid: {why}")));
        }
        let recipients = self.to.len() + self.cc.len() + self.bcc.len();
        if recipients > MAX_RECIPIENTS {
            return Err(Error::limit_exceeded(format!("the email has {recipients} recipients, the portable limit is {MAX_RECIPIENTS}")));
        }
        if self.subject.trim().is_empty() || breaks_header(&self.subject) {
            return Err(Error::invalid("the subject is empty, or has a line break or another control character"));
        }
        if self.subject.chars().count() > MAX_SUBJECT {
            return Err(Error::limit_exceeded(format!("the subject is longer than {MAX_SUBJECT} characters")));
        }
        if [&self.html, &self.text].into_iter().flatten().all(|t| t.is_empty()) {
            return Err(Error::invalid("the email is empty: add `.text(..)`, `.html(..)` or both"));
        }
        if self.reply_to.len() > 1 {
            return Err(Error::invalid("the email has more than one `.reply_to(..)`, which Cloudflare doesn't take"));
        }
        if self.attachments.len() > MAX_ATTACHMENTS {
            return Err(Error::limit_exceeded(format!("the email has {} attachments, the portable limit is {MAX_ATTACHMENTS}", self.attachments.len())));
        }
        for (i, a) in self.attachments.iter().enumerate() {
            if let Some(why) = a.problem() {
                return Err(Error::invalid(format!("attachment {} is not valid: {why}", i + 1)));
            }
        }
        let texts: usize = [&self.html, &self.text].into_iter().flatten().map(String::len).sum();
        let size = texts + self.attachments.iter().map(|a| a.bytes.len().div_ceil(3) * 4).sum::<usize>();
        if size > MAX_EMAIL_BYTES {
            return Err(Error::limit_exceeded(format!("the email has {size} bytes, its files as Base64; the portable limit is {MAX_EMAIL_BYTES}. Send a link to larger files")));
        }
        Ok(())
    }
}

/// The clouds' own services, as [`Platform::email_service`](crate::Platform::email_service) and
/// `Fetch::service` name them.
pub const SES: &str = "ses";
pub const CLOUDFLARE: &str = "cloudflare-email";

/// How the message of an error ends if nobody knows whether the email has left.
pub const MAYBE: &str = ", so the email may have been sent or not";

/// The variable with the Cloudflare account that sends for targets without a service of their own.
pub const ACCOUNT_VAR: &str = "EMAIL_CLOUDFLARE_ACCOUNT";

/// Your own mail server, by SMTP, where [`SMTP_VAR`] names one.
pub const SMTP: &str = "smtp";

/// The variable with the mail server of a target on Kubernetes, see [`SmtpServer`].
pub const SMTP_VAR: &str = "EMAIL_SMTP";

/// The own service of a target's provider (`aws`, as targets call it).
pub fn own_service(provider: &str) -> Option<&'static str> {
    match provider {
        "aws" => Some(SES),
        "cloudflare" => Some(CLOUDFLARE),
        _ => None,
    }
}

/// Who sends for a target: `smtp` is what it has in [`SMTP_VAR`], which only Kubernetes uses.
pub fn service_of(provider: &str, smtp: &str) -> Option<&'static str> {
    if provider == "k8s" && !smtp.is_empty() { Some(SMTP) } else { own_service(provider) }
}

/// A mail server: `smtp://shop@mail.acme.com:587`, or `smtps://` if it expects TLS from the first byte, as on port 465. Without
/// encryption, nothing is sent. The name before the last `@` is for signing in, and may be an address itself; the mailer's key is the password.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmtpServer {
    /// TLS from the first byte, instead of after the command `STARTTLS`.
    pub tls_first: bool,
    pub host: String,
    pub port: u16,
    /// `None`: it knows its senders in another way, such as by their network.
    pub user: Option<String>,
}

impl SmtpServer {
    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        let bad = |why: &str| format!("the mail server is not valid: {why}. It has to be like `smtp://shop@mail.acme.com:587`, or `smtps://..:465`");
        let (tls_first, rest) = match text.split_once("://") {
            Some(("smtp", rest)) => (false, rest),
            Some(("smtps", rest)) => (true, rest),
            _ => return Err(bad("it has to begin with `smtp://` or `smtps://`")),
        };
        let (user, at) = rest.rsplit_once('@').map_or((None, rest), |(u, at)| (Some(u), at));
        if user.is_some_and(|u| u.contains(':')) {
            return Err(bad("the password doesn't belong here; it is the mailer's key"));
        }
        if user.is_some_and(|u| u.is_empty() || u.chars().any(|c| c.is_whitespace() || c.is_control())) {
            return Err(bad("the name for signing in is empty, or has a space"));
        }
        let (host, port) = match at.split_once(':') {
            Some((h, p)) => (h, p.parse().ok().filter(|p| *p != 0).ok_or_else(|| bad("the port is no number from 1 to 65535"))?),
            None => (at, if tls_first { 465 } else { 587 }),
        };
        if host.is_empty() || !host.bytes().all(|b| b.is_ascii_alphanumeric() || b"-.".contains(&b)) {
            return Err(bad("the name of the server has to have letters, digits, `.` and `-`"));
        }
        Ok(SmtpServer { tls_first, host: host.to_owned(), port, user: user.map(str::to_owned) })
    }
}

/// Whether this can be the ID of a Cloudflare account, which becomes part of an address.
pub fn is_account(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Who sends the emails of a target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sender {
    Ses,
    /// By the Worker's binding.
    Cloudflare,
    /// From anywhere, with an API token.
    CloudflareApi,
    /// By your own mail server.
    Smtp,
}

impl Sender {
    /// The target's own service, and Cloudflare where there is none.
    pub fn of(own: Option<&str>) -> Self {
        match own {
            Some(SES) => Sender::Ses,
            Some(CLOUDFLARE) => Sender::Cloudflare,
            Some(SMTP) => Sender::Smtp,
            _ => Sender::CloudflareApi,
        }
    }
    /// Whether it always needs the mailer's key. Your own mail server needs it if its address has a name for signing in; the others know the
    /// app by its own identity.
    pub fn needs_key(self) -> bool {
        self == Sender::CloudflareApi
    }
}

/// The sender's address, such as `Acme <orders@acme.com>`, or `local`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Setting {
    /// `None` for `local`: nobody sends.
    pub from: Option<Address>,
}

impl Setting {
    /// What a mailer has until an environment says an address.
    pub const DEFAULT: &'static str = "local";

    /// The error doesn't repeat the setting, because it has an address.
    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        if text == Self::DEFAULT {
            return Ok(Setting { from: None });
        }
        let from = Address::parse(text).map_err(|e| format!("the sender's address is not valid: {e}. It has to be like `Acme <orders@acme.com>`"))?;
        Ok(Setting { from: Some(from) })
    }
}

/// Something that a person does once before emails arrive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToDo {
    /// The DNS records of the sender's domain.
    Domain,
    /// Leaving the sandbox of Amazon SES.
    Sandbox,
    /// The plan of the Cloudflare account.
    Plan,
    /// The API token for Cloudflare.
    Token,
}

/// What a person does once before emails from `domain` arrive, in general. `region` is the target's.
pub fn to_do(by: Sender, domain: &str, region: &str) -> Vec<(ToDo, String)> {
    if by == Sender::Ses {
        return vec![
            (ToDo::Domain, format!("in Amazon SES in {region}, verify the domain `{domain}` or its parent, by creating the CNAME records it shows")),
            (ToDo::Sandbox, format!("in Amazon SES in {region}, request production access: until then it only delivers to verified addresses, 200 emails a day")),
        ];
    }
    if by == Sender::Smtp {
        return vec![(ToDo::Domain, format!("have your mail server send for the domain `{domain}`"))];
    }
    let mut all = vec![
        (ToDo::Domain, format!("in Cloudflare, onboard the domain `{domain}` under Email Service > Email Sending. It has to use Cloudflare's DNS")),
        (ToDo::Plan, "in Cloudflare, have the Workers Paid plan: without it, only addresses that were verified in the account get emails".to_owned()),
    ];
    if by.needs_key() {
        all.push((ToDo::Token, "in Cloudflare, create an API token with the permission Email Sending Edit for this account only: it is the mailer's key".to_owned()));
    }
    all
}

/// Whether a mailer with this setting works without its key on a target of this provider, with `smtp` in [`SMTP_VAR`].
pub fn keyless(setting: &str, provider: &str, smtp: &str) -> bool {
    let needs = match Sender::of(service_of(provider, smtp)) {
        Sender::Smtp => SmtpServer::parse(smtp).is_ok_and(|s| s.user.is_some()),
        by => by.needs_key(),
    };
    provider == "local" || setting == Setting::DEFAULT || !needs
}

/// The addresses in these settings: what the app's identity has to be allowed to send from.
pub fn senders<'a>(settings: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut all: Vec<String> = settings.into_iter().filter_map(|s| Some(Setting::parse(s).ok()?.from?.email().to_owned())).collect();
    all.sort();
    all.dedup();
    all
}

/// A mailer the app declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EmailInfo {
    /// The variable with its setting.
    pub var: &'static str,
    /// The secret with the provider's key, if nothing but mailers uses it.
    pub key: Option<&'static str>,
}

/// An email that a local target kept instead of sending it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    /// What `send()` returned.
    pub message: String,
    pub at: Timestamp,
    pub email: Email,
}

/// Where a target keeps emails instead of sending them.
pub trait Outbox: Send + Sync {
    /// Returns an ID for the kept email.
    fn keep(&self, email: Email) -> Result<String>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;

    fn email() -> Email {
        Email { to: vec!["ada@example.com".into()], subject: "Hello".into(), text: Some("Hi".into()), ..Default::default() }
    }

    #[test]
    fn mail_servers() {
        let s = |tls_first, host: &str, port, user: Option<&str>| SmtpServer { tls_first, host: host.into(), port, user: user.map(Into::into) };
        assert_eq!(SmtpServer::parse("smtp://shop@mail.acme.com").unwrap(), s(false, "mail.acme.com", 587, Some("shop")));
        assert_eq!(SmtpServer::parse("smtps://shop@acme.com@mail.acme.com:4650").unwrap(), s(true, "mail.acme.com", 4650, Some("shop@acme.com")));
        assert_eq!(SmtpServer::parse("smtps://mail").unwrap(), s(true, "mail", 465, None));
        for bad in ["mail.acme.com", "http://mail", "smtp://", "smtp://@mail", "smtp://mail:0", "smtp://mail:99999", "smtp://mail/x", "smtp://a b@mail"] {
            assert!(SmtpServer::parse(bad).is_err(), "{bad}");
        }
        let e = SmtpServer::parse("smtp://shop:geheim@mail").unwrap_err();
        assert!(e.contains("mailer's key") && !e.contains("geheim"), "{e}");

        let from = "Acme <orders@acme.com>";
        assert!(keyless(from, "k8s", "smtp://mail") && !keyless(from, "k8s", "smtp://shop@mail") && !keyless(from, "k8s", ""));
        // the clouds keep their own ways
        assert_eq!((service_of("aws", "smtp://mail"), service_of("gcp", "smtp://mail"), service_of("k8s", "smtp://mail")), (Some(SES), None, Some(SMTP)));
    }

    #[test]
    fn no_text_adds_a_header_or_a_recipient() {
        email().check().unwrap();
        let bad = [
            "ada@example.com\r\nBcc: eve@example.com", "ada@example.com\n", "ada@example.com,eve@example.com", "ada@example.com;eve@example.com",
            "Ada <ada@example.com>", "<ada@example.com>", "ada @example.com", "\"ada\"@example.com", "ada@eve@example.com", "ada", "@example.com",
            "ada@", "ada@localhost", "ada@exa_mple.com", "ada@-x.com", "a..b@example.com", "ada@example.com\u{0}", "ada@example.com(eve)", "adä@example.com", "",
        ];
        for a in bad {
            for put in [|e: &mut Email, a| e.to.push(a), |e: &mut Email, a| e.cc.push(a), |e: &mut Email, a| e.bcc.push(a), |e: &mut Email, a| e.reply_to.push(a), |e: &mut Email, a| e.from = Some(a)] {
                let mut e = email();
                put(&mut e, Address::new(a));
                let error = e.check().unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Invalid, "{a:?}");
                assert!(a.len() < 5 || !error.message().contains(a), "{error}");
            }
        }
        for text in ["a\r\nBcc: eve@example.com", "a\nb", "a\rb", "a\u{0}", "a\u{85}b", "a\u{2028}b", " "] {
            assert!(Email { subject: text.into(), ..email() }.check().is_err(), "{text:?}");
            assert!(text == " " || Email { to: vec![(text, "ada@example.com").into()], ..email() }.check().is_err(), "{text:?}");
            let file = |name: &str, kind: &str| Email { attachments: vec![Attachment::new(name, kind, "x")], ..email() };
            assert!(text == " " || file(text, "text/plain").check().is_err(), "{text:?}");
            assert!(file("a.txt", text).check().is_err() && file("a.txt", "text/plain\r\nx: y").check().is_err());
            assert!(Email { attachments: vec![Attachment::new("a", "image/png", "x").inline(text)], ..email() }.check().is_err());
        }
        for good in ["ada+tag@example.com", "o'neil@mail.example.co.uk", "a.b_c-d@xn--bcher-kva.example"] {
            assert!(Email { to: vec![good.into()], ..email() }.check().is_ok(), "{good}");
        }
    }

    #[test]
    fn names_stay_inside_their_quotes() {
        assert_eq!(Address::named("Ada", "ada@example.com").to_string(), "\"Ada\" <ada@example.com>");
        assert_eq!(Address::named("x\" <eve@example.com>, \"\\", "ada@example.com").to_string(), "\"x'  eve@example.com , ' \" <ada@example.com>");
        assert_eq!(Address::named("", "ada@example.com").to_string(), "ada@example.com");
    }

    #[test]
    fn limits() {
        let kind = |e: Email| e.check().map_err(|e| e.kind());
        let many = |n: usize| (0..n).map(|i| Address::new(format!("a{i}@example.com"))).collect::<Vec<_>>();
        assert_eq!(kind(Email { bcc: many(49), ..email() }), Ok(()));
        assert_eq!(kind(Email { bcc: many(50), ..email() }), Err(ErrorKind::LimitExceeded));
        assert_eq!(kind(Email { subject: "ä".repeat(MAX_SUBJECT), ..email() }), Ok(()));
        assert_eq!(kind(Email { subject: "ä".repeat(MAX_SUBJECT + 1), ..email() }), Err(ErrorKind::LimitExceeded));
        let file = |n: usize| Email { attachments: vec![Attachment::new("a", "text/plain", vec![0; n])], ..email() };
        assert_eq!(kind(file(3 * 1024 * 1024)), Ok(()));
        assert_eq!(kind(file(4 * 1024 * 1024)), Err(ErrorKind::LimitExceeded));
        assert_eq!(kind(Email { text: Some(String::new()), ..email() }), Err(ErrorKind::Invalid));
        assert_eq!(kind(Email { to: vec![], ..email() }), Err(ErrorKind::Invalid));
        assert_eq!(kind(Email { reply_to: many(2), ..email() }), Err(ErrorKind::Invalid));
        assert_eq!(kind(Email { attachments: vec![Attachment::new("a", "text/plain", "x"); 33], ..email() }), Err(ErrorKind::LimitExceeded));
    }

    #[test]
    fn settings() {
        let s = |t: &str| Setting::parse(t).unwrap().from;
        assert_eq!(s("local"), None);
        assert_eq!(s("Acme <orders@acme.com>"), Some(Address::named("Acme", "orders@acme.com")));
        assert_eq!(s("orders@acme.com"), Some("orders@acme.com".into()));
        assert_eq!(s("Acme: orders <orders@acme.com>").unwrap().name(), Some("Acme: orders"));
        for wrong in ["", "Acme", "ses:orders@acme.com", "Acme <orders@acme.com", "a@acme.com, b@acme.com", "A\nB <a@acme.com>"] {
            let e = Setting::parse(wrong).unwrap_err();
            assert!(!e.contains("ses:orders") && !e.contains("b@acme.com"), "{e}");
        }
    }

    #[test]
    fn the_target_decides_who_sends() {
        let by = |provider: &str| Sender::of(own_service(provider));
        assert_eq!((by("aws"), by("cloudflare")), (Sender::Ses, Sender::Cloudflare));
        for other in ["azure", "gcp", "server"] {
            assert_eq!(by(other), Sender::CloudflareApi);
        }
        assert!(["aws", "cloudflare", "local"].iter().all(|p| keyless("orders@acme.com", p, "")) && keyless("local", "gcp", ""));
        assert!(!keyless("orders@acme.com", "gcp", ""));
        assert_eq!(senders(["A <b@acme.com>", "a@acme.com", "b@acme.com", "local"]), ["a@acme.com", "b@acme.com"]);
        let steps = |p: &str| to_do(by(p), "mail.acme.com", "eu-west-1").into_iter().map(|(_, step)| step + "\n").collect::<String>();
        assert!(steps("aws").contains("SES in eu-west-1, verify the domain `mail.acme.com`") && !steps("aws").contains("Cloudflare"));
        assert!(!steps("cloudflare").contains("API token") && steps("gcp").contains("API token"));
        assert!(is_account("0123456789abcdef0123456789abcdef") && !is_account("") && !is_account("0123456789abcdef0123456789abcde/"));
    }

    #[test]
    fn debug_output_is_empty_of_content() {
        let e = Email { attachments: vec![Attachment::new("secret.txt", "text/plain", "abc")], html: Some("<b>private</b>".into()), ..email() };
        let shown = format!("{e:?} {:?}", e.to);
        for hidden in ["ada", "Hello", "Hi", "secret", "private"] {
            assert!(!shown.contains(hidden), "{shown}");
        }
        assert_eq!(serde_json::from_str::<Email>(&serde_json::to_string(&e).unwrap()).unwrap(), e);
    }
}
