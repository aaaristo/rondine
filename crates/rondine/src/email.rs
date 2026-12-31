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
/// Of [`Email::id`], in bytes.
pub const MAX_ID: usize = 200;

/// Whether a text could start a new header, or hide something in one.
fn breaks_header(text: &str) -> bool {
    text.chars().any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
}

/// One address, with a name or without. What users type in is only checked when the email is sent, and one text is
/// never more than one address.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    /// The same for every attempt to send the same email.
    pub id: Option<String>,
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
        for (i, a) in self.attachments.iter().enumerate() {
            if let Some(why) = a.problem() {
                return Err(Error::invalid(format!("attachment {} is not valid: {why}", i + 1)));
            }
        }
        if self.id.as_deref().is_some_and(|id| id.is_empty() || id.len() > MAX_ID || !id.chars().all(|c| c.is_ascii_graphic())) {
            return Err(Error::invalid(format!("the email's ID must have 1 to {MAX_ID} visible ASCII characters")));
        }
        let texts: usize = [&self.html, &self.text].into_iter().flatten().map(String::len).sum();
        let size = texts + self.attachments.iter().map(|a| a.bytes.len().div_ceil(3) * 4).sum::<usize>();
        if size > MAX_EMAIL_BYTES {
            return Err(Error::limit_exceeded(format!("the email has {size} bytes, its files as Base64; the portable limit is {MAX_EMAIL_BYTES}. Send a link to larger files")));
        }
        Ok(())
    }
}

/// Who sends the emails of a mailer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provider {
    /// Nobody: a local target keeps them.
    Local,
    Postmark,
    Resend,
}

/// `provider:address`, such as `postmark:Acme <orders@acme.com>`, or `local`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Setting {
    pub provider: Provider,
    /// Only `Local` can be without.
    pub from: Option<Address>,
}

impl Setting {
    /// What a mailer has until an environment chooses something else.
    pub const DEFAULT: &'static str = "local";

    /// The error doesn't repeat the setting, because it has an address.
    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        if text == Self::DEFAULT {
            return Ok(Setting { provider: Provider::Local, from: None });
        }
        let (name, from) = text.split_once(':').ok_or("it has to be `provider:address`, such as `postmark:Acme <orders@acme.com>`")?;
        let provider = match name {
            "postmark" => Provider::Postmark,
            "resend" => Provider::Resend,
            _ => return Err("the provider before the `:` is not `postmark` or `resend`".to_owned()),
        };
        let from = Address::parse(from).map_err(|e| format!("the sender's address after the `:` is not valid: {e}"))?;
        Ok(Setting { provider, from: Some(from) })
    }

    /// What a person does once before the provider delivers these emails. Rondine can't see whether it is done.
    pub fn to_do(&self) -> Vec<String> {
        let domain = self.from.as_ref().map_or("", Address::domain);
        match self.provider {
            Provider::Local => Vec::new(),
            Provider::Postmark => vec![
                format!("in Postmark, add the domain `{domain}` and create the DNS records it shows (DKIM and Return-Path)"),
                "in Postmark, request approval of the account: until then it only delivers to addresses of your own domain".to_owned(),
            ],
            Provider::Resend => vec![format!("in Resend, add the domain `{domain}` and create the DNS records it shows (SPF and DKIM)")],
        }
    }
}

/// Whether a setting works without the mailer's key.
pub(crate) fn keyless(setting: &str) -> bool {
    setting == Setting::DEFAULT
}

/// A mailer the app declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EmailInfo {
    /// The variable with its setting.
    pub var: &'static str,
    /// The secret with the provider's key, if nothing but mailers uses it.
    pub key: Option<&'static str>,
    /// Whether it has a key at all.
    pub has_key: bool,
}

/// An email that a local target kept instead of sending it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    /// What `send()` returned.
    pub message: String,
    pub at: Timestamp,
    /// Whether an earlier email of the same mailer has the same [`Email::id`]. A provider that knows IDs wouldn't send
    /// this one; the others would.
    pub repeated: bool,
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
            assert!(Email { id: Some(text.into()), ..email() }.check().is_err());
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
    }

    #[test]
    fn settings() {
        let s = |t: &str| Setting::parse(t).unwrap();
        assert_eq!(s("local"), Setting { provider: Provider::Local, from: None });
        assert_eq!(s("postmark:Acme <orders@acme.com>"), Setting { provider: Provider::Postmark, from: Some(Address::named("Acme", "orders@acme.com")) });
        assert_eq!(s("resend:orders@acme.com").from.unwrap().to_string(), "orders@acme.com");
        assert!(s("resend:orders@mail.acme.com").to_do()[0].contains("`mail.acme.com`"));
        for wrong in ["", "postmark", "postmark:", "orders@acme.com", "smtp:orders@acme.com", "local:", "resend:Acme", "resend:Acme <orders@acme.com", "resend:a@acme.com, b@acme.com", "resend:A\nB <a@acme.com>"] {
            let e = Setting::parse(wrong).unwrap_err();
            assert!(!e.contains("orders@acme.com\"") && !e.contains("b@acme.com"), "{e}");
        }
    }

    #[test]
    fn debug_output_is_empty_of_content() {
        let e = Email { attachments: vec![Attachment::new("secret.txt", "text/plain", "abc")], html: Some("<b>private</b>".into()), id: Some("order-1".into()), ..email() };
        let shown = format!("{e:?} {:?}", e.to);
        for hidden in ["ada", "Hello", "Hi", "secret", "private", "order-1"] {
            assert!(!shown.contains(hidden), "{shown}");
        }
        assert_eq!(serde_json::from_str::<Email>(&serde_json::to_string(&e).unwrap()).unwrap(), e);
    }
}
