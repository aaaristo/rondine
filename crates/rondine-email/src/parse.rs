//! Reads an email that arrived. Everything in it can be made up, to mislead the app or to stop it: no step fails on a
//! broken email, and none takes more memory or time than its size explains.

use bytes::Bytes;
use mailparse::body::Body;
use mailparse::{MailAddr, MailHeader, ParsedContentType};
use rondine::mailbox::{without_tag, Arrived, Scan, SenderCheck};
use rondine::email::Address;
use rondine::{Error, Result, Timestamp};
use sha2::{Digest, Sha256};
use std::fmt;

/// Parts of an email, with those inside other parts.
const MAX_PARTS: usize = 200;
const MAX_DEPTH: usize = 10;
/// The headers of the email, and those of each part.
const MAX_HEADER_BYTES: usize = 256 * 1024;
const MAX_ADDRESSES: usize = 1000;

/// An email that arrived. Its `Debug` output has no address and no contents.
#[derive(Clone)]
pub struct Received {
    arrived: Arrived,
    raw: Bytes,
    id: String,
    headers: Vec<(String, String)>,
    from: Option<Address>,
    reply_to: Option<Address>,
    recipients: Vec<Address>,
    sender: SenderCheck,
    report: bool,
    text: String,
    html: String,
    files: Vec<File>,
    problem: Option<&'static str>,
}

impl Received {
    /// The same for every delivery of the same email to the same address, and different for every other email: a key for what the
    /// app stores. 32 letters and digits.
    pub fn id(&self) -> &str {
        &self.id
    }
    /// The sender, as the email says. **Anybody can write any address there**, see [`Received::sender_checked`]. `None`
    /// if there is none, or more than one.
    pub fn from(&self) -> Option<&Address> {
        self.from.as_ref()
    }
    /// Where the sender wants the answer; the address in `from` if the email says nothing else.
    pub fn reply_to(&self) -> Option<&Address> {
        self.reply_to.as_ref().or(self.from())
    }
    /// The address that this delivery is for, also if it was a blind copy.
    pub fn to(&self) -> &str {
        &self.arrived.to
    }
    /// `123` if the email went to `support+123@in.acme.com`. Who knows the address can write any tag.
    pub fn tag(&self) -> Option<&str> {
        without_tag(&self.arrived.to).1
    }
    /// Everybody in `To` and `Cc`, as the email says.
    pub fn recipients(&self) -> &[Address] {
        &self.recipients
    }
    /// Empty if there is none.
    pub fn subject(&self) -> &str {
        self.header("Subject").unwrap_or_default()
    }
    /// When it was sent, as the email says.
    pub fn date(&self) -> Option<Timestamp> {
        let seconds = mailparse::dateparse(self.header("Date")?).ok()?;
        seconds.checked_mul(1000).map(Timestamp::from_millis)
    }
    /// Without the `<` and `>`. Use [`Received::id`] to recognize an email: a sender can repeat or leave out this one.
    pub fn message_id(&self) -> Option<&str> {
        self.header("Message-ID").map(without_brackets)
    }
    /// The `message_id` of the email that this one answers.
    pub fn in_reply_to(&self) -> Option<&str> {
        self.header("In-Reply-To").map(without_brackets)
    }
    /// The first header with this name, decoded.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
    pub fn headers<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.headers.iter().filter(move |(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
    /// The plain text. Empty if the email only has HTML.
    pub fn text(&self) -> &str {
        &self.text
    }
    /// The HTML, which can have scripts and can load images that tell the sender about the reader. Empty if there is none.
    pub fn html(&self) -> &str {
        &self.html
    }
    /// All files, also the images in the HTML.
    pub fn attachments(&self) -> &[File] {
        &self.files
    }
    /// Whether the email really comes from the domain in `from`.
    pub fn sender_checked(&self) -> SenderCheck {
        self.sender
    }
    /// Only some providers look for spam.
    pub fn spam(&self) -> Scan {
        self.arrived.checks.spam
    }
    /// Only some providers look for viruses.
    pub fn virus(&self) -> Scan {
        self.arrived.checks.virus
    }
    /// Whether a program seems to have sent it: an out-of-office answer, an error about an email that didn't arrive, or a
    /// mailing list. Don't answer these, or two programs could write to each other forever.
    pub fn is_automatic(&self) -> bool {
        let is = |name: &str, values: &[&str]| self.headers(name).any(|v| values.iter().any(|x| v.trim().eq_ignore_ascii_case(x)));
        let has = |name: &str| self.header(name).is_some();
        let by_server = self.from.as_ref().and_then(|a| a.email().split_once('@')).is_some_and(|(user, _)| user.eq_ignore_ascii_case("mailer-daemon"));
        self.arrived.returns_to.as_deref().is_some_and(|r| r.is_empty() || r == "<>")
            || self.report
            || by_server
            || (has("Auto-Submitted") && !is("Auto-Submitted", &["no"]))
            || is("Precedence", &["bulk", "junk", "list", "auto_reply"])
            || ["List-Id", "List-Unsubscribe", "X-Autoreply", "X-Autorespond"].into_iter().any(has)
    }
    /// Why some of the email is missing here, if it is made up in a way that real ones aren't. [`Received::raw`] has all of it.
    pub fn problem(&self) -> Option<&str> {
        self.problem
    }
    /// The email as it arrived.
    pub fn raw(&self) -> &Bytes {
        &self.raw
    }

    /// Adapters store the email, and this reads it.
    #[doc(hidden)]
    pub fn read(arrived: Arrived, raw: Bytes) -> Self {
        let mut problem = None;
        let (head, body) = split_head(&raw, &mut problem);
        let list = headers(&head);
        let value = |h: &MailHeader| clean(&h.get_value());
        let senders = addresses(&list, "From");
        let mut mail = Received {
            id: id(&arrived.to, &list, &body),
            headers: list.iter().map(|h| (h.get_key(), value(h))).collect(),
            reply_to: addresses(&list, "Reply-To").into_iter().next(),
            recipients: ["To", "Cc"].into_iter().flat_map(|n| addresses(&list, n)).take(MAX_ADDRESSES).collect(),
            from: None,
            sender: SenderCheck::Unknown,
            report: false,
            text: String::new(),
            html: String::new(),
            files: Vec::new(),
            raw: raw.clone(),
            arrived,
            problem: None,
        };
        // with more than one, a provider could have checked another one than the app would show
        if let (1, [one]) = (list.iter().filter(|h| is(h, "From")).count(), &senders[..]) {
            mail.from = Some(one.clone());
            mail.sender = match &mail.arrived.results_by {
                Some(server) => results(&list, server, one.domain()),
                None => mail.arrived.checks.sender,
            };
        }
        let mut walk = Walk { parts: 0, problem, texts: Vec::new(), htmls: Vec::new(), files: Vec::new() };
        mail.report = content_type(&list, false).mimetype == "multipart/report";
        walk.part(&list, body, 0, false);
        mail.text = walk.texts.join("\n");
        mail.html = walk.htmls.join("\n");
        mail.files = walk.files;
        mail.problem = walk.problem;
        mail
    }
}

impl fmt::Debug for Received {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Received").field("id", &self.id).field("bytes", &self.raw.len()).field("attachments", &self.files).finish_non_exhaustive()
    }
}

/// A file that came with an email.
#[derive(Clone)]
pub struct File {
    index: usize,
    name: String,
    media_type: String,
    content_id: Option<String>,
    encoding: Option<String>,
    body: Bytes,
}

impl File {
    /// Its place in the email, from 0: unlike its name, good for a key in a bucket.
    pub fn index(&self) -> usize {
        self.index
    }
    /// What the sender calls it, without folders, control characters and characters that turn the text around; `file-1` if there
    /// is no name. Several files can have the same one, and the ending can be wrong.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// What the sender says it is, such as `application/pdf`. It can be wrong: don't serve a file with it on the app's own address.
    pub fn media_type(&self) -> &str {
        &self.media_type
    }
    /// If it is an image in the HTML: `logo` for `<img src="cid:logo">`.
    pub fn content_id(&self) -> Option<&str> {
        self.content_id.as_deref()
    }
    /// The contents. Decoded at every call, so that only the files that the app reads need memory. Fails with `Invalid` if they
    /// are broken.
    pub fn bytes(&self) -> Result<Bytes> {
        let plain = ParsedContentType::default();
        match Body::new(&self.body, &plain, &self.encoding) {
            Body::Base64(b) | Body::QuotedPrintable(b) => {
                b.get_decoded().map(Bytes::from).map_err(|_| Error::invalid(format!("attachment {} of the email is broken", self.index + 1)))
            }
            _ => Ok(self.body.clone()),
        }
    }
}

impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "File({} bytes encoded)", self.body.len())
    }
}

struct Walk {
    parts: usize,
    problem: Option<&'static str>,
    texts: Vec<String>,
    htmls: Vec<String>,
    files: Vec<File>,
}

impl Walk {
    fn part(&mut self, list: &[MailHeader], body: Bytes, depth: usize, in_digest: bool) {
        let kind = content_type(list, in_digest);
        if kind.mimetype.starts_with("multipart/") {
            if let Some(boundary) = kind.params.get("boundary").map(|b| b.trim_end()).filter(|b| !b.is_empty() && !b.contains(['\r', '\n'])) {
                if depth >= MAX_DEPTH {
                    self.problem = Some("its parts are nested more than 10 deep");
                    return;
                }
                let digest = kind.mimetype == "multipart/digest";
                for inner in Parts::of(&body, boundary) {
                    if self.parts >= MAX_PARTS {
                        self.problem = Some("it has more than 200 parts");
                        return;
                    }
                    self.parts += 1;
                    let (head, inner) = split_head(&inner, &mut self.problem);
                    self.part(&headers(&head), inner, depth + 1, digest);
                }
                return;
            }
        }
        let disposition = list.iter().find(|h| is(h, "Content-Disposition")).map(|h| mailparse::parse_content_disposition(&h.get_value()));
        let name = disposition.as_ref().and_then(|d| d.params.get("filename")).or(kind.params.get("name")).and_then(|n| file_name(n));
        let attached = disposition.is_some_and(|d| d.disposition == mailparse::DispositionType::Attachment);
        let encoding = list.iter().find(|h| is(h, "Content-Transfer-Encoding")).map(|h| h.get_value().trim().to_ascii_lowercase());
        let to = match kind.mimetype.as_str() {
            _ if attached || name.is_some() => None,
            "text/plain" => Some(&mut self.texts),
            "text/html" => Some(&mut self.htmls),
            _ => None,
        };
        if let Some(to) = to {
            to.push(text(&body, &kind, &encoding));
            return;
        }
        let index = self.files.len();
        self.files.push(File {
            index,
            name: name.unwrap_or_else(|| if kind.mimetype == "message/rfc822" { format!("file-{}.eml", index + 1) } else { format!("file-{}", index + 1) }),
            media_type: clean(&kind.mimetype),
            content_id: list.iter().find(|h| is(h, "Content-ID")).map(|h| without_brackets(&clean(&h.get_value())).to_owned()).filter(|c| !c.is_empty()),
            encoding,
            body,
        });
    }
}

/// As Unicode, whatever it is; broken characters are replaced.
fn text(body: &[u8], kind: &ParsedContentType, encoding: &Option<String>) -> String {
    let decoded = match Body::new(body, kind, encoding) {
        Body::Base64(b) | Body::QuotedPrintable(b) => b.get_decoded_as_string(),
        Body::SevenBit(b) | Body::EightBit(b) => b.get_as_string(),
        Body::Binary(b) => b.get_as_string(),
    };
    decoded.unwrap_or_else(|_| String::from_utf8_lossy(body).into_owned())
}

/// The bodies between the lines with the boundary (RFC 2046, 5.1.1).
struct Parts<'a> {
    of: &'a Bytes,
    boundary: &'a [u8],
    /// Where the next part starts.
    next: Option<usize>,
}

impl<'a> Parts<'a> {
    fn of(of: &'a Bytes, boundary: &'a str) -> Self {
        let mut all = Parts { of, boundary: boundary.as_bytes(), next: None };
        all.next = all.line_from(0).and_then(|(_, after, last)| (!last).then_some(after));
        all
    }

    /// The next line with the boundary: where it starts, where the line after it starts, and whether it is the last one.
    fn line_from(&self, from: usize) -> Option<(usize, usize, bool)> {
        let all = &self.of[..];
        let mut at = from;
        while at < all.len() {
            let end = all[at..].iter().position(|b| *b == b'\n').map_or(all.len(), |n| at + n + 1);
            if let Some(rest) = all[at..end].strip_prefix(b"--").and_then(|l| l.strip_prefix(self.boundary)) {
                let (rest, last) = rest.strip_prefix(b"--").map_or((rest, false), |r| (r, true));
                if rest.iter().all(|b| b.is_ascii_whitespace()) {
                    return Some((at, end, last));
                }
            }
            at = end;
        }
        None
    }
}

impl Iterator for Parts<'_> {
    type Item = Bytes;
    fn next(&mut self) -> Option<Bytes> {
        let start = self.next.take()?;
        let Some((end, after, last)) = self.line_from(start) else {
            // it was cut off
            return (start < self.of.len()).then(|| self.of.slice(start..));
        };
        self.next = (!last).then_some(after);
        // the line break before the boundary belongs to the boundary
        let part = &self.of[start..end];
        let part = part.strip_suffix(b"\n").map_or(part, |p| p.strip_suffix(b"\r").unwrap_or(p));
        Some(self.of.slice(start..start + part.len()))
    }
}

/// The headers, and what comes after the empty line.
fn split_head(all: &Bytes, problem: &mut Option<&'static str>) -> (Bytes, Bytes) {
    let mut at = 0;
    while at < all.len() {
        let end = all[at..].iter().position(|b| *b == b'\n').map_or(all.len(), |n| at + n + 1);
        if all[at..end].iter().all(|b| matches!(b, b'\r' | b'\n')) {
            return (all.slice(..at), all.slice(end..));
        }
        if end > MAX_HEADER_BYTES {
            *problem = Some("its headers are larger than 256 KiB");
            break;
        }
        at = end;
    }
    (all.slice(..at), Bytes::new())
}

/// Lines that aren't headers are left out, and don't hide the others.
fn headers(head: &[u8]) -> Vec<MailHeader<'_>> {
    let mut all = Vec::new();
    let mut at = 0;
    while at < head.len() {
        match mailparse::parse_header(&head[at..]) {
            Ok((h, next)) if next > 0 => {
                all.push(h);
                at += next;
            }
            _ => at = head[at..].iter().position(|b| *b == b'\n').map_or(head.len(), |n| at + n + 1),
        }
    }
    all
}

fn is(h: &MailHeader, name: &str) -> bool {
    h.get_key_ref().trim().eq_ignore_ascii_case(name)
}

fn content_type(list: &[MailHeader], in_digest: bool) -> ParsedContentType {
    match list.iter().find(|h| is(h, "Content-Type")) {
        Some(h) => mailparse::parse_content_type(&h.get_value()),
        None if in_digest => mailparse::parse_content_type("message/rfc822"),
        None => ParsedContentType::default(),
    }
}

fn addresses(list: &[MailHeader], name: &str) -> Vec<Address> {
    let singles = |a: MailAddr| match a {
        MailAddr::Single(s) => vec![s],
        MailAddr::Group(g) => g.addrs,
    };
    let found = list.iter().filter(|h| is(h, name)).filter_map(|h| mailparse::addrparse_header(h).ok()).flat_map(|l| l.into_inner()).flat_map(singles);
    let all = found.map(|s| Address::named(clean(s.display_name.as_deref().unwrap_or_default()), clean(&s.addr)));
    all.filter(|a| a.email().contains('@')).take(MAX_ADDRESSES).collect()
}

/// The result of DMARC in the first `Authentication-Results`, if `server` wrote it: a sender can add more of them, but only below.
fn results(list: &[MailHeader], server: &str, domain: &str) -> SenderCheck {
    let Some(first) = list.iter().find(|h| is(h, "Authentication-Results")) else { return SenderCheck::Unknown };
    let Some(text) = without_comments(&first.get_value()) else { return SenderCheck::Unknown };
    let mut entries = text.split(';');
    // the name of the server can have a version after it
    if !entries.next().and_then(|n| n.split_whitespace().next()).is_some_and(|n| n.eq_ignore_ascii_case(server)) {
        return SenderCheck::Unknown;
    }
    let mut found = None;
    for entry in entries {
        let mut words = entry.split_whitespace();
        let Some(("dmarc", result)) = words.next().and_then(|w| w.split_once('=')) else { continue };
        let about = words.filter_map(|w| w.strip_prefix("header.from=")).next().map(|d| d.rsplit('@').next().unwrap_or(d));
        let other = about.is_some_and(|d| !d.eq_ignore_ascii_case(domain));
        if found.is_some() || other {
            return SenderCheck::Unknown;
        }
        found = Some(match result.to_ascii_lowercase().as_str() {
            "pass" => SenderCheck::Passed,
            "fail" => SenderCheck::Failed,
            _ => SenderCheck::Unknown,
        });
    }
    found.unwrap_or_default()
}

/// Comments and quoted texts can repeat what the sender wrote. `None` if they don't end.
fn without_comments(text: &str) -> Option<String> {
    let (mut out, mut depth, mut quoted) = (String::new(), 0usize, false);
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' if quoted || depth > 0 => {
                chars.next();
            }
            '"' if depth == 0 => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted && depth > 0 => depth -= 1,
            _ if quoted || depth > 0 => {}
            c => out.push(c),
        }
    }
    (depth == 0 && !quoted).then_some(out)
}

/// Made of what every delivery of an email has in common: the servers on its way add headers of their own, such as `Received`.
fn id(to: &str, list: &[MailHeader], body: &[u8]) -> String {
    let mut hash = Sha256::new();
    let mut add = |bytes: &[u8]| {
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    };
    add(to.to_ascii_lowercase().as_bytes());
    for name in ["From", "To", "Cc", "Subject", "Date", "Message-ID", "Content-Type"] {
        add(name.as_bytes());
        list.iter().filter(|h| is(h, name)).for_each(|h| add(h.get_value_raw()));
    }
    add(body);
    hash.finalize()[..16].iter().map(|b| format!("{b:02x}")).collect()
}

fn without_brackets(text: &str) -> &str {
    let text = text.trim();
    text.strip_prefix('<').unwrap_or(text).split('>').next().unwrap_or_default().trim()
}

/// Without characters that start a new line, or show a text in another order than it has.
fn clean(text: &str) -> String {
    let bad = |c: char| c.is_control() || matches!(c, '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}');
    text.chars().filter(|c| !bad(*c)).collect::<String>().trim().to_owned()
}

fn file_name(text: &str) -> Option<String> {
    let text = clean(text);
    let last = text.rsplit(['/', '\\']).next().unwrap_or_default().trim();
    if last.chars().all(|c| c == '.') {
        return None;
    }
    let mut end = last.len().min(200);
    while !last.is_char_boundary(end) {
        end -= 1;
    }
    Some(last[..end].to_owned())
}

#[cfg(test)]
#[path = "parse_tests.rs"]
mod tests;
