//! Writes an email as it travels, for tests that let one arrive.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use bytes::Bytes;
use rondine::email::{Address, Attachment, Email};
use rondine::{Error, Result, Timestamp, Ulid};

/// Real senders write all kinds of emails: for those, tests have `receive_raw`.
pub(crate) fn write(email: &Email, now: Timestamp, id: Ulid) -> Result<Bytes> {
    let mut out = String::new();
    let mut header = |name: &str, value: String| {
        if value.contains(['\r', '\n']) {
            return Err(Error::invalid(format!("the email's `{name}` has a line break")));
        }
        if !value.is_empty() {
            out += &format!("{name}: {value}\r\n");
        }
        Ok(())
    };
    header("From", list(email.from.as_slice()))?;
    header("To", list(&email.to))?;
    header("Cc", list(&email.cc))?;
    header("Reply-To", list(&email.reply_to))?;
    header("Subject", word(&email.subject))?;
    header("Date", date(now))?;
    header("Message-ID", format!("<{}@localhost>", id))?;
    header("MIME-Version", "1.0".to_owned())?;
    out += "Content-Type: multipart/mixed; boundary=\"mixed-of-rondine\"\r\n\r\n";
    out += "--mixed-of-rondine\r\nContent-Type: multipart/alternative; boundary=\"texts-of-rondine\"\r\n\r\n";
    for (kind, text) in [("plain", &email.text), ("html", &email.html)] {
        if let Some(text) = text {
            out += &format!("--texts-of-rondine\r\nContent-Type: text/{kind}; charset=utf-8\r\n{}", base64(text.as_bytes()));
        }
    }
    out += "--texts-of-rondine--\r\n";
    for a in &email.attachments {
        out += &file(a)?;
    }
    out += "--mixed-of-rondine--\r\n";
    Ok(out.into())
}

fn file(a: &Attachment) -> Result<String> {
    if [a.name(), a.media_type(), a.content_id().unwrap_or_default()].iter().any(|t| t.contains(['\r', '\n', '"'])) {
        return Err(Error::invalid("an attachment's name, type or ID has a line break or a quote"));
    }
    let id = a.content_id().map(|c| format!("Content-ID: <{c}>\r\n")).unwrap_or_default();
    let (how, name) = (if id.is_empty() { "attachment" } else { "inline" }, crate::emails::percent(a.name()));
    Ok(format!("--mixed-of-rondine\r\nContent-Type: {}\r\nContent-Disposition: {how}; filename*=utf-8''{name}\r\n{id}{}", a.media_type(), base64(a.bytes())))
}

fn base64(bytes: &[u8]) -> String {
    let text = STANDARD.encode(bytes);
    let lines: Vec<&str> = (0..text.len()).step_by(76).map(|i| &text[i..text.len().min(i + 76)]).collect();
    format!("Content-Transfer-Encoding: base64\r\n\r\n{}\r\n", lines.join("\r\n"))
}

fn list(all: &[Address]) -> String {
    let one = |a: &Address| match a.name().filter(|n| !n.is_ascii()) {
        Some(n) => format!("{} <{}>", word(n), a.email()),
        None => a.to_string(),
    };
    all.iter().map(one).collect::<Vec<_>>().join(", ")
}

/// Encoded words (RFC 2047) have at most 75 characters.
fn word(text: &str) -> String {
    if text.is_ascii() {
        return text.to_owned();
    }
    let mut words = vec![String::new()];
    for c in text.chars() {
        if words.last().is_some_and(|w| w.len() + c.len_utf8() > 42) {
            words.push(String::new());
        }
        words.last_mut().expect("there is one").push(c);
    }
    words.iter().map(|w| format!("=?utf-8?B?{}?=", STANDARD.encode(w))).collect::<Vec<_>>().join(" ")
}

/// `Sat, 2 Jan 2027 10:00:00 +0000`.
fn date(now: Timestamp) -> String {
    let text = now.to_string();
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let month = text.get(5..7).and_then(|m| m.parse::<usize>().ok()).and_then(|m| months.get(m.wrapping_sub(1))).unwrap_or(&"Jan");
    format!("{} {month} {} {} +0000", &text[8..10], &text[..4], &text[11..19])
}
