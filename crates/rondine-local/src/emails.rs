//! Emails that a local target keeps instead of sending them, and the page that shows them.

use crate::clock::Clock;
use crate::db::{lock, random_bytes, sql, Db};
use rondine::email::{Address, Attachment, Email, Kept, Outbox};
use rondine::http::{ApiError, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use rondine::{Error, Result, Timestamp};
use rusqlite::{params, OptionalExtension};

pub(crate) const PAGE: &str = "/_rondine/emails";
/// The newest emails that stay.
const KEEP: u32 = 1000;
/// Shown on the page.
const SHOWN: u32 = 100;

pub(crate) struct LocalOutbox {
    pub db: Db,
    pub clock: Clock,
}

impl Outbox for LocalOutbox {
    fn keep(&self, email: Email) -> Result<String> {
        email.check()?;
        let message = format!("local-{:032x}", u128::from_le_bytes(random_bytes::<16>()));
        let conn = lock(&self.db);
        let repeated: bool = conn
            .query_row("SELECT EXISTS (SELECT 1 FROM emails WHERE mailer = ?1 AND id = ?2)", params![email.mailer, email.id], |r| r.get(0))
            .map_err(sql)?;
        conn.execute(
            "INSERT INTO emails (message, sent_at, mailer, id, repeated, body) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![message, self.clock.now().as_millis(), email.mailer, email.id, repeated, serde_json::to_string(&email)?],
        )
        .map_err(sql)?;
        conn.execute("DELETE FROM emails WHERE seq <= (SELECT MAX(seq) FROM emails) - ?1", params![KEEP]).map_err(sql)?;
        Ok(message)
    }
}

type Row = (String, i64, bool, String);

fn kept((message, at, repeated, body): Row) -> Result<Kept> {
    let email = serde_json::from_str(&body).map_err(|_| Error::internal("a kept email can't be read; `rondine start --fresh` deletes the local data"))?;
    Ok(Kept { message, at: Timestamp::from_millis(at), repeated, email })
}

impl LocalOutbox {
    /// Newest first.
    pub fn newest(&self, limit: u32) -> Result<Vec<Kept>> {
        let conn = lock(&self.db);
        let mut stmt = conn.prepare("SELECT message, sent_at, repeated, body FROM emails ORDER BY seq DESC LIMIT ?1").map_err(sql)?;
        let rows = stmt.query_map(params![limit], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))).map_err(sql)?;
        rows.map(|r| kept(r.map_err(sql)?)).collect()
    }

    /// Oldest first.
    pub fn all(&self) -> Result<Vec<Kept>> {
        let mut all = self.newest(KEEP)?;
        all.reverse();
        Ok(all)
    }

    fn get(&self, message: &str) -> Result<Option<Kept>> {
        let row: Option<Row> = lock(&self.db)
            .query_row("SELECT message, sent_at, repeated, body FROM emails WHERE message = ?1", params![message], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .optional()
            .map_err(sql)?;
        row.map(kept).transpose()
    }

    /// The list, `/<message>` for one email, `/<message>/html` for what a mail program would show, and
    /// `/<message>/<n>` for an attachment.
    pub fn page(&self, req: &RawRequest) -> RawResponse {
        if req.method != Method::GET {
            return ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "only GET works here").into_response();
        }
        let path = req.path.strip_prefix(PAGE).unwrap_or_default().trim_matches('/');
        self.answer(path).unwrap_or_else(|e| e.into_response())
    }

    fn answer(&self, path: &str) -> Result<RawResponse> {
        if path.is_empty() {
            return Ok(html(&list(&self.newest(SHOWN)?), OWN_PAGES));
        }
        let (message, part) = path.split_once('/').map_or((path, None), |(m, p)| (m, Some(p)));
        let found = || Error::not_found("there is no such email; only the newest ones are kept");
        let k = self.get(message)?.ok_or_else(found)?;
        match part {
            None => Ok(html(&one(&k), OWN_PAGES)),
            Some("html") => Ok(html(&with_images(&k.email), THEIR_HTML)),
            Some(n) => {
                let a = n.parse().ok().and_then(|n: usize| k.email.attachments.get(n)).ok_or_else(found)?;
                // never shown as a page of this address
                Ok(RawResponse::new(StatusCode::OK)
                    .with_header("content-type", "application/octet-stream")
                    .with_header("content-disposition", &format!("attachment; filename*=UTF-8''{}", percent(a.name())))
                    .with_header("x-content-type-options", "nosniff")
                    .with_body(a.bytes().clone()))
            }
        }
    }
}

const OWN_PAGES: &str = "default-src 'none'; style-src 'unsafe-inline'; frame-src 'self'";
/// The HTML of an email can have come from anywhere: no scripts, no forms, and no access to the app on the same address.
const THEIR_HTML: &str = "sandbox allow-popups; default-src 'none'; style-src 'unsafe-inline' https:; font-src https: data:; img-src https: data:";

fn html(body: &str, policy: &str) -> RawResponse {
    RawResponse::new(StatusCode::OK)
        .with_header("content-type", "text/html; charset=utf-8")
        .with_header("content-security-policy", policy)
        .with_header("x-content-type-options", "nosniff")
        .with_header("referrer-policy", "no-referrer")
        .with_header("cache-control", "no-store")
        .with_body(body.to_owned())
}

fn percent(text: &str) -> String {
    text.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-_.".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&#39;")
}

/// The images that belong to the HTML, in place of their `cid:` addresses.
fn with_images(email: &Email) -> String {
    let mut html = email.html.clone().unwrap_or_default();
    let mut images: Vec<(&str, &Attachment)> = email.attachments.iter().filter_map(|a| Some((a.content_id()?, a))).collect();
    // `logo-2` before `logo`
    images.sort_by_key(|(id, _)| std::cmp::Reverse(id.len()));
    for (id, a) in images {
        html = html.replace(&format!("cid:{id}"), &format!("data:{};base64,{}", a.media_type(), a.base64()));
    }
    html
}

const STYLE: &str = "<style>:root{color-scheme:light dark}body{font:15px/1.5 system-ui,sans-serif;max-width:60rem;margin:2rem auto;padding:0 1rem}\
table{border-collapse:collapse;width:100%}td,th{text-align:left;padding:.4rem .8rem .4rem 0;border-bottom:1px solid #8884;vertical-align:top;overflow-wrap:anywhere}\
iframe{width:100%;height:36rem;border:1px solid #8886;background:#fff}pre{white-space:pre-wrap;overflow-wrap:anywhere;border:1px solid #8886;padding:1rem}\
.note{opacity:.7}</style>";

fn frame(title: &str, body: &str) -> String {
    format!("<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width\"><title>{0}</title>{STYLE}<h1>{0}</h1>{body}</html>", escape(title))
}

fn people(all: &[Address]) -> String {
    all.iter().map(|a| escape(&a.to_string())).collect::<Vec<_>>().join(", ")
}

const REPEATED: &str = "sent again with the same ID";

fn list(all: &[Kept]) -> String {
    let rows: String = all
        .iter()
        .map(|k| {
            let again = if k.repeated { format!(" <span class=\"note\">({REPEATED})</span>") } else { String::new() };
            format!("<tr><td>{}<td>{}<td><a href=\"{PAGE}/{}\">{}</a>{again}<td>{}", k.at, people(&k.email.to), k.message, escape(&k.email.subject), escape(&k.email.mailer))
        })
        .collect();
    let body = if all.is_empty() { "<p>None yet. Reload this page after the app has sent one.".to_owned() } else { format!("<table><tr><th>Time<th>To<th>Subject<th>Mailer{rows}</table>") };
    frame("Emails", &format!("<p class=\"note\">Kept on this computer; nothing was sent.</p>{body}"))
}

fn one(k: &Kept) -> String {
    let e = &k.email;
    let from = e.from.as_ref().map_or_else(|| "<span class=\"note\">set by each environment</span>".to_owned(), |a| escape(&a.to_string()));
    let id = e.id.as_deref().map(|id| escape(id) + if k.repeated { " (sent again with the same ID)" } else { "" }).unwrap_or_default();
    let files: Vec<String> = e.attachments.iter().enumerate().map(|(i, a)| format!("<a href=\"{PAGE}/{}/{i}\">{}</a> ({}, {} bytes)", k.message, escape(a.name()), escape(a.media_type()), a.bytes().len())).collect();
    let rows: String = [("From", from), ("To", people(&e.to)), ("Cc", people(&e.cc)), ("Bcc", people(&e.bcc)), ("Reply to", people(&e.reply_to)), ("Time", k.at.to_string()), ("Mailer", escape(&e.mailer)), ("ID", id), ("Files", files.join("<br>"))]
        .into_iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(n, v)| format!("<tr><th>{n}<td>{v}"))
        .collect();
    let mut body = format!("<p><a href=\"{PAGE}\">All emails</a></p><table>{rows}</table>");
    if e.html.as_deref().is_some_and(|h| !h.is_empty()) {
        body += &format!("<h2>HTML</h2><iframe sandbox=\"allow-popups\" title=\"HTML of the email\" src=\"{PAGE}/{}/html\"></iframe>", k.message);
    }
    if let Some(t) = e.text.as_deref().filter(|t| !t.is_empty()) {
        body += &format!("<h2>Text</h2><pre>{}</pre>", escape(t));
    }
    frame(&e.subject, &body)
}
