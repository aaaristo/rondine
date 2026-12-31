//! <https://resend.com/docs/api-reference/emails/send-email>

use super::{json, list, Answer, Api, MAYBE};
use rondine::email::Email;
use rondine::fetch::{Fetch, FetchResponse};
use rondine::Error;
use serde_json::{json, Value};

pub(super) struct Resend;

impl Api for Resend {
    const NAME: &'static str = "Resend";
    /// For 24 hours, by the header `Idempotency-Key`.
    const KNOWS_IDS: bool = true;

    fn url() -> &'static str {
        "https://api.resend.com/emails"
    }

    fn request(req: Fetch, key: &str, id: &str, email: &Email) -> Fetch {
        let mut body = json!({
            "from": email.from.as_ref().map(ToString::to_string),
            "to": list(&email.to),
            "subject": email.subject,
        });
        for (name, all) in [("cc", &email.cc), ("bcc", &email.bcc), ("reply_to", &email.reply_to)] {
            if !all.is_empty() {
                body[name] = list(all).into();
            }
        }
        for (name, text) in [("html", &email.html), ("text", &email.text)] {
            if let Some(t) = text {
                body[name] = t.as_str().into();
            }
        }
        if !email.attachments.is_empty() {
            body["attachments"] = email
                .attachments
                .iter()
                .map(|a| {
                    let mut file = json!({ "filename": a.name(), "content": a.base64(), "content_type": a.media_type() });
                    if let Some(id) = a.content_id() {
                        file["content_id"] = id.into();
                    }
                    file
                })
                .collect::<Vec<Value>>()
                .into();
        }
        req.bearer(key).header("idempotency-key", id).json(&body)
    }

    fn answer(res: &FetchResponse) -> Answer {
        let (body, status) = (json(res), res.status.as_u16());
        if res.status.is_success() {
            return Answer::Sent(body["id"].as_str().unwrap_or_default().to_owned());
        }
        // one of a fixed list; anything else could be a text with an address in it
        let name = body["name"].as_str().filter(|n| n.len() <= 40 && n.chars().all(|c| c.is_ascii_lowercase() || c == '_')).unwrap_or_default();
        let said = |why: &str| format!("Resend answered {status} {name}: {why}");
        match (status, name) {
            (_, "daily_quota_exceeded" | "monthly_quota_exceeded") => Answer::Refused(Error::limit_exceeded(said("the account may not send more emails for now"))),
            (429, _) => Answer::Busy(Error::unavailable(said("too many requests"))),
            (409, "concurrent_idempotent_requests") => Answer::Unclear(Error::unavailable(said("an attempt with the same ID is still under way"))),
            (409, _) => Answer::Refused(Error::conflict(said("the ID was already used for an email with other contents"))),
            (500.., _) => Answer::Unclear(Error::unavailable(format!("Resend answered {status}{MAYBE}"))),
            (413, _) => Answer::Refused(Error::limit_exceeded(said("the email is too large"))),
            (400 | 422, _) => Answer::Refused(Error::invalid(said("it found a mistake in the email, such as an address that can't exist"))),
            (401 | 403, _) => Answer::Refused(Error::internal(said("the key is wrong or may not do this, or the sender's domain is not verified there"))),
            _ => Answer::Refused(Error::internal(said("see https://resend.com/docs/api-reference/errors"))),
        }
    }
}
