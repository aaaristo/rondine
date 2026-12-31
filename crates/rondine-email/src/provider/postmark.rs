//! <https://postmarkapp.com/developer/api/email-api>

use super::{json, list, Answer, Api, MAYBE};
use rondine::email::Email;
use rondine::fetch::{Fetch, FetchResponse};
use rondine::Error;
use serde_json::{json, Value};

pub(super) struct Postmark;

impl Api for Postmark {
    const NAME: &'static str = "Postmark";
    const KNOWS_IDS: bool = false;

    fn url() -> &'static str {
        "https://api.postmarkapp.com/email"
    }

    fn request(req: Fetch, key: &str, _id: &str, email: &Email) -> Fetch {
        let mut body = json!({
            "From": email.from.as_ref().map(ToString::to_string),
            "To": list(&email.to).join(", "),
            "Subject": email.subject,
        });
        for (name, all) in [("Cc", &email.cc), ("Bcc", &email.bcc), ("ReplyTo", &email.reply_to)] {
            if !all.is_empty() {
                body[name] = list(all).join(", ").into();
            }
        }
        for (name, text) in [("HtmlBody", &email.html), ("TextBody", &email.text)] {
            if let Some(t) = text {
                body[name] = t.as_str().into();
            }
        }
        if !email.attachments.is_empty() {
            body["Attachments"] = email
                .attachments
                .iter()
                .map(|a| {
                    let mut file = json!({ "Name": a.name(), "Content": a.base64(), "ContentType": a.media_type() });
                    if let Some(id) = a.content_id() {
                        file["ContentID"] = format!("cid:{id}").into();
                    }
                    file
                })
                .collect::<Vec<Value>>()
                .into();
        }
        req.header("accept", "application/json").header("x-postmark-server-token", key).json(&body)
    }

    fn answer(res: &FetchResponse) -> Answer {
        let (body, status) = (json(res), res.status.as_u16());
        let code = body["ErrorCode"].as_i64();
        if res.status.is_success() && code.unwrap_or(0) == 0 {
            return Answer::Sent(body["MessageID"].as_str().unwrap_or_default().to_owned());
        }
        let said = |why: &str| format!("Postmark answered {status}, error {}: {why}", code.unwrap_or(0));
        match (status, code) {
            (429, _) => Answer::Busy(Error::unavailable(said("too many requests"))),
            // 100 is its maintenance: it took nothing
            (_, Some(100)) => Answer::Busy(Error::unavailable(said("it is down for maintenance"))),
            (500.., _) => Answer::Unclear(Error::unavailable(format!("Postmark answered {status}{MAYBE}"))),
            (413, _) => Answer::Refused(Error::limit_exceeded(said("the email is too large"))),
            (401, _) => Answer::Refused(Error::internal(said("the key is not a valid server API token"))),
            (_, Some(300 | 403)) => Answer::Refused(Error::invalid(said("it found a mistake in the email, such as an address that can't exist"))),
            (_, Some(406)) => Answer::Refused(Error::invalid(said("the recipient is inactive after a bounce or a complaint, so it sends nothing there"))),
            (_, Some(411)) => Answer::Refused(Error::invalid(said("it doesn't take attachments of this type"))),
            (_, Some(412 | 413)) => Answer::Refused(Error::internal(said("the account is not approved, or may not send to this domain yet"))),
            _ => Answer::Refused(Error::internal(said("the account or the sender's address may not be set up there, see https://postmarkapp.com/developer/api/overview#error-codes"))),
        }
    }
}
