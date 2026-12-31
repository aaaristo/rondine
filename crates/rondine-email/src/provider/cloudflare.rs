//! Cloudflare Email Sending: by the binding of a Worker
//! (<https://developers.cloudflare.com/email-service/api/send-emails/workers-api/>), and with an API token from anywhere else
//! (<https://developers.cloudflare.com/email-service/api/send-emails/rest-api/>). They name some fields differently.

use super::{json, Answer, Api, MAYBE};
use rondine::email::{Address, Attachment, Email, CLOUDFLARE};
use rondine::fetch::{Fetch, FetchResponse};
use rondine::Error;
use serde_json::{json, Value};

/// With the app's own identity.
pub(super) struct Binding;
pub(super) struct Rest;

/// What the binding and the API call the same thing.
struct Names {
    address: &'static str,
    reply_to: &'static str,
    content_id: &'static str,
}

fn body(email: &Email, n: &Names) -> Value {
    let address = |a: &Address| match a.name() {
        Some(name) => json!({ n.address: a.email(), "name": name }),
        None => a.email().into(),
    };
    let list = |all: &[Address]| Value::Array(all.iter().map(address).collect());
    let mut body = json!({ "from": email.from.as_ref().map(address), "to": list(&email.to), "subject": email.subject });
    for (name, all) in [("cc", &email.cc), ("bcc", &email.bcc)] {
        if !all.is_empty() {
            body[name] = list(all);
        }
    }
    // `Email::check` allows only one
    if let Some(a) = email.reply_to.first() {
        body[n.reply_to] = address(a);
    }
    for (name, text) in [("html", &email.html), ("text", &email.text)] {
        if let Some(t) = text {
            body[name] = t.as_str().into();
        }
    }
    if !email.attachments.is_empty() {
        let file = |a: &Attachment| {
            let mut file = json!({ "filename": a.name(), "content": a.base64(), "type": a.media_type(), "disposition": "attachment" });
            if let Some(id) = a.content_id() {
                file["disposition"] = "inline".into();
                file[n.content_id] = id.into();
            }
            file
        };
        body["attachments"] = email.attachments.iter().map(file).collect::<Vec<Value>>().into();
    }
    body
}

const SUPPRESSED: &str = "a recipient is on the account's list of addresses that don't get emails any more";
const SENDER: &str = "the sender's domain is not ready for sending in this account";
const PLAN: &str = "without the Workers Paid plan, only verified addresses get emails";

impl Api for Binding {
    const NAME: &'static str = "Cloudflare";
    const SERVICE: Option<&'static str> = Some(CLOUDFLARE);

    fn url(_: &str) -> String {
        "/send".to_owned()
    }

    fn request(req: Fetch, _: &str, email: &Email) -> Fetch {
        req.json(&body(email, &Names { address: "email", reply_to: "replyTo", content_id: "contentId" }))
    }

    /// The adapter makes an answer of what the binding returns or throws: `{ "messageId" }`, or 400 with `{ "code" }`.
    fn answer(res: &FetchResponse) -> Answer {
        let body = json(res);
        if res.status.is_success() {
            return Answer::Sent(body["messageId"].as_str().unwrap_or_default().to_owned());
        }
        let code = body["code"].as_str().filter(|c| c.len() <= 60 && c.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')).unwrap_or_default();
        let said = |why: &str| format!("Cloudflare answered {code}: {why}");
        match code {
            "E_RATE_LIMIT_EXCEEDED" | "E_EMAIL_SENDING_NOT_READY" => Answer::Busy(Error::unavailable(said("too many requests, or the domain is not ready yet"))),
            "E_DAILY_LIMIT_EXCEEDED" => Answer::Failed(Error::limit_exceeded(said("the account may not send more emails today"))),
            "E_CONTENT_TOO_LARGE" | "E_TOO_MANY_RECIPIENTS" | "E_TOO_MANY_ATTACHMENTS" => Answer::Failed(Error::limit_exceeded(said("the email is too large"))),
            "E_RECIPIENT_SUPPRESSED" => Answer::Failed(Error::invalid(said(SUPPRESSED))),
            "E_RECIPIENT_PLAN_RESTRICTED" => Answer::Failed(Error::internal(said(PLAN))),
            "E_SENDER_NOT_VERIFIED" | "E_SENDER_DOMAIN_NOT_AVAILABLE" | "E_SENDER_DOMAIN_NOT_CONFIGURED" => Answer::Failed(Error::internal(said(SENDER))),
            "E_ACCOUNT_SUSPENDED" => Answer::Failed(Error::internal(said("the account may not send"))),
            "" | "E_INTERNAL_SERVER_ERROR" | "E_DELIVERY_FAILED" => Answer::Failed(Error::unavailable(format!("Cloudflare failed{MAYBE}"))),
            _ => Answer::Failed(Error::invalid(said("it found a mistake in the email"))),
        }
    }
}

impl Api for Rest {
    const NAME: &'static str = "Cloudflare";

    fn url(account: &str) -> String {
        format!("https://api.cloudflare.com/client/v4/accounts/{account}/email/sending/send")
    }

    fn request(req: Fetch, key: &str, email: &Email) -> Fetch {
        req.bearer(key).json(&body(email, &Names { address: "address", reply_to: "reply_to", content_id: "content_id" }))
    }

    fn answer(res: &FetchResponse) -> Answer {
        let (body, status) = (json(res), res.status.as_u16());
        if res.status.is_success() && body["success"] != false {
            let result = &body["result"];
            let some = |name: &str| result[name].as_array().is_some_and(|a| !a.is_empty());
            if !some("delivered") && !some("queued") && (some("permanent_bounces") || some("suppressed_recipients")) {
                return Answer::Failed(Error::invalid("Cloudflare can't deliver the email to any of its recipients: the addresses don't exist, or don't get emails any more"));
            }
            return Answer::Sent(result["message_id"].as_str().unwrap_or_default().to_owned());
        }
        let code = body["errors"][0]["code"].as_i64().unwrap_or_default();
        let said = |why: &str| format!("Cloudflare answered {status} (error {code}): {why}");
        match (status, code) {
            (429, _) => Answer::Busy(Error::unavailable(said("too many requests, or today's quota is used up"))),
            (_, 10206) => Answer::Busy(Error::unavailable(said("the domain is not ready for sending yet"))),
            (500.., _) => Answer::Failed(Error::unavailable(format!("Cloudflare answered {status}{MAYBE}"))),
            (413, _) | (_, 10200) => Answer::Failed(Error::limit_exceeded(said("the email is too large"))),
            (_, 10205) => Answer::Failed(Error::invalid(said(SUPPRESSED))),
            (_, 10208) => Answer::Failed(Error::internal(said(PLAN))),
            (_, 10203 | 10204) => Answer::Failed(Error::internal(said(SENDER))),
            (400, _) => Answer::Failed(Error::invalid(said("it found a mistake in the email"))),
            (401 | 403, _) => Answer::Failed(Error::internal(said("the key is wrong, or the account may not send"))),
            (404, _) => Answer::Failed(Error::internal(said("there is no such account; check `EMAIL_CLOUDFLARE_ACCOUNT`"))),
            _ => Answer::Failed(Error::internal(said("see https://developers.cloudflare.com/email-service/api/send-emails/rest-api/"))),
        }
    }
}
