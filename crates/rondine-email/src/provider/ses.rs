//! <https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html>, with the app's own identity.

use super::{json, Answer, Api, MAYBE};
use base64::{engine::general_purpose::STANDARD, Engine};
use rondine::email::{Address, Email, SES};
use rondine::fetch::{Fetch, FetchResponse};
use rondine::Error;
use serde_json::{json, Value};

pub(super) struct Ses;

/// SES wants everything in an address to be ASCII, so other names are MIME encoded words (RFC 2047), of which
/// each has at most 75 characters.
fn address(a: &Address) -> String {
    let Some(name) = a.name().filter(|n| !n.is_ascii()) else { return a.to_string() };
    let mut words = vec![String::new()];
    for c in name.chars() {
        if words.last().is_some_and(|w| w.len() + c.len_utf8() > 45) {
            words.push(String::new());
        }
        words.last_mut().expect("never empty").push(c);
    }
    let words: Vec<String> = words.iter().map(|w| format!("=?UTF-8?B?{}?=", STANDARD.encode(w))).collect();
    format!("{} <{}>", words.join(" "), a.email())
}

fn list(all: &[Address]) -> Vec<String> {
    all.iter().map(address).collect()
}

impl Api for Ses {
    const NAME: &'static str = "Amazon SES";
    const SERVICE: Option<&'static str> = Some(SES);

    fn url(_: &str) -> String {
        "/v2/email/outbound-emails".to_owned()
    }

    fn request(req: Fetch, _: &str, email: &Email) -> Fetch {
        let text = |t: &str| json!({ "Data": t, "Charset": "UTF-8" });
        let mut content = json!({ "Subject": text(&email.subject), "Body": {} });
        for (name, t) in [("Html", &email.html), ("Text", &email.text)] {
            if let Some(t) = t {
                content["Body"][name] = text(t);
            }
        }
        if !email.attachments.is_empty() {
            let file = |a: &rondine::email::Attachment| {
                let mut file = json!({
                    "FileName": a.name(),
                    "RawContent": a.base64(),
                    "ContentType": a.media_type(),
                    "ContentDisposition": if a.content_id().is_some() { "INLINE" } else { "ATTACHMENT" },
                    "ContentTransferEncoding": "BASE64",
                });
                if let Some(id) = a.content_id() {
                    file["ContentId"] = id.into();
                }
                file
            };
            content["Attachments"] = email.attachments.iter().map(file).collect::<Vec<Value>>().into();
        }
        let mut to = json!({ "ToAddresses": list(&email.to) });
        for (name, all) in [("CcAddresses", &email.cc), ("BccAddresses", &email.bcc)] {
            if !all.is_empty() {
                to[name] = list(all).into();
            }
        }
        let mut body = json!({ "FromEmailAddress": email.from.as_ref().map(address), "Destination": to, "Content": { "Simple": content } });
        if !email.reply_to.is_empty() {
            body["ReplyToAddresses"] = list(&email.reply_to).into();
        }
        req.json(&body)
    }

    fn answer(res: &FetchResponse) -> Answer {
        let (body, status) = (json(res), res.status.as_u16());
        if res.status.is_success() {
            return Answer::Sent(body["MessageId"].as_str().unwrap_or_default().to_owned());
        }
        // `Name:http://..` in the header, `prefix#Name` in the body
        let kind = res.header_str("x-amzn-errortype").or(body["__type"].as_str()).unwrap_or_default();
        let kind = kind.split(':').next().unwrap_or_default();
        let kind = kind.rsplit('#').next().filter(|k| k.len() <= 60 && k.chars().all(|c| c.is_ascii_alphanumeric())).unwrap_or_default();
        let said = |why: &str| format!("Amazon SES answered {status} {kind}: {why}");
        match (status, kind) {
            (429, _) | (_, "TooManyRequestsException" | "ThrottlingException") => Answer::Busy(Error::unavailable(said("too many requests, or today's quota is used up"))),
            (500.., _) => Answer::Failed(Error::unavailable(format!("Amazon SES answered {status}{MAYBE}"))),
            (413, _) | (_, "LimitExceededException") => Answer::Failed(Error::limit_exceeded(said("the email or the account is over a limit"))),
            (_, "MailFromDomainNotVerifiedException" | "AccountSuspendedException" | "SendingPausedException") => {
                Answer::Failed(Error::internal(said("the account or the sender's domain may not send in this Region")))
            }
            (_, "MessageRejected") => Answer::Failed(Error::invalid(said("it doesn't take this email. The sender's domain isn't verified in this Region, or the account is still in the sandbox and the recipient isn't verified, or something in the email is not allowed"))),
            (400, _) => Answer::Failed(Error::invalid(said("it found a mistake in the email"))),
            (403, _) => Answer::Failed(Error::internal(said("the app may not send from this address; run `rondine up`"))),
            _ => Answer::Failed(Error::internal(said("see https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_ascii() {
        assert_eq!(address(&"a@example.com".into()), "a@example.com");
        assert_eq!(address(&("Ada, C.", "a@example.com").into()), "\"Ada, C.\" <a@example.com>");
        assert_eq!(address(&("Zoë", "a@example.com").into()), "=?UTF-8?B?Wm/Dqw==?= <a@example.com>");
        let long = address(&("é".repeat(60), "a@example.com").into());
        assert!(long.is_ascii() && long.split(' ').count() == 4 && long.split(' ').all(|w| w.len() <= 75), "{long}");
    }
}
