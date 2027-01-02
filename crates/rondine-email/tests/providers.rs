//! What is sent to each provider and what is made of its answer, against fake servers that check a request the way
//! the provider's documentation says. Nothing here can send an email.

use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_email::prelude::*;
use rondine_local::LocalRuntime;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

const RECEIPTS: Mailer = Mailer::new("receipts");
/// The setting is only the sender, and the target decides.
const SES: (&str, &str) = ("Acme, Inc. <orders@acme.com>", "aws");
const BINDING: (&str, &str) = (SES.0, "cloudflare");
const REST: (&str, &str) = (SES.0, "gcp");
const ALL: [(&str, &str); 3] = [SES, BINDING, REST];
const ACCOUNT: &str = "0123456789abcdef0123456789abcdef";

/// What goes wrong with one request.
#[derive(Clone)]
enum Fault {
    /// The server answers this and sends nothing.
    Says(u16, Value),
    Wait(u64, u16, Value),
    /// The server sends the email, and its answer gets lost.
    AnswerLost,
    NoAnswer,
}

#[derive(Default)]
struct Server {
    faults: Vec<Fault>,
    requests: Vec<FetchRequest>,
    sent: Vec<Value>,
}

fn answer(status: u16, body: Value) -> FetchResponse {
    FetchResponse { status: StatusCode::from_u16(status).unwrap(), headers: HeaderMap::new(), body: body.to_string().into() }
}

impl Server {
    fn take(&mut self, req: FetchRequest) -> Result<FetchResponse> {
        self.requests.push(req.clone());
        assert_eq!((req.method.as_str(), req.headers["content-type"].to_str().unwrap()), ("POST", "application/json"));
        assert!(req.headers.contains_key("user-agent") && req.confidential);
        let lost = Err(Error::unavailable("connection reset while talking to ada@example.com"));
        let fault = if self.faults.is_empty() { None } else { Some(self.faults.remove(0)) };
        match fault {
            Some(Fault::Says(status, body)) => return Ok(answer(status, body)),
            Some(Fault::Wait(s, status, body)) => {
                let mut res = answer(status, body);
                res.headers.insert("retry-after", s.into());
                return Ok(res);
            }
            Some(Fault::NoAnswer) => return lost,
            Some(Fault::AnswerLost) => {
                self.accept(&req)?;
                return lost;
            }
            None => {}
        }
        self.accept(&req)
    }

    fn accept(&mut self, req: &FetchRequest) -> Result<FetchResponse> {
        let body: Value = serde_json::from_slice(&req.body).unwrap();
        assert!(req.confidential && !req.follow_redirects, "the key must not follow a redirect");
        let header = |n: &str| req.headers.get(n).map(|v| v.to_str().unwrap().to_owned());
        match req.url.as_str() {
            // the adapter signs it, or gives it to the binding: without a key
            "https://ses.test/v2/email/outbound-emails" => {
                assert!(header("authorization").is_none());
                self.sent.push(body);
                Ok(answer(200, json!({ "MessageId": format!("ses-{}", self.sent.len()) })))
            }
            "https://cloudflare-email.test/send" => {
                assert!(header("authorization").is_none());
                self.sent.push(body);
                Ok(answer(200, json!({ "messageId": format!("<cf-{}@acme.com>", self.sent.len()) })))
            }
            url if url == format!("https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/email/sending/send") => {
                if header("authorization").as_deref() != Some("Bearer k3y") {
                    return Ok(cloudflare(401, 10101));
                }
                self.sent.push(body);
                Ok(answer(200, json!({ "success": true, "errors": [], "messages": [], "result": { "message_id": format!("<cf-{}@acme.com>", self.sent.len()), "delivered": [], "permanent_bounces": [], "queued": ["ada@example.com"], "suppressed_recipients": [] } })))
            }
            other => panic!("unexpected address {other}"),
        }
    }
}

fn cloudflare(status: u16, code: i64) -> FetchResponse {
    answer(status, json!({ "success": false, "errors": [{ "code": code, "message": "about ada@example.com and k3y" }], "messages": [], "result": null }))
}

type Shared = Arc<Mutex<Server>>;
type Lines = Arc<Mutex<Vec<String>>>;

/// Requests, and emails sent.
fn counts(server: &Shared) -> (usize, usize) {
    let s = server.lock().unwrap();
    (s.requests.len(), s.sent.len())
}

fn start((setting, cloud): (&str, &'static str), key: &str, faults: Vec<Fault>) -> (LocalRuntime, Shared, Lines) {
    let server = Arc::new(Mutex::new(Server { faults, ..Default::default() }));
    let (at, lines) = (server.clone(), Lines::default());
    let log = lines.clone();
    let rt = LocalRuntime::builder(App::new("shop").mailers([RECEIPTS]).on_message(send))
        .var("EMAIL_RECEIPTS", setting)
        .var("EMAIL_CLOUDFLARE_ACCOUNT", ACCOUNT)
        .var("RONDINE_LOG_PAYLOADS_UNTIL", "9999-12-31T00:00:00Z")
        .secret("EMAIL_KEY", key)
        .on_log(move |l| log.lock().unwrap().push(l.json()))
        .fetch_handler(move |req| {
            let done = at.lock().unwrap().take(req);
            async move { done }
        })
        .emails_to_fetch_handler(cloud)
        .build()
        .unwrap();
    (rt, server, lines)
}

/// Sends from a handler, because only there everything is logged.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "send", max_attempts = 1)]
struct Send {
    id: String,
}

fn receipt(ctx: &Ctx) -> rondine_email::Draft {
    ctx.email(RECEIPTS).to(("Ada", "ada@example.com")).subject("Your receipt").text("Thank you, Ada")
}

#[on_message]
async fn send(ctx: Ctx, m: Send) -> Result<()> {
    receipt(&ctx).html(m.id).send().await?;
    Ok(())
}

fn full(ctx: &Ctx) -> rondine_email::Draft {
    receipt(ctx)
        .to("bob@example.com")
        .cc("carl@example.com")
        .bcc(("Dora \"D\" <x@evil.com>", "dora@example.com"))
        .reply_to("help@acme.com")
        .html("<img src=\"cid:logo\">Thank you")
        .attach(Attachment::new("receipt.pdf", "application/pdf", "PDF"))
        .attach(Attachment::new("logo.png", "image/png", "PNG").inline("logo"))
}

#[tokio::test]
async fn a_busy_provider_is_asked_again() {
    let busy = |s| Fault::Wait(s, 429, json!({ "code": "E_RATE_LIMIT_EXCEEDED" }));
    for setting in ALL {
        let (rt, server, _) = start(setting, "k3y", vec![busy(0), busy(0)]);
        receipt(rt.ctx()).send().await.unwrap();
        assert_eq!(counts(&server), (3, 1));
        // not for longer than an endpoint can wait
        let (rt, server, _) = start(setting, "k3y", vec![busy(60)]);
        assert_eq!(receipt(rt.ctx()).send().await.unwrap_err().kind(), ErrorKind::Unavailable);
        assert_eq!(server.lock().unwrap().requests.len(), 1);
    }
}

#[tokio::test]
async fn ses() {
    let (rt, server, _) = start(SES, "", vec![]);
    assert_eq!(full(rt.ctx()).to(("Zoë", "zoe@example.com")).send().await.unwrap().message, "ses-1");
    let text = |t: &str| json!({ "Data": t, "Charset": "UTF-8" });
    assert_eq!(
        server.lock().unwrap().sent[0],
        json!({
            "FromEmailAddress": "\"Acme, Inc.\" <orders@acme.com>",
            "Destination": {
                "ToAddresses": ["\"Ada\" <ada@example.com>", "bob@example.com", "=?UTF-8?B?Wm/Dqw==?= <zoe@example.com>"],
                "CcAddresses": ["carl@example.com"],
                "BccAddresses": ["\"Dora 'D'  x@evil.com \" <dora@example.com>"],
            },
            "ReplyToAddresses": ["help@acme.com"],
            "Content": { "Simple": {
                "Subject": text("Your receipt"),
                "Body": { "Html": text("<img src=\"cid:logo\">Thank you"), "Text": text("Thank you, Ada") },
                "Attachments": [
                    { "FileName": "receipt.pdf", "RawContent": "UERG", "ContentType": "application/pdf", "ContentDisposition": "ATTACHMENT", "ContentTransferEncoding": "BASE64" },
                    { "FileName": "logo.png", "RawContent": "UE5H", "ContentType": "image/png", "ContentDisposition": "INLINE", "ContentTransferEncoding": "BASE64", "ContentId": "logo" },
                ],
            } },
        })
    );
}

#[tokio::test]
async fn cloudflare_by_binding_and_api() {
    for (by, address, reply_to, content_id) in [(BINDING, "email", "replyTo", "contentId"), (REST, "address", "reply_to", "content_id")] {
        let (rt, server, _) = start(by, "k3y\n", vec![]);
        assert_eq!(full(rt.ctx()).send().await.unwrap().message, "<cf-1@acme.com>");
        assert_eq!(
            server.lock().unwrap().sent[0],
            json!({
                "from": { address: "orders@acme.com", "name": "Acme, Inc." },
                "to": [{ address: "ada@example.com", "name": "Ada" }, "bob@example.com"],
                "cc": ["carl@example.com"],
                "bcc": [{ address: "dora@example.com", "name": "Dora \"D\" <x@evil.com>" }],
                reply_to: "help@acme.com",
                "subject": "Your receipt",
                "html": "<img src=\"cid:logo\">Thank you",
                "text": "Thank you, Ada",
                "attachments": [
                    { "filename": "receipt.pdf", "content": "UERG", "type": "application/pdf", "disposition": "attachment" },
                    { "filename": "logo.png", "content": "UE5H", "type": "image/png", "disposition": "inline", content_id: "logo" },
                ],
            })
        );
    }
}

/// They know no IDs: only what certainly wasn't sent is repeated.
#[tokio::test]
async fn nothing_is_sent_twice() {
    let aws = |status, kind: &str| Fault::Wait(0, status, json!({ "__type": format!("com.amazonaws#{kind}"), "message": "about ada@example.com" }));
    let cf = |status, code: i64| Fault::Wait(0, status, serde_json::from_slice(&cloudflare(status, code).body).unwrap());
    let thrown = |code: &str| Fault::Wait(0, 400, json!({ "code": code }));
    for (by, again) in [(SES, aws(429, "TooManyRequestsException")), (REST, cf(429, 10004)), (REST, cf(409, 10206)), (BINDING, thrown("E_RATE_LIMIT_EXCEEDED"))] {
        let (rt, server, _) = start(by, "k3y", vec![again]);
        receipt(rt.ctx()).send().await.unwrap();
        assert_eq!(counts(&server), (2, 1));
    }
    for (by, unclear) in [(SES, aws(500, "InternalFailure")), (REST, cf(500, 10002)), (BINDING, thrown("E_INTERNAL_SERVER_ERROR")), (BINDING, thrown("")), (SES, Fault::AnswerLost), (REST, Fault::AnswerLost), (BINDING, Fault::NoAnswer)] {
        let (rt, server, _) = start(by, "k3y", vec![unclear]);
        let e = receipt(rt.ctx()).send().await.unwrap_err();
        assert!(e.kind() == ErrorKind::Unavailable && e.message().contains("may have been sent or not"), "{e}");
        assert_eq!(server.lock().unwrap().requests.len(), 1);
    }
}

#[tokio::test]
async fn refusals() {
    use ErrorKind::*;
    let aws = |status, kind: &str| Fault::Says(status, json!({ "__type": kind, "message": "about ada@example.com" }));
    let cf = |status, code: i64| Fault::Says(status, serde_json::from_slice(&cloudflare(status, code).body).unwrap());
    let thrown = |code: &str| Fault::Says(400, json!({ "code": code }));
    let bounced = Fault::Says(200, json!({ "success": true, "result": { "message_id": "x", "delivered": [], "queued": [], "permanent_bounces": ["ada@example.com"] } }));
    let cases = [
        (SES, aws(400, "MessageRejected"), Invalid), (SES, aws(400, "BadRequestException"), Invalid), (SES, aws(400, "MailFromDomainNotVerifiedException"), Internal),
        (SES, aws(400, "SendingPausedException"), Internal), (SES, aws(400, "LimitExceededException"), LimitExceeded), (SES, aws(403, "AccessDeniedException"), Internal),
        (REST, cf(400, 10001), Invalid), (REST, cf(400, 10200), LimitExceeded), (REST, cf(400, 10205), Invalid), (REST, cf(403, 10204), Internal), (REST, cf(403, 10208), Internal), (REST, cf(404, 10000), Internal),
        (REST, bounced, Invalid),
        (BINDING, thrown("E_VALIDATION_ERROR"), Invalid), (BINDING, thrown("TypeError"), Invalid), (BINDING, thrown("E_DAILY_LIMIT_EXCEEDED"), LimitExceeded), (BINDING, thrown("E_SENDER_NOT_VERIFIED"), Internal),
    ];
    for (by, fault, kind) in cases {
        let (rt, server, _) = start(by, "k3y", vec![fault]);
        let e = receipt(rt.ctx()).send().await.unwrap_err();
        assert_eq!(e.kind(), kind, "{e}");
        assert!(!e.message().contains("ada@") && !e.message().contains("k3y"), "{e}");
        assert_eq!(server.lock().unwrap().requests.len(), 1, "{e}");
    }
    assert_eq!(receipt(start(REST, "wrong", vec![]).0.ctx()).send().await.unwrap_err().kind(), Internal);
}

#[tokio::test]
async fn logs_have_no_key_address_or_contents() {
    for setting in ALL {
        let (rt, server, lines) = start(setting, "k3y", vec![Fault::Wait(0, 429, json!({ "message": "ada@example.com", "code": "E_RATE_LIMIT_EXCEEDED" })), Fault::Says(422, json!({ "ErrorCode": 300, "message": "ada@example.com", "Message": "ada@example.com", "code": "ada@example.com" }))]);
        // contents of everything else are logged here
        for id in ["order-1", "order-2"] {
            rt.ctx().send(Send { id: id.into() }).await.unwrap();
        }
        rt.drain().await.unwrap();
        assert_eq!(server.lock().unwrap().sent.len(), 1);
        let lines = lines.lock().unwrap().join("\n");
        for there in ["email sent", "sending the email again", "fetch POST https://", "contents of the message", "order-2"] {
            assert!(lines.contains(there), "{there}: {lines}");
        }
        for hidden in ["k3y", "ada@", "Ada", "Thank you", "Your receipt", "orders@acme.com"] {
            assert!(!lines.contains(hidden), "{hidden}: {lines}");
        }
    }
}

#[tokio::test]
async fn what_users_type_in_adds_no_recipient_and_no_header() {
    for setting in ALL {
        let (rt, server, _) = start(setting, "k3y", vec![]);
        let draft = || receipt(rt.ctx());
        let bad = [
            draft().to("a@example.com\r\nBcc: eve@example.com"), draft().to("a@example.com, eve@example.com"), draft().cc(("x\r\nBcc: eve@example.com", "a@example.com")),
            draft().reply_to("a@example.com\nX: y"), draft().subject("Hi\r\nBcc: eve@example.com"), draft().attach(Attachment::new("a\r\nX: y", "text/plain", "")),
            draft().attach(Attachment::new("a", "text/plain\r\nX: y", "")),
        ];
        for d in bad {
            assert_eq!(d.send().await.unwrap_err().kind(), ErrorKind::Invalid);
        }
        assert!(server.lock().unwrap().requests.is_empty());
    }
}

#[tokio::test]
async fn settings() {
    let error = |setting: &'static str| async move { receipt(start((setting, "aws"), "k3y", vec![]).0.ctx()).send().await.unwrap_err() };
    assert!(error("local").await.message().contains("`EMAIL_RECEIPTS` is not set on this target"));
    assert!(error("ses:orders@acme.com").await.message().starts_with("`EMAIL_RECEIPTS`: "));
    // a provider with a key, and no key
    let rt = LocalRuntime::builder(App::new("shop").mailers([Mailer::new("plain")]))
        .var("EMAIL_PLAIN", REST.0)
        .var("EMAIL_CLOUDFLARE_ACCOUNT", ACCOUNT)
        .fetch_handler(|_| async { panic!("asked without a key") })
        .emails_to_fetch_handler("gcp")
        .build()
        .unwrap();
    assert!(rt.ctx().email(Mailer::new("plain")).to("a@example.com").subject("x").text("x").send().await.unwrap_err().message().contains("secret `EMAIL_KEY` is not set"));
    assert!(LocalRuntime::builder(App::new("shop").mailers([RECEIPTS])).emails_to_fetch_handler("gcp").build().is_err(), "never the network");
    // and Cloudflare without an account
    for account in ["none", "0123456789abcdef0123456789abcde/"] {
        let rt = LocalRuntime::builder(App::new("shop").mailers([RECEIPTS]))
            .var("EMAIL_RECEIPTS", REST.0)
            .var("EMAIL_CLOUDFLARE_ACCOUNT", account)
            .secret("EMAIL_KEY", "k3y")
            .fetch_handler(|_| async { panic!("asked without an account") })
            .emails_to_fetch_handler("gcp")
            .build()
            .unwrap();
        assert!(receipt(rt.ctx()).send().await.unwrap_err().message().contains("`EMAIL_CLOUDFLARE_ACCOUNT` is not the ID"));
    }
}

/// How it talks to the server is tested in rondine-fetch.
#[tokio::test]
async fn a_mail_server_of_ones_own() {
    let start = |smtp: &str, key: &str, mut answers: Vec<Result<u16>>| {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        let rt = LocalRuntime::builder(App::new("shop").mailers([RECEIPTS])).var("EMAIL_RECEIPTS", SES.0).var("EMAIL_SMTP", smtp);
        let rt = if key.is_empty() { rt } else { rt.secret("EMAIL_KEY", key) };
        let answers = Arc::new(Mutex::new({
            answers.reverse();
            answers
        }));
        let rt = rt.fetch_handler(move |req| {
            seen.lock().unwrap().push(req.url);
            let next = answers.lock().unwrap().pop().unwrap_or(Ok(200));
            async move { next.map(|s| answer(s, Value::Null)) }
        });
        (rt.emails_to_fetch_handler("k8s").build().unwrap(), asked)
    };
    let busy = || Err(Error::unavailable("later"));
    let (rt, asked) = start("smtp://shop@mail.acme.com", "k3y", vec![busy(), Ok(200)]);
    receipt(rt.ctx()).send().await.unwrap();
    assert_eq!(*asked.lock().unwrap(), ["smtp://mail.acme.com:587"; 2]);
    // it may have been sent, or is refused: not again
    for answer in [Err(Error::unavailable(format!("gone{}", rondine::email::MAYBE))), Ok(550)] {
        let (rt, asked) = start("smtps://shop@mail.acme.com", "k3y", vec![answer]);
        receipt(rt.ctx()).send().await.unwrap_err();
        assert_eq!(*asked.lock().unwrap(), ["smtps://mail.acme.com:465"]);
    }
    // a key only if somebody signs in
    let (rt, asked) = start("smtp://shop@mail.acme.com", "", vec![]);
    assert!(receipt(rt.ctx()).send().await.unwrap_err().message().contains("secret `EMAIL_KEY` is not set"));
    assert!(asked.lock().unwrap().is_empty());
    receipt(start("smtp://mail.acme.com", "", vec![]).0.ctx()).send().await.unwrap();
    assert!(receipt(start("mail.acme.com", "", vec![]).0.ctx()).send().await.unwrap_err().message().contains("`EMAIL_SMTP`: the mail server is not valid"));
}
