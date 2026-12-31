//! What is sent to each provider and what is made of its answer, against fake servers that check a request the way
//! the provider's documentation says. Nothing here can send an email.

use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_email::prelude::*;
use rondine_local::LocalRuntime;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const RECEIPTS: Mailer = Mailer::new("receipts").key("EMAIL_KEY");
const POSTMARK: &str = "postmark:Acme, Inc. <orders@acme.com>";
const RESEND: &str = "resend:Acme, Inc. <orders@acme.com>";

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
    /// Resend's: the key → what was sent with it, and the answer.
    known: HashMap<String, (Value, Value)>,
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
            "https://api.postmarkapp.com/email" => {
                if header("x-postmark-server-token").as_deref() != Some("k3y") {
                    return Ok(answer(401, json!({ "ErrorCode": 10, "Message": "No Account or Server API tokens were supplied" })));
                }
                assert_eq!(header("accept").as_deref(), Some("application/json"));
                self.sent.push(body);
                Ok(answer(200, json!({ "To": "ada@example.com", "SubmittedAt": "2026-12-31T00:00:00Z", "MessageID": format!("pm-{}", self.sent.len()), "ErrorCode": 0, "Message": "OK" })))
            }
            "https://api.resend.com/emails" => {
                if header("authorization").as_deref() != Some("Bearer k3y") {
                    return Ok(answer(401, json!({ "statusCode": 401, "name": "validation_error", "message": "API key is invalid" })));
                }
                let key = header("idempotency-key").expect("every request has one");
                assert!((1..=256).contains(&key.len()));
                if let Some((first, res)) = self.known.get(&key) {
                    let same = *first == body;
                    return Ok(if same { answer(200, res.clone()) } else { answer(409, json!({ "statusCode": 409, "name": "invalid_idempotent_request", "message": "Same idempotency key used with a different request payload." })) });
                }
                self.sent.push(body.clone());
                let res = json!({ "id": format!("re-{}", self.sent.len()) });
                self.known.insert(key, (body, res.clone()));
                Ok(answer(200, res))
            }
            other => panic!("unexpected address {other}"),
        }
    }
}

type Shared = Arc<Mutex<Server>>;
type Lines = Arc<Mutex<Vec<String>>>;

/// Requests, and emails sent.
fn counts(server: &Shared) -> (usize, usize) {
    let s = server.lock().unwrap();
    (s.requests.len(), s.sent.len())
}

fn start(setting: &str, key: &str, faults: Vec<Fault>) -> (LocalRuntime, Shared, Lines) {
    let server = Arc::new(Mutex::new(Server { faults, ..Default::default() }));
    let (at, lines) = (server.clone(), Lines::default());
    let log = lines.clone();
    let rt = LocalRuntime::builder(App::new("shop").mailers([RECEIPTS]).on_message(send))
        .var("EMAIL_RECEIPTS", setting)
        .var("RONDINE_LOG_PAYLOADS_UNTIL", "9999-12-31T00:00:00Z")
        .secret("EMAIL_KEY", key)
        .on_log(move |l| log.lock().unwrap().push(l.json()))
        .fetch_handler(move |req| {
            let done = at.lock().unwrap().take(req);
            async move { done }
        })
        .emails_to_fetch_handler()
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
    receipt(&ctx).id(m.id).send().await?;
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
async fn postmark() {
    let (rt, server, _) = start(POSTMARK, "k3y\n", vec![]);
    assert_eq!(full(rt.ctx()).id("order-1").send().await.unwrap().message, "pm-1");
    assert_eq!(
        server.lock().unwrap().sent[0],
        json!({
            "From": "\"Acme, Inc.\" <orders@acme.com>",
            "To": "\"Ada\" <ada@example.com>, bob@example.com",
            "Cc": "carl@example.com",
            "Bcc": "\"Dora 'D'  x@evil.com \" <dora@example.com>",
            "ReplyTo": "help@acme.com",
            "Subject": "Your receipt",
            "HtmlBody": "<img src=\"cid:logo\">Thank you",
            "TextBody": "Thank you, Ada",
            "Attachments": [
                { "Name": "receipt.pdf", "Content": "UERG", "ContentType": "application/pdf" },
                { "Name": "logo.png", "Content": "UE5H", "ContentType": "image/png", "ContentID": "cid:logo" },
            ],
        })
    );
}

#[tokio::test]
async fn resend() {
    let (rt, server, _) = start(RESEND, "k3y", vec![]);
    assert_eq!(full(rt.ctx()).id("order-1").send().await.unwrap().message, "re-1");
    let server = server.lock().unwrap();
    assert_eq!(server.requests[0].headers["idempotency-key"], "receipts/order-1");
    assert_eq!(
        server.sent[0],
        json!({
            "from": "\"Acme, Inc.\" <orders@acme.com>",
            "to": ["\"Ada\" <ada@example.com>", "bob@example.com"],
            "cc": ["carl@example.com"],
            "bcc": ["\"Dora 'D'  x@evil.com \" <dora@example.com>"],
            "reply_to": ["help@acme.com"],
            "subject": "Your receipt",
            "html": "<img src=\"cid:logo\">Thank you",
            "text": "Thank you, Ada",
            "attachments": [
                { "filename": "receipt.pdf", "content": "UERG", "content_type": "application/pdf" },
                { "filename": "logo.png", "content": "UE5H", "content_type": "image/png", "content_id": "logo" },
            ],
        })
    );
}

#[tokio::test]
async fn an_id_protects_against_sending_twice_where_the_provider_knows_it() {
    // the handler runs twice
    let (rt, server, _) = start(RESEND, "k3y", vec![]);
    let first = receipt(rt.ctx()).id("order-1").send().await.unwrap();
    assert_eq!(receipt(rt.ctx()).id("order-1").send().await.unwrap(), first);
    receipt(rt.ctx()).id("order-2").send().await.unwrap();
    assert_eq!(server.lock().unwrap().sent.len(), 2);
    let other = receipt(rt.ctx()).subject("Other").id("order-1").send().await.unwrap_err();
    assert_eq!(other.kind(), ErrorKind::Conflict);

    // the answer gets lost; also without an ID, the attempts within one call have the same one
    let (rt, server, _) = start(RESEND, "k3y", vec![Fault::AnswerLost]);
    assert_eq!(receipt(rt.ctx()).send().await.unwrap().message, "re-1");
    assert_eq!(counts(&server), (2, 1));
    receipt(rt.ctx()).send().await.unwrap();
    assert_eq!(server.lock().unwrap().sent.len(), 2, "two calls without an ID are two emails");

    // during its maintenance, Postmark says that it took nothing
    let (rt, server, _) = start(POSTMARK, "k3y", vec![Fault::Says(503, json!({ "ErrorCode": 100, "Message": "x" }))]);
    receipt(rt.ctx()).send().await.unwrap();
    assert_eq!(counts(&server), (2, 1));

    // Postmark knows no IDs, so nothing is repeated that may have been sent
    for fault in [Fault::AnswerLost, Fault::NoAnswer, Fault::Says(500, json!({ "ErrorCode": 101, "Message": "x" })), Fault::Says(502, json!(null))] {
        let (rt, server, _) = start(POSTMARK, "k3y", vec![fault]);
        let e = receipt(rt.ctx()).id("order-1").send().await.unwrap_err();
        assert!(e.kind() == ErrorKind::Unavailable && e.message().contains("may have been sent"), "{e}");
        assert_eq!(server.lock().unwrap().requests.len(), 1);
    }
}

#[tokio::test]
async fn a_busy_provider_is_asked_again() {
    let busy = |s| Fault::Wait(s, 429, json!({ "name": "rate_limit_exceeded" }));
    for setting in [POSTMARK, RESEND] {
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
async fn refusals() {
    use ErrorKind::*;
    let pm = |status, code: i64| Fault::Says(status, json!({ "ErrorCode": code, "Message": "about ada@example.com and k3y" }));
    let re = |status, name: &str| Fault::Says(status, json!({ "statusCode": status, "name": name, "message": "about ada@example.com and k3y" }));
    let cases = [
        (POSTMARK, pm(422, 300), Invalid), (POSTMARK, pm(422, 406), Invalid), (POSTMARK, pm(422, 411), Invalid), (POSTMARK, pm(401, 10), Internal),
        (POSTMARK, pm(422, 403), Invalid), (POSTMARK, pm(422, 413), Internal), (POSTMARK, pm(422, 412), Internal), (POSTMARK, pm(422, 9999), Internal),
        (POSTMARK, pm(200, 406), Invalid), (POSTMARK, pm(413, 0), LimitExceeded),
        (RESEND, re(422, "validation_error"), Invalid), (RESEND, re(403, "validation_error"), Internal), (RESEND, re(401, "missing_api_key"), Internal),
        (RESEND, re(429, "daily_quota_exceeded"), LimitExceeded), (RESEND, re(409, "invalid_idempotent_request"), Conflict), (RESEND, re(404, "ada@example.com"), Internal),
    ];
    for (setting, fault, kind) in cases {
        let (rt, server, lines) = start(setting, "k3y", vec![fault]);
        let e = receipt(rt.ctx()).id("order-1").send().await.unwrap_err();
        assert_eq!(e.kind(), kind, "{e}");
        assert!(!e.message().contains("ada@") && !e.message().contains("k3y"), "{e}");
        assert_eq!(server.lock().unwrap().requests.len(), 1, "{e}");
        assert!(lines.lock().unwrap().iter().all(|l| !l.contains("ada@")));
    }
    for setting in [POSTMARK, RESEND] {
        let (rt, server, _) = start(setting, "wrong", vec![]);
        assert_eq!(receipt(rt.ctx()).send().await.unwrap_err().kind(), Internal);
        assert_eq!(server.lock().unwrap().requests.len(), 1);
    }
}

#[tokio::test]
async fn logs_have_no_key_address_or_contents() {
    for setting in [POSTMARK, RESEND] {
        let (rt, server, lines) = start(setting, "k3y", vec![Fault::Wait(0, 429, json!({ "message": "ada@example.com" })), Fault::Says(422, json!({ "ErrorCode": 300, "message": "ada@example.com", "Message": "ada@example.com" }))]);
        // contents of everything else are logged here
        for id in ["order-1", "order-2"] {
            rt.ctx().send(Send { id: id.into() }).await.unwrap();
        }
        rt.drain().await.unwrap();
        assert_eq!(server.lock().unwrap().sent.len(), 1);
        let lines = lines.lock().unwrap().join("\n");
        for there in ["email sent", "sending the email again", "fetch POST https://api.", "contents of the message", "order-2"] {
            assert!(lines.contains(there), "{there}: {lines}");
        }
        for hidden in ["k3y", "ada@", "Ada", "Thank you", "Your receipt", "orders@acme.com"] {
            assert!(!lines.contains(hidden), "{hidden}: {lines}");
        }
    }
}

#[tokio::test]
async fn what_users_type_in_adds_no_recipient_and_no_header() {
    for setting in [POSTMARK, RESEND] {
        let (rt, server, _) = start(setting, "k3y", vec![]);
        let draft = || receipt(rt.ctx());
        let bad = [
            draft().to("a@example.com\r\nBcc: eve@example.com"), draft().to("a@example.com, eve@example.com"), draft().cc(("x\r\nBcc: eve@example.com", "a@example.com")),
            draft().reply_to("a@example.com\nX: y"), draft().subject("Hi\r\nBcc: eve@example.com"), draft().attach(Attachment::new("a\r\nX: y", "text/plain", "")),
            draft().attach(Attachment::new("a", "text/plain\r\nX: y", "")), draft().id("a\r\nx: y"),
        ];
        for d in bad {
            assert_eq!(d.send().await.unwrap_err().kind(), ErrorKind::Invalid);
        }
        assert!(server.lock().unwrap().requests.is_empty());
    }
}

#[tokio::test]
async fn settings() {
    let error = |setting: &'static str| async move { receipt(start(setting, "k3y", vec![]).0.ctx()).send().await.unwrap_err() };
    assert!(error("local").await.message().contains("`EMAIL_RECEIPTS` is not set on this target"));
    assert!(error("orders@acme.com").await.message().starts_with("`EMAIL_RECEIPTS`: "));
    // a provider with a key, and no key
    let rt = LocalRuntime::builder(App::new("shop").mailers([Mailer::new("plain")]))
        .var("EMAIL_PLAIN", RESEND)
        .fetch_handler(|_| async { panic!("asked without a key") })
        .emails_to_fetch_handler()
        .build()
        .unwrap();
    assert!(rt.ctx().email(Mailer::new("plain")).to("a@example.com").subject("x").text("x").send().await.unwrap_err().message().contains("needs a key"));
    assert!(LocalRuntime::builder(App::new("shop").mailers([RECEIPTS])).emails_to_fetch_handler().build().is_err(), "never the network");
}
