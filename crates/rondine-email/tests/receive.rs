//! An email arrives at a local target, and the app's handler gets it.

use rondine::email::Email;
use rondine::mailbox::Checks;
use rondine::prelude::*;
use rondine_email::prelude::*;
use rondine_local::LocalRuntime;
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SUPPORT: Mailbox = Mailbox::new("support");
const ORDERS: Mailbox = Mailbox::new("new-orders");

#[derive(Bucket)]
#[bucket(name = "files")]
struct Files;

#[on_email(SUPPORT)]
async fn ticket(ctx: Ctx, mail: Received) -> Result<()> {
    if mail.subject() == "broken" {
        return Err(Error::unavailable("not now"));
    }
    for file in mail.attachments() {
        ctx.bucket::<Files>().put(format!("{}/{}", mail.tag().unwrap_or("new"), file.name()), file.bytes()?).await?;
    }
    ctx.bucket::<Files>().put(format!("{}/mail", mail.tag().unwrap_or("new")), format!("{:?} {} {} {}", mail.sender_checked(), mail.from().map_or("?", |a| a.email()), mail.subject(), mail.text())).await?;
    Ok(())
}

#[on_email(ORDERS)]
async fn order(ctx: Ctx, mail: Received) -> Result<()> {
    ctx.bucket::<Files>().put("order", mail.raw().clone()).await.map(|_| ())
}

fn app() -> App {
    App::new("shop").bucket::<Files>().on_email(ticket).on_email(order)
}

fn email(to: &str) -> Email {
    let pdf = Attachment::new("Rechnung ü.pdf", "application/pdf", vec![0u8, 1, 2, 255]);
    Email { from: Some(("Adä", "ada@example.com").into()), to: vec![to.into()], subject: "Hilfe, größer".into(), text: Some("Grüße".into()), attachments: vec![pdf], ..Default::default() }
}

async fn file(rt: &LocalRuntime, key: &str) -> Option<String> {
    rt.ctx().bucket::<Files>().try_get(key).await.unwrap().map(|b| String::from_utf8_lossy(&b.bytes).into_owned())
}

#[tokio::test]
async fn the_handler_gets_an_email_with_its_files() {
    let rt = LocalRuntime::builder(app()).var("MAILBOX_SUPPORT", "support@in.acme.com").build().unwrap();
    rt.receive(&email("Support+42@in.acme.com"), Checks { sender: SenderCheck::Passed, ..Checks::default() }).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(file(&rt, "42/mail").await.unwrap(), "Passed ada@example.com Hilfe, größer Grüße");
    assert_eq!(rt.ctx().bucket::<Files>().get("42/Rechnung ü.pdf").await.unwrap().bytes[..], [0, 1, 2, 255]);

    // without an address, the name of the mailbox is enough
    rt.receive_raw("new-orders@localhost", "Subject: 1\n\n2", Checks::default()).await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(file(&rt, "order").await.unwrap(), "Subject: 1\n\n2");

    let e = rt.receive(&email("support@elsewhere.com"), Checks::default()).await.unwrap_err();
    assert!(e.message().contains("support@in.acme.com, new-orders@localhost"), "{}", e.message());
    assert!(rt.receive(&Email { subject: "a\nBcc: x".into(), ..email("support@in.acme.com") }, Checks::default()).await.is_err());
    assert!(rt.receive_raw("new-orders@localhost", vec![b'x'; 25 * 1024 * 1024 + 1], Checks::default()).await.is_err());
}

/// What gets logged has no address, also while contents are.
#[tokio::test]
async fn a_handler_that_fails_runs_again_and_logs_no_address() {
    let lines = std::sync::Arc::new(Mutex::new(Vec::new()));
    let to = lines.clone();
    let start = Timestamp::parse_rfc3339("2027-01-02T10:00:00Z").unwrap();
    let rt = LocalRuntime::builder(app())
        .manual_clock(start)
        .var("RONDINE_LOG", "debug")
        .var("RONDINE_LOG_PAYLOADS_UNTIL", "2027-01-03T00:00:00Z")
        .on_log(move |l| to.lock().unwrap().push(format!("{l:?}")))
        .build()
        .unwrap();
    rt.receive(&Email { subject: "broken".into(), ..email("support+secret@localhost") }, Checks::default()).await.unwrap();
    for _ in 0..10 {
        rt.drain().await.unwrap();
        rt.advance(1.hours());
    }
    let dead = rt.dead_letters().unwrap();
    assert_eq!((dead.len(), dead[0].queue.as_str(), dead[0].attempts), (1, "app-email-support", 5));
    let lines = lines.lock().unwrap().join("\n");
    assert!(lines.contains("app-email-support"), "{lines}");
    assert!(!["ada", "secret", "localhost", "broken"].iter().any(|w| lines.contains(w)), "{lines}");
}

#[test]
fn what_an_app_declares() {
    app().validate().unwrap();
    let m = serde_json::to_value(app().manifest()).unwrap();
    assert_eq!(m["mailboxes"][1], serde_json::json!({ "name": "new-orders", "var": "MAILBOX_NEW_ORDERS" }));
    let all: Vec<&str> = m["queues"].as_array().unwrap().iter().filter_map(|q| q["name"].as_str()).collect();
    assert_eq!(all, ["app-email-support", "app-email-new-orders"]);
    // an app without one has no trace of it
    assert!(serde_json::to_value(App::new("shop").manifest()).unwrap().get("mailboxes").is_none());
    assert!(std::panic::catch_unwind(|| app().on_email(ticket)).is_err());
    for bad in ["", "Support", "a--b", "-a", "a@b"] {
        let name: &'static str = bad;
        assert!(std::panic::catch_unwind(|| App::new("shop").on_email(rondine_email::EmailHandler::new("x", Mailbox::new(name), |_, _| Box::pin(async { Ok(()) })))).is_err(), "{bad}");
    }
}

#[tokio::test]
async fn a_file_can_be_sent_to_the_local_server() {
    let rt = LocalRuntime::builder(app()).var("MAILBOX_SUPPORT", "support@in.acme.com").build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    let put = |path: &str, body: String| {
        let head = format!("PUT /_rondine/emails{path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: {}\r\n\r\n", body.len());
        async move {
            let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
            s.write_all(head.as_bytes()).await.unwrap();
            s.write_all(body.as_bytes()).await.unwrap();
            let mut all = String::new();
            s.read_to_string(&mut all).await.unwrap();
            all
        }
    };
    // larger than what an endpoint takes
    let large = format!("From: ada@example.com\nSubject: x\n\n{}", "y".repeat(8 * 1024 * 1024));
    let answer = put("?to=support+7@in.acme.com", large).await;
    assert!(answer.starts_with("HTTP/1.1 202"), "{answer}");
    rt.drain().await.unwrap();
    assert!(file(&rt, "7/mail").await.unwrap().starts_with("Unknown ada@example.com x yyy"));
    assert!(put("", "x".into()).await.starts_with("HTTP/1.1 400"));
    assert!(put("?to=eve@in.acme.com", "x".into()).await.starts_with("HTTP/1.1 404"));
}

/// The two questions of the generated Worker that receives for Azure and Google Cloud.
#[tokio::test]
async fn the_worker_of_another_cloud_gives_emails_to_the_app() {
    use rondine::http::{Method, RawRequest};
    use rondine::mailbox::{BUCKET, HEADER, ROUTE, SECRET};
    let rt = LocalRuntime::builder(app()).var("MAILBOX_SUPPORT", "support@in.acme.com").secret(SECRET, "right").build().unwrap();
    let ask = async |secret: Option<&'static str>, question: serde_json::Value| {
        let mut req = RawRequest::new(Method::POST, ROUTE);
        if let Some(s) = secret {
            req.headers.insert(HEADER, s.parse().unwrap());
        }
        req.body = question.to_string().into();
        let res = rt.app().handle_email_http(rt.ctx(), &req).await;
        let body = res.body.collect().await.unwrap();
        (res.status.as_u16(), serde_json::from_slice::<serde_json::Value>(&body).unwrap())
    };
    let store = |to: &str| serde_json::json!({ "store": { "to": to } });
    for wrong in [None, Some("wrong"), Some("")] {
        assert_eq!(ask(wrong, store("support@in.acme.com")).await.0, 403);
    }
    assert_eq!(ask(Some("right"), store("other@in.acme.com")).await, (200, serde_json::json!({ "refuse": true })));
    assert_eq!(ask(Some("right"), serde_json::json!({ "x": 1 })).await.0, 400);

    let (status, place) = ask(Some("right"), store("support+7@in.acme.com")).await;
    assert_eq!((status, place["upload"]["method"].as_str()), (200, Some("PUT")));
    let key = place["key"].as_str().unwrap();
    assert!(place["upload"]["url"].as_str().unwrap().contains(key));
    let stored = |key: &str, to: &str| serde_json::json!({ "stored": { "key": key, "to": to, "returns_to": "ada@example.com" } });
    assert_eq!(ask(Some("right"), stored(key, "support+7@in.acme.com")).await.0, 503, "it isn't there yet");
    // the Worker uploads it
    let raw = "Authentication-Results: mx.cloudflare.net; dmarc=pass header.from=example.com\r\nFrom: ada@example.com\r\nSubject: hi\r\n\r\nyes";
    rt.ctx().platform().blobs().put(BUCKET, key, raw.into(), None).await.unwrap();
    for key in ["../x", "a.eml", "orders/01JGAAAAAAAAAAAAAAAAAAAAAA.eml"] {
        assert_eq!(ask(Some("right"), stored(key, "support+7@in.acme.com")).await.0, 400, "{key}");
    }
    assert_eq!(ask(Some("right"), stored(key, "support+7@in.acme.com")).await, (200, serde_json::json!({})));
    rt.drain().await.unwrap();
    assert_eq!(file(&rt, "7/mail").await.unwrap(), "Passed ada@example.com hi yes");

    // without the secret nobody gets in
    let open = LocalRuntime::in_memory(app()).unwrap();
    let mut req = RawRequest::new(Method::POST, ROUTE);
    req.headers.insert(HEADER, "".parse().unwrap());
    assert_eq!(open.app().handle_email_http(open.ctx(), &req).await.status, 403);
}
