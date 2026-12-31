//! Locally every email is kept, for tests and for the page of `rondine start`.

use rondine::prelude::*;
use rondine_email::prelude::*;
use rondine_local::LocalRuntime;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const RECEIPTS: Mailer = Mailer::new("receipts").key("EMAIL_KEY");

fn app() -> App {
    App::new("shop").mailers([RECEIPTS])
}

fn draft(ctx: &Ctx) -> rondine_email::Draft {
    ctx.email(RECEIPTS).to(("Ada <b>", "ada@example.com")).subject("<script>alert(1)</script>").text("Thank you & bye")
}

/// Whatever the setting is, and without a key.
#[tokio::test]
async fn tests_can_read_the_emails() {
    let build = || LocalRuntime::builder(app()).fetch_handler(|r| async move { panic!("asked {}", r.url) });
    let rt = build().var("EMAIL_RECEIPTS", "postmark:Acme <orders@acme.com>").build().unwrap();
    let sent = draft(rt.ctx()).bcc("bob@example.com").attach(Attachment::new("a.csv", "text/csv", "1,2")).id("order-1").send().await.unwrap();
    draft(rt.ctx()).id("order-1").send().await.unwrap();
    draft(rt.ctx()).send().await.unwrap();
    draft(rt.ctx()).send().await.unwrap();
    let all = rt.emails().unwrap();
    assert_eq!(all.iter().map(|k| k.repeated).collect::<Vec<_>>(), [false, true, false, false]);
    let first = &all[0];
    assert_eq!((&first.message, first.email.to[0].email(), first.email.bcc[0].email()), (&sent.message, "ada@example.com", "bob@example.com"));
    assert_eq!((first.email.from.as_ref().unwrap().email(), first.email.mailer.as_str()), ("orders@acme.com", "receipts"));
    assert_eq!((first.email.attachments[0].name(), &first.email.attachments[0].bytes()[..]), ("a.csv", &b"1,2"[..]));

    // nothing is set
    let rt = build().build().unwrap();
    draft(rt.ctx()).send().await.unwrap();
    assert_eq!(rt.emails().unwrap()[0].email.from, None);
    // what no provider would take isn't kept either
    assert!(draft(rt.ctx()).to("a@example.com\nBcc: b@example.com").send().await.is_err());
    assert!(rt.ctx().email(Mailer::new("other")).to("a@example.com").subject("x").text("x").send().await.unwrap_err().message().contains("not registered"));
    assert_eq!(rt.emails().unwrap().len(), 1);
}

async fn request(to: SocketAddr, method: &str, path: &str) -> (String, String) {
    let mut s = tokio::net::TcpStream::connect(to).await.unwrap();
    s.write_all(format!("{method} {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: 0\r\n\r\n").as_bytes()).await.unwrap();
    let mut all = Vec::new();
    s.read_to_end(&mut all).await.unwrap();
    let all = String::from_utf8_lossy(&all).into_owned();
    let (head, body) = all.split_once("\r\n\r\n").unwrap();
    (head.to_lowercase(), body.to_owned())
}

#[tokio::test]
async fn the_page_shows_them() {
    let rt = LocalRuntime::builder(app()).build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });

    assert!(request(at, "GET", "/_rondine/emails").await.1.contains("None yet"));
    let html = "<script>parent.x()</script><img src=\"cid:logo-2\"><img src='cid:logo'>";
    let image = |id: &str, bytes: &'static str| Attachment::new(format!("{id}.png"), "image/png", bytes).inline(id);
    let id = draft(rt.ctx()).html(html).attach(image("logo", "PNG")).attach(image("logo-2", "PDF")).attach(Attachment::new("ü.html", "text/html", "<script>")).send().await.unwrap().message;

    let (head, list) = request(at, "GET", "/_rondine/emails").await;
    assert!(head.contains("content-security-policy: default-src 'none'"), "{head}");
    assert!(list.contains("ada@example.com") && list.contains("&lt;script&gt;alert(1)") && !list.contains("<script>"), "{list}");

    let (_, one) = request(at, "GET", &format!("/_rondine/emails/{id}")).await;
    assert!(one.contains("Thank you &amp; bye") && one.contains(&format!("/_rondine/emails/{id}/html")) && !one.contains("<script>"), "{one}");

    // the email's own HTML gets no scripts and no access to the app
    let (head, body) = request(at, "GET", &format!("/_rondine/emails/{id}/html")).await;
    assert!(head.contains("content-security-policy: sandbox allow-popups; default-src 'none'"), "{head}");
    assert!(body.contains("src=\"data:image/png;base64,UERG\"") && body.contains("src='data:image/png;base64,UE5H'"), "{body}");

    let (head, file) = request(at, "GET", &format!("/_rondine/emails/{id}/2")).await;
    assert!(head.contains("content-type: application/octet-stream") && head.contains("attachment; filename*=utf-8''%c3%bc.html"), "{head}");
    assert_eq!(file, "<script>");

    for missing in ["/_rondine/emails/nope", &format!("/_rondine/emails/{id}/9"), &format!("/_rondine/emails/{id}/x")] {
        assert!(request(at, "GET", missing).await.0.starts_with("http/1.1 404"), "{missing}");
    }
    assert!(request(at, "POST", "/_rondine/emails").await.0.starts_with("http/1.1 405"));
}

#[tokio::test]
async fn they_survive_a_restart() {
    let dir = std::env::temp_dir().join(format!("rondine-email-{}", std::process::id()));
    let start = || LocalRuntime::builder(app()).data_dir(&dir).build().unwrap();
    draft(start().ctx()).send().await.unwrap();
    assert_eq!(start().emails().unwrap().len(), 1);
    std::fs::remove_dir_all(&dir).unwrap();
}
