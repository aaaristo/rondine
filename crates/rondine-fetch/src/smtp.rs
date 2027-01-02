//! Emails by SMTP, to a mail server of one's own. Nothing is sent without encryption, and no error repeats what the server says,
//! because that can have an address in it.

use crate::authority;
use lettre::message::header::ContentType;
use lettre::message::{Attachment as File, Mailbox, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::{Credentials, Mechanism};
use lettre::transport::smtp::client::{AsyncSmtpConnection, Certificate, CertificateStore, TlsParameters};
use lettre::transport::smtp::extension::ClientId;
use lettre::transport::smtp::Error as Failed;
use lettre::Message;
use rondine::email::{Address, Attachment, Email, SmtpServer, MAYBE};
use rondine::{Error, Result};
use std::time::Duration;

/// For each step. An email can have some megabytes.
const TIMEOUT: Duration = Duration::from_secs(20);

fn invalid(what: &str) -> Error {
    Error::invalid(format!("{what} of the email can't be sent by SMTP"))
}

fn mailbox(a: &Address) -> Result<Mailbox> {
    let email = a.email().parse().map_err(|_| invalid("an address"))?;
    Ok(Mailbox::new(a.name().map(str::to_owned), email))
}

fn file(a: &Attachment) -> Result<SinglePart> {
    let kind = ContentType::parse(a.media_type()).map_err(|_| invalid("the type of a file"))?;
    let of = match a.content_id() {
        Some(id) => File::new_inline_with_name(id.to_owned(), a.name().to_owned()),
        None => File::new(a.name().to_owned()),
    };
    Ok(of.body(a.bytes().to_vec(), kind))
}

/// The email as it goes over the line: the texts as alternatives, pictures of the HTML beside it, and then the files.
fn message(email: &Email, id: &str) -> Result<Message> {
    let from = email.from.as_ref().ok_or_else(|| Error::internal("the email has no sender"))?;
    let mut all = Message::builder().from(mailbox(from)?).subject(email.subject.as_str()).message_id(Some(id.to_owned()));
    for a in &email.to {
        all = all.to(mailbox(a)?);
    }
    for a in &email.cc {
        all = all.cc(mailbox(a)?);
    }
    for a in &email.bcc {
        all = all.bcc(mailbox(a)?);
    }
    for a in &email.reply_to {
        all = all.reply_to(mailbox(a)?);
    }
    let (inline, files): (Vec<_>, Vec<_>) = email.attachments.iter().partition(|a| a.content_id().is_some());
    let mut texts = MultiPart::alternative().build();
    if let Some(t) = email.text.as_ref().filter(|t| !t.is_empty()) {
        texts = texts.singlepart(SinglePart::plain(t.clone()));
    }
    if let Some(h) = email.html.as_ref().filter(|h| !h.is_empty()) {
        let html = SinglePart::html(h.clone());
        texts = match inline.is_empty() {
            true => texts.singlepart(html),
            false => {
                let mut related = MultiPart::related().singlepart(html);
                for a in &inline {
                    related = related.singlepart(file(a)?);
                }
                texts.multipart(related)
            }
        };
    }
    // pictures without a text that could show them are files like the others
    let files = if email.html.as_ref().is_some_and(|h| !h.is_empty()) { files } else { email.attachments.iter().collect() };
    let body = match files.is_empty() {
        true => texts,
        false => {
            let mut mixed = MultiPart::mixed().multipart(texts);
            for a in files {
                mixed = mixed.singlepart(file(a)?);
            }
            mixed
        }
    };
    all.multipart(body).map_err(|_| invalid("a part"))
}

fn tls(host: &str) -> Result<TlsParameters> {
    let bad = |_| Error::internal("TLS for the mail server can't be set up");
    let mut with = TlsParameters::builder(host.to_owned()).certificate_store(CertificateStore::WebpkiRoots);
    if let Some(pem) = authority() {
        with = with.add_root_certificate(Certificate::from_pem(pem.as_bytes()).map_err(bad)?);
    }
    with.build_rustls().map_err(bad)
}

/// What an error means before the email itself has been offered: nothing was sent.
fn before(what: &str, host: &str) -> impl Fn(Failed) -> Error {
    let (what, host) = (what.to_owned(), host.to_owned());
    move |e| {
        let text = match e.status() {
            Some(code) => format!("the mail server {host} refuses {what} (code {code})"),
            // about certificates and connections, in which there is no address
            None => format!("the mail server {host}: {what} failed: {}", std::iter::successors(std::error::Error::source(&e), |s| s.source()).last().map_or(e.to_string(), ToString::to_string)),
        };
        // a certificate that nobody here trusts is an error of the connection for lettre, and asking again doesn't help
        if e.is_permanent() || e.is_tls() || e.is_client() || (e.status().is_none() && text.contains("certificate")) { Error::internal(text) } else { Error::unavailable(text) }
    }
}

/// Sends an email, and returns its `Message-ID`. `number` makes that one unique.
pub async fn send(server: &SmtpServer, password: &str, email: &Email, number: u128) -> Result<String> {
    let host = &server.host;
    let domain = email.from.as_ref().map_or("", |a| a.domain());
    let id = format!("<{number:032x}@{domain}>");
    let message = message(email, &id)?;
    let (me, tls) = (ClientId::Domain(domain.to_owned()), tls(host)?);
    let late = |what: &'static str| move |_| Error::unavailable(format!("the mail server {host} took too long for {what}"));

    let first = server.tls_first.then(|| tls.clone());
    let connect = AsyncSmtpConnection::connect_tokio1((host.as_str(), server.port), Some(TIMEOUT), &me, first, None);
    let mut c = tokio::time::timeout(TIMEOUT, connect).await.map_err(late("connecting"))?.map_err(before("the connection", host))?;
    if !server.tls_first {
        if !c.can_starttls() {
            return Err(Error::internal(format!("the mail server {host} offers no encryption (STARTTLS) on port {}, and nothing is sent without", server.port)));
        }
        tokio::time::timeout(TIMEOUT, c.starttls(tls, &me)).await.map_err(late("encryption"))?.map_err(before("encryption", host))?;
    }
    if let Some(user) = &server.user {
        let who = Credentials::new(user.clone(), password.to_owned());
        let auth = async { c.auth(&[Mechanism::Plain, Mechanism::Login], &who).await };
        tokio::time::timeout(TIMEOUT, auth).await.map_err(late("signing in"))?.map_err(before("signing in", host))?;
    }
    let sent = tokio::time::timeout(3 * TIMEOUT, c.send(message.envelope(), &message.formatted())).await;
    let lost = || Error::unavailable(format!("the mail server {host} did not answer{MAYBE}"));
    match sent.map_err(|_| lost())? {
        Ok(_) => {
            // it has the email; how the connection ends doesn't matter
            let _ = tokio::time::timeout(Duration::from_secs(2), c.quit()).await;
            Ok(id)
        }
        Err(e) => Err(match e.status() {
            // 552 and 452: too large, or no room
            Some(code) if code.to_string() == "552" => Error::limit_exceeded(format!("the email is too large for the mail server {host}")),
            Some(code) if e.is_permanent() => Error::invalid(format!("the mail server {host} refuses the sender, a recipient or the contents (code {code})")),
            Some(code) => Error::unavailable(format!("the mail server {host} can't take the email now (code {code})")),
            None => lost(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::ErrorKind;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio_rustls::{rustls, TlsAcceptor};

    /// What a mail server answers to one word, instead of what it does otherwise. `""`: the connection ends.
    type Says = HashMap<&'static str, &'static str>;
    type Seen = Arc<Mutex<Vec<String>>>;

    trait Line: AsyncRead + AsyncWrite + Unpin + Send {}
    impl<T: AsyncRead + AsyncWrite + Unpin + Send> Line for T {}

    async fn talk(s: impl Line + 'static, tls: TlsAcceptor, mut encrypted: bool, says: Says, seen: Seen) -> Option<()> {
        let mut s: BufReader<Box<dyn Line>> = BufReader::new(Box::new(s));
        if encrypted {
            s = BufReader::new(Box::new(tls.accept(s).await.ok()?));
        }
        s.write_all(b"220 here\r\n").await.ok()?;
        loop {
            let mut line = String::new();
            if s.read_line(&mut line).await.ok()? == 0 {
                return None;
            }
            seen.lock().unwrap().push(format!("{}{}", if encrypted { "" } else { "open " }, line.trim_end()));
            let word = line.split([' ', '\r']).next()?.to_uppercase();
            let normal = match word.as_str() {
                "EHLO" if encrypted => "250-here\r\n250 AUTH PLAIN LOGIN",
                "EHLO" => "250-here\r\n250 STARTTLS",
                "AUTH" => "235 ok",
                "DATA" => "354 go on",
                "STARTTLS" => "220 go on",
                _ => "250 ok",
            };
            let answer = *says.get(word.as_str()).unwrap_or(&normal);
            if answer.is_empty() {
                return None;
            }
            s.write_all(format!("{answer}\r\n").as_bytes()).await.ok()?;
            if answer.starts_with("354") {
                let mut all = Vec::new();
                while !all.ends_with(b"\r\n.\r\n") {
                    all.push(s.read_u8().await.ok()?);
                }
                seen.lock().unwrap().push(String::from_utf8(all).unwrap());
                let end = *says.get("end").unwrap_or(&"250 ok");
                if end.is_empty() {
                    return None;
                }
                s.write_all(format!("{end}\r\n").as_bytes()).await.ok()?;
            }
            if word == "STARTTLS" && answer.starts_with("220") {
                s = BufReader::new(Box::new(tls.accept(s).await.ok()?));
                encrypted = true;
            }
        }
    }

    async fn server(tls: &TlsAcceptor, tls_first: bool, says: &[(&'static str, &'static str)]) -> (SmtpServer, Seen) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (seen, tls, says) = (Seen::default(), tls.clone(), says.iter().copied().collect::<Says>());
        let all = seen.clone();
        tokio::spawn(async move {
            while let Ok((s, _)) = listener.accept().await {
                tokio::spawn(talk(s, tls.clone(), tls_first, says.clone(), all.clone()));
            }
        });
        (SmtpServer { tls_first, host: "localhost".into(), port, user: Some("shop".into()) }, seen)
    }

    fn email() -> Email {
        Email {
            from: Some(("Zoë", "orders@acme.com").into()),
            to: vec![("Ada", "ada@example.com").into()],
            bcc: vec!["dora@example.com".into()],
            subject: "Your receipt".into(),
            text: Some("Thank you\n.\nAda".into()),
            html: Some("<img src=\"cid:logo\">".into()),
            attachments: vec![Attachment::new("receipt.pdf", "application/pdf", "PDF"), Attachment::new("logo.png", "image/png", "PNG").inline("logo")],
            ..Default::default()
        }
    }

    /// In one test, because whom it trusts is the same for the whole process.
    #[tokio::test]
    async fn emails_go_to_a_mail_server() {
        let made = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
        let key = rustls::pki_types::PrivateKeyDer::try_from(made.signing_key.serialize_der()).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider())).with_safe_default_protocol_versions().unwrap().with_no_client_auth().with_single_cert(vec![made.cert.der().clone()], key).unwrap();
        let tls = TlsAcceptor::from(Arc::new(config));
        let commands = |s: &Seen| s.lock().unwrap().join("\n");

        // nobody knows its authority
        let (to, seen) = server(&tls, false, &[]).await;
        let e = send(&to, "pw", &email(), 7).await.unwrap_err();
        assert!(e.kind() == ErrorKind::Internal && e.message().contains("certificate"), "{e}");
        assert_eq!(seen.lock().unwrap().len(), 2, "{}", commands(&seen));
        assert!(crate::trust("-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----").is_err() && crate::trust("").is_err());
        crate::trust(&made.cert.pem()).unwrap();

        for tls_first in [false, true] {
            let (to, seen) = server(&tls, tls_first, &[]).await;
            assert_eq!(send(&to, "pw", &email(), 7).await.unwrap(), "<00000000000000000000000000000007@acme.com>");
            let all = commands(&seen);
            // AHNob3AAcHc=: shop and pw
            for there in ["EHLO acme.com", "\nAUTH PLAIN AHNob3AAcHc=", "\nMAIL FROM:<orders@acme.com>", "\nRCPT TO:<ada@example.com>", "\nRCPT TO:<dora@example.com>", "Message-ID: <00000000000000000000000000000007@acme.com>", "\r\n..\r\n", "multipart/mixed", "multipart/related", "multipart/alternative", "Content-ID: <logo>", "filename=\"receipt.pdf\"", "\r\n\r\nPDF\r\n"] {
                assert!(all.contains(there), "{there}: {all}");
            }
            assert!(!all.to_lowercase().contains("\nbcc:"), "{all}");
            let open: Vec<&str> = all.lines().filter(|l| l.starts_with("open ")).collect();
            assert_eq!(open, if tls_first { vec![] } else { vec!["open EHLO acme.com", "open STARTTLS"] });
        }
        // one that asks nobody who they are
        let (to, seen) = server(&tls, true, &[]).await;
        send(&SmtpServer { user: None, ..to }, "", &email(), 7).await.unwrap();
        assert!(!commands(&seen).contains("AUTH"));

        use ErrorKind::*;
        let cases: [(&[(&str, &str)], ErrorKind, bool); 9] = [
            (&[("EHLO", "250 here")], Internal, false),
            (&[("STARTTLS", "454 not now")], Unavailable, false),
            (&[("AUTH", "535 ada@example.com")], Internal, false),
            (&[("AUTH", "454 later")], Unavailable, false),
            (&[("MAIL", "550 ada@example.com")], Invalid, false),
            (&[("RCPT", "451 ada@example.com")], Unavailable, false),
            (&[("end", "552 large")], LimitExceeded, false),
            (&[("end", "554 ada@example.com")], Invalid, false),
            // the email is there, or it isn't
            (&[("end", "")], Unavailable, true),
        ];
        for (says, kind, maybe) in cases {
            let (to, seen) = server(&tls, false, says).await;
            let e = send(&to, "pw", &email(), 7).await.unwrap_err();
            assert_eq!((e.kind(), e.message().ends_with(MAYBE)), (kind, maybe), "{says:?}: {e}");
            assert!(!e.message().contains("ada@") && !e.message().contains("pw"), "{e}");
            let secret = commands(&seen).lines().any(|l| l.starts_with("open AUTH") || l.starts_with("open MAIL"));
            assert!(!secret, "{}", commands(&seen));
        }
        // nobody there
        let free = TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().port();
        let e = send(&SmtpServer { tls_first: false, host: "localhost".into(), port: free, user: None }, "", &email(), 7).await.unwrap_err();
        assert!(e.kind() == Unavailable && !e.message().ends_with(MAYBE), "{e}");
    }
}
