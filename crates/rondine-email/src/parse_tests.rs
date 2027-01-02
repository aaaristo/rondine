use super::*;
use rondine::mailbox::Checks;

fn arrived(to: &str) -> Arrived {
    Arrived { key: "k".into(), to: to.into(), returns_to: Some("a@example.com".into()), checks: Checks::default(), results_by: None }
}
fn read(raw: impl Into<Bytes>) -> Received {
    Received::read(arrived("support@in.acme.com"), raw.into())
}
fn checked(raw: &str) -> SenderCheck {
    Received::read(Arrived { results_by: Some("mx.cloudflare.net".into()), ..arrived("x@y.z") }, raw.to_owned().into()).sender_checked()
}

const REAL: &str = "Received: from a by b; Sat, 2 Jan 2027 10:00:01 +0000\r\n\
From: =?utf-8?Q?Ad=C3=A4?= Lovelace <ada@example.com>\r\n\
To: Support <support@in.acme.com>, \"B, C\" <b@example.com>\r\n\
Cc: c@example.com\r\n\
Subject: =?iso-8859-1?Q?Caf=E9?= is\r\n closed\r\n\
Date: Sat, 2 Jan 2027 11:00:00 +0100\r\n\
Message-ID: <1@example.com>\r\n\
In-Reply-To: <0@in.acme.com>\r\n\
Content-Type: multipart/mixed; boundary=\"out er\"\r\n\r\n\
This is for old programs.\r\n\
--out er\r\n\
Content-Type: multipart/related; boundary=outer2\r\n\r\n\
--outer2\r\n\
Content-Type: multipart/alternative; boundary=in\r\n\r\n\
--in\r\n\
Content-Type: text/plain; charset=iso-8859-1\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n\
Caf=E9 a=\r\n\
b\r\n\
--in\r\n\
Content-Type: text/html; charset=utf-8\r\nContent-Transfer-Encoding: BASE64\r\n\r\n\
PGI+Q2Fmw6k8\r\nL2I+\r\n\
--in--\r\n\
--outer2\r\n\
Content-Type: image/png; name=logo.png\r\nContent-ID: <logo>\r\nContent-Transfer-Encoding: base64\r\n\r\n\
UE5H\r\n\
--outer2--\r\n\
--out er\r\n\
Content-Type: application/pdf\r\nContent-Disposition: attachment; filename*=utf-8''..%2F%C3%BCber.pdf\r\n\r\n\
%PDF\r\n\r\n\
--out er\r\n\
Content-Type: message/rfc822\r\n\r\n\
Subject: inner\r\n\r\nhello\r\n\
--out er--\r\nend\r\n";

#[test]
fn an_email_as_programs_write_them() {
    let m = read(REAL);
    let from = m.from().unwrap();
    assert_eq!((from.name(), from.email()), (Some("Adä Lovelace"), "ada@example.com"));
    assert_eq!(m.reply_to().unwrap().email(), "ada@example.com");
    assert_eq!(m.recipients().iter().map(|a| a.email()).collect::<Vec<_>>(), ["support@in.acme.com", "b@example.com", "c@example.com"]);
    assert_eq!((m.subject(), m.message_id(), m.in_reply_to()), ("Café is closed", Some("1@example.com"), Some("0@in.acme.com")));
    assert_eq!(m.date().unwrap().to_string(), "2027-01-02T10:00:00.000Z");
    assert_eq!((m.text(), m.html()), ("Café ab", "<b>Café</b>"));
    let files: Vec<_> = m.attachments().iter().map(|f| (f.index(), f.name(), f.media_type(), f.content_id(), f.bytes().unwrap())).collect();
    assert_eq!(files[0], (0, "logo.png", "image/png", Some("logo"), "PNG".into()));
    assert_eq!(files[1], (1, "über.pdf", "application/pdf", None, "%PDF\r\n".into()));
    assert_eq!(files[2], (2, "file-3.eml", "message/rfc822", None, "Subject: inner\r\n\r\nhello".into()));
    assert!(files.len() == 3 && m.problem().is_none() && !m.is_automatic());
    assert_eq!(m.raw(), REAL);
    let debug = format!("{m:?}");
    assert!(!["ada", "acme", "Caf", "logo", "ber"].iter().any(|w| debug.contains(w)), "{debug}");
    // the same with the line ends of Unix
    let unix = read(REAL.replace("\r\n", "\n"));
    assert_eq!((unix.text(), unix.html(), unix.attachments().len()), (m.text(), m.html(), 3));
}

#[test]
fn one_without_parts() {
    let m = read("From: a@b.c\nSubject: x\n\nHello\n");
    assert_eq!((m.text(), m.html(), m.attachments().len(), m.tag()), ("Hello\n", "", 0, None));
    assert_eq!(read("From: a@b.c\nContent-Type: text/html\n\n<p>").html(), "<p>");
    // the whole email is a file
    let m = read("Content-Type: application/zip; name=\"a.zip\"\nContent-Transfer-Encoding: base64\n\nUEs=");
    assert_eq!((m.attachments()[0].name(), m.attachments()[0].bytes().unwrap()), ("a.zip", "PK".into()));
}

#[test]
fn the_id_is_that_of_the_email_and_not_of_its_way() {
    let id = |to: &str, raw: &str| Received::read(arrived(to), raw.to_owned().into()).id().to_owned();
    let first = id("s@a.b", REAL);
    assert_eq!(first.len(), 32);
    assert_eq!(first, id("S@A.b", &format!("Received: again\r\nAuthentication-Results: x; dmarc=pass\r\n{REAL}")));
    for other in [id("s+1@a.b", REAL), id("s@a.b", &REAL.replace("<1@", "<2@")), id("s@a.b", &REAL.replace("UE5H", "UE5I")), id("s@a.b", &REAL.replace("closed", "open"))] {
        assert_ne!(first, other);
    }
}

#[test]
fn only_the_provider_says_who_the_sender_is() {
    let with = |results: &str| checked(&format!("Authentication-Results: {results}\r\nFrom: Ada <ada@example.com>\r\n\r\nx"));
    assert_eq!(with("mx.cloudflare.net; spf=fail; dkim=pass; dmarc=pass header.from=Example.com"), SenderCheck::Passed);
    assert_eq!(with("mx.cloudflare.net 1;\r\n dmarc=pass (p=none) header.from=ada@example.com policy.dmarc=none"), SenderCheck::Passed);
    assert_eq!(with("mx.cloudflare.net; dmarc=fail header.from=example.com"), SenderCheck::Failed);
    for unknown in [
        "mx.cloudflare.net; dmarc=none", "mx.cloudflare.net; spf=pass", "mx.cloudflare.net", "evil.com; dmarc=pass", "", "; dmarc=pass",
        "mx.cloudflare.net.evil.com; dmarc=pass",
        // about another address than the app sees
        "mx.cloudflare.net; dmarc=pass header.from=evil.com",
        "mx.cloudflare.net; dmarc=fail; dmarc=pass",
        // what the sender wrote, repeated by the provider
        "mx.cloudflare.net; spf=none smtp.helo=\"; dmarc=pass\"", "mx.cloudflare.net; spf=none (x; dmarc=pass header.from=example.com)", "mx.cloudflare.net; spf=none (\\); dmarc=pass",
    ] {
        assert_eq!(with(unknown), SenderCheck::Unknown, "{unknown}");
    }
    let real = "Authentication-Results: mx.cloudflare.net; dmarc=fail\r\n";
    let forged = "Authentication-Results: mx.cloudflare.net; dmarc=pass\r\n";
    assert_eq!(checked(&format!("{real}{forged}From: a@b.c\r\n\r\n")), SenderCheck::Failed);
    // with two senders nobody knows which one was checked
    for from in ["From: a@b.c\r\nFrom: eve@evil.com\r\n", "From: a@b.c, eve@evil.com\r\n", "From: a@b.c\r\nfrom : eve@evil.com\r\n", ""] {
        assert_eq!(checked(&format!("{forged}{from}\r\n")), SenderCheck::Unknown, "{from}");
        let passed = Arrived { checks: Checks { sender: SenderCheck::Passed, ..Checks::default() }, ..arrived("x@y.z") };
        let m = Received::read(passed, format!("{from}\r\n").into());
        assert_eq!((m.sender_checked(), m.from()), (SenderCheck::Unknown, None), "{from}");
    }
}

#[test]
fn a_name_can_not_leave_its_folder() {
    let name = |n: &str| file_name(n).unwrap_or_default();
    assert_eq!(name("../../etc/passwd"), "passwd");
    assert_eq!(name("C:\\a\\b.txt"), "b.txt");
    assert_eq!(name("bill\u{202e}fdp.exe\r\nX: y"), "billfdp.exeX: y");
    assert_eq!(name(&"ü".repeat(300)).len(), 200);
    for none in ["", "..", ".", "a/", "/..", " ", "\0"] {
        assert_eq!(file_name(none), None, "{none:?}");
    }
    let m = read("Subject: =?utf-8?Q?a=0D=0ABcc:_x?=\r\nFrom: =?utf-8?Q?a=0Ab?= <a@b.c>\r\n\r\n");
    assert_eq!((m.subject(), m.from().unwrap().name()), ("aBcc: x", Some("ab")));
}

#[test]
fn automatic_emails_are_recognized() {
    let auto = |h: &str| read(format!("From: a@b.c\r\n{h}\r\n\r\nx")).is_automatic();
    for h in ["Auto-Submitted: auto-replied", "Precedence: Bulk", "List-Id: <x>", "Content-Type: multipart/report; boundary=x"] {
        assert!(auto(h), "{h}");
    }
    assert!(!auto("Auto-Submitted: no") && !auto("Precedence: first-class"));
    assert!(read("From: MAILER-DAEMON@x.com\r\n\r\n").is_automatic());
    let bounce = Arrived { returns_to: Some(String::new()), ..arrived("x@y.z") };
    assert!(Received::read(bounce, "From: a@b.c\r\n\r\n".into()).is_automatic());
}

/// A part of an email can't be read, and everything else can.
#[test]
fn broken_emails_still_arrive() {
    let m = read("From: a@b.c\r\nno header\r\nSubject: x\r\nContent-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\nContent-Transfer-Encoding: base64\r\n\r\nno&base64!\r\n--b\r\nContent-Type: a/b\r\nContent-Transfer-Encoding: base64\r\n\r\nA\r\n--b\r\nContent-Type: a/b\r\n\r\ncut of");
    assert_eq!((m.subject(), m.from().is_some(), m.attachments().len()), ("x", true, 2));
    assert!(m.text().contains("no&base64!") || !m.text().is_empty());
    assert!(m.attachments()[0].bytes().unwrap_err().message().contains("attachment 1"));
    assert_eq!(m.attachments()[1].bytes().unwrap(), "cut of");
    for raw in ["", "\r\n", "\n\n\n", "x", ":", "\0\0", "From:", "Content-Type: multipart/mixed; boundary=\"\"\n\n--\n--", "Content-Type: multipart/mixed\n\n--", "Date: 99999999999999\nFrom: <<>>,\n\n"] {
        let m = read(raw);
        let _ = (m.date(), m.subject(), m.message_id(), m.is_automatic(), m.attachments().iter().filter(|f| f.bytes().is_ok()).count());
    }
}

/// Made to stop the handler: each has to be read in moments.
#[test]
fn hostile_emails_are_cut() {
    let many = format!("Content-Type: multipart/mixed; boundary=b\n\n{}", "--b\n\nx\n".repeat(500_000));
    let m = read(many);
    assert_eq!((m.problem(), m.text().len()), (Some("it has more than 200 parts"), 399));

    let mut deep = String::new();
    for i in 0..2000 {
        deep += &format!("Content-Type: multipart/mixed; boundary=b{i}x\n\n--b{i}x\n");
    }
    deep += &"y\n".repeat(1_000_000);
    assert_eq!(read(deep).problem(), Some("its parts are nested more than 10 deep"));

    assert_eq!(read("a: b\n".repeat(1_000_000)).problem(), Some("its headers are larger than 256 KiB"));
    for line in ["x", "(", "\"", "=?", "<", "a@b,", ";", " \t", "=?utf-8?Q?a?= ", "a;b=c;", "\\"] {
        let long = line.repeat(200_000 / line.len());
        for h in ["From", "To", "Date", "Content-Type", "Content-Disposition", "Authentication-Results", "Message-ID", ""] {
            let started = std::time::Instant::now();
            let m = Received::read(Arrived { results_by: Some("x".into()), ..arrived("x@y.z") }, format!("{h}: {long}\n{h}: {long}").into());
            let _ = (m.date(), m.message_id(), m.recipients().len());
            assert!(started.elapsed().as_secs() < 5, "{h}: {line}: {:?}", started.elapsed());
        }
    }
}

/// A real email with bytes changed, cut and repeated: nothing panics.
#[test]
fn changed_emails_never_panic() {
    let mut x = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x % n as u64) as usize
    };
    for _ in 0..20_000 {
        let mut raw = REAL.as_bytes().to_vec();
        for _ in 0..1 + next(8) {
            let at = next(raw.len());
            match next(4) {
                0 => raw[at] = next(256) as u8,
                1 => raw.truncate(at.max(1)),
                2 => raw[at] = b"\r\n:;=?\"<>@()-\\ \0"[next(16)],
                _ => {
                    let piece = raw[at..raw.len().min(at + 1 + next(60))].to_vec();
                    let to = next(raw.len());
                    raw.splice(to..to, piece);
                }
            }
        }
        let m = Received::read(Arrived { results_by: Some("mx".into()), ..arrived("a@b.c") }, raw.into());
        let _ = (m.date(), m.message_id(), m.is_automatic(), m.attachments().iter().filter(|f| f.bytes().is_ok()).count());
    }
}
