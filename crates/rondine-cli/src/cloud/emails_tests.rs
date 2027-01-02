//! The checks of `emails.rs`, against a name server and an Amazon SES that only exist here.

use super::*;
use serde_json::json;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, UdpSocket};
use std::sync::{Arc, Mutex};
use std::time::Instant;

const A: u8 = 1;
const MX: u8 = 15;
const TXT: u8 = 16;
const CNAME: u8 = 5;

// ------------------------------------------------------- a fake name server

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// It speaks for its zone.
    Fine,
    Silent,
    /// Like a network that answers every question itself: nothing exists.
    Interceptor,
    Refuses,
}

struct Zone {
    records: HashMap<(String, u8), Vec<Vec<u8>>>,
    mode: Mode,
    /// A zone that it says another server has, until it was asked once.
    refers: Option<String>,
    /// Whether it also says the address of that server.
    glue: bool,
    /// The questions, and whether they came over TCP.
    asked: Vec<(String, u8, bool)>,
}

fn labels(name: &str) -> Vec<u8> {
    name.split('.').flat_map(|l| std::iter::once(l.len() as u8).chain(l.bytes())).chain([0]).collect()
}

fn record(owner: &str, kind: u8, data: &[u8]) -> Vec<u8> {
    [&labels(owner)[..], &[0, kind, 0, 1, 0, 0, 0, 60], &(data.len() as u16).to_be_bytes(), data].concat()
}

impl Zone {
    fn answer(&mut self, msg: &[u8], tcp: bool) -> Option<Vec<u8>> {
        let (mut name, mut at) = (Vec::new(), 12);
        while msg[at] != 0 {
            let end = at + 1 + msg[at] as usize;
            name.push(String::from_utf8(msg[at + 1..end].to_vec()).unwrap());
            at = end;
        }
        let (name, kind) = (name.join("."), msg[at + 2]);
        self.asked.push((name.clone(), kind, tcp));
        let mut out = msg.to_vec();
        match self.mode {
            Mode::Silent => return None,
            Mode::Interceptor => {
                (out[2], out[3]) = (0x81, 0x83);
                return Some(out);
            }
            Mode::Refuses => {
                (out[2], out[3]) = (0x80, 5);
                return Some(out);
            }
            Mode::Fine => {}
        }
        if let Some(zone) = self.refers.take() {
            (out[2], out[9]) = (0x80, 1);
            let host = if self.glue { format!("ns.{zone}") } else { "ns.other.com".to_owned() };
            out.extend(record(&zone, 2, &labels(&host)));
            if self.glue {
                out[11] = 1;
                out.extend(record(&host, A, &[127, 0, 0, 1]));
            }
            return Some(out);
        }
        let wildcard = name.split_once('.').map(|(_, rest)| format!("*.{rest}")).unwrap_or_default();
        let find = |kind| self.records.get(&(name.clone(), kind)).or(self.records.get(&(wildcard.clone(), kind)));
        let (kind, found) = match find(CNAME) {
            Some(alias) => (CNAME, alias.clone()),
            None => (kind, find(kind).cloned().unwrap_or_default()),
        };
        (out[2], out[3], out[7]) = (0x84, if found.is_empty() { 3 } else { 0 }, found.len() as u8);
        for data in &found {
            out.extend(record(&name, kind, data));
        }
        if out.len() > 512 && !tcp {
            out.truncate(msg.len());
            (out[2], out[7]) = (0x86, 0);
        }
        Some(out)
    }
}

struct FakeDns {
    at: SocketAddr,
    zone: Arc<Mutex<Zone>>,
}

fn mx(priority: u8, host: &str) -> Vec<u8> {
    [&[0, priority], &labels(host)[..]].concat()
}

/// In strings of 255 bytes, which is the most that one can have.
fn txt(text: &str) -> Vec<u8> {
    text.as_bytes().chunks(255).flat_map(|c| std::iter::once(c.len() as u8).chain(c.iter().copied())).collect()
}

impl FakeDns {
    fn new(records: &[(&str, u8, Vec<u8>)]) -> Self {
        let mut map: HashMap<_, Vec<_>> = HashMap::new();
        for (name, kind, data) in records {
            map.entry(((*name).to_owned(), *kind)).or_default().push(data.clone());
        }
        let zone = Arc::new(Mutex::new(Zone { records: map, mode: Mode::Fine, refers: None, glue: true, asked: Vec::new() }));
        // the same port for both
        let (tcp, udp) = (0..50)
            .find_map(|_| {
                let tcp = TcpListener::bind("127.0.0.1:0").ok()?;
                let udp = UdpSocket::bind(tcp.local_addr().ok()?).ok()?;
                Some((tcp, udp))
            })
            .unwrap();
        let at = tcp.local_addr().unwrap();
        let shared = zone.clone();
        std::thread::spawn(move || {
            let mut buf = [0; 600];
            while let Ok((n, from)) = udp.recv_from(&mut buf) {
                if let Some(answer) = shared.lock().unwrap().answer(&buf[..n], false) {
                    let _ = udp.send_to(&answer, from);
                }
            }
        });
        let shared = zone.clone();
        std::thread::spawn(move || {
            for mut s in tcp.incoming().flatten() {
                let mut length = [0; 2];
                s.read_exact(&mut length).unwrap();
                let mut msg = vec![0; u16::from_be_bytes(length) as usize];
                s.read_exact(&mut msg).unwrap();
                let answer = shared.lock().unwrap().answer(&msg, true).unwrap();
                let _ = s.write_all(&[&(answer.len() as u16).to_be_bytes()[..], &answer].concat());
            }
        });
        FakeDns { at, zone }
    }

    /// Like `new`, without the records at `name`, or only those of one type.
    fn without(records: &[(&str, u8, Vec<u8>)], name: &str, kind: u8) -> Self {
        Self::new(&records.iter().filter(|(n, k, _)| (*n, *k) != (name, kind)).cloned().collect::<Vec<_>>())
    }

    fn mode(self, mode: Mode) -> Self {
        self.zone.lock().unwrap().mode = mode;
        self
    }

    fn client(&self) -> Dns {
        Dns::starting_at("acme.com", vec![self.at], LIMIT)
    }
}

// ------------------------------------------------------------ a fake SES

struct FakeSes {
    clients: Clients,
    /// How many of the next requests get a 429.
    busy: Arc<Mutex<usize>>,
    asked: Arc<Mutex<Vec<String>>>,
}

/// Answers by path; what isn't there is a 404.
fn fake_ses(answers: &[(&str, u16, Value)]) -> FakeSes {
    let answers: HashMap<String, (u16, String)> = answers.iter().map(|(p, s, v)| (format!("/v2/email/{p}"), (*s, v.to_string()))).collect();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(Mutex::new(Vec::new()));
    let log = asked.clone();
    let busy = Arc::new(Mutex::new(0));
    let refuse = busy.clone();
    std::thread::spawn(move || {
        for mut s in listener.incoming().flatten() {
            let (mut head, mut buf) = (Vec::new(), [0; 4096]);
            while !head.ends_with(b"\r\n\r\n") {
                match s.read(&mut buf) {
                    Ok(n) if n > 0 => head.extend(&buf[..n]),
                    _ => break,
                }
            }
            let head = String::from_utf8(head).unwrap();
            let mut first = head.split(' ');
            let (method, path) = (first.next().unwrap_or_default().to_owned(), first.next().unwrap_or_default().to_owned());
            assert!(head.to_ascii_lowercase().contains("/eu-west-1/ses/aws4_request"), "{head}");
            log.lock().unwrap().push(format!("{method} {path}"));
            let (mut status, body) = answers.get(&path).cloned().unwrap_or((404, "{}".into()));
            let mut left = refuse.lock().unwrap();
            if *left > 0 {
                (*left, status) = (*left - 1, 429);
            }
            drop(left);
            let error = match status {
                429 => "X-Amzn-ErrorType: TooManyRequestsException\r\n",
                404 => "X-Amzn-ErrorType: NotFoundException:http://internal.amazon.com/\r\n",
                403 => "X-Amzn-ErrorType: AccessDeniedException\r\n",
                _ => "",
            };
            let _ = s.write_all(format!("HTTP/1.1 {status} X\r\n{error}Content-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes());
        }
    });
    let key = aws_credential_types::Credentials::new("AKID", "SECRET", None, None, "test");
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("eu-west-1"))
        .credentials_provider(aws_credential_types::provider::SharedCredentialsProvider::new(key))
        .endpoint_url(endpoint)
        .build();
    FakeSes { clients: Clients::new(&sdk, true), busy, asked }
}

fn account(production: bool) -> Value {
    json!({ "ProductionAccessEnabled": production, "SendingEnabled": true, "EnforcementStatus": "HEALTHY" })
}

fn identity(verified: bool, status: &str) -> Value {
    let dkim = json!({ "SigningEnabled": true, "Status": status, "SigningAttributesOrigin": "AWS_SES", "Tokens": ["aaa", "bbb", "ccc"], "SigningHostedZone": "dkim.amazonses.com" });
    json!({ "IdentityType": "DOMAIN", "VerifiedForSendingStatus": verified, "DkimAttributes": dkim })
}

// --------------------------------------------------------------- the checks

const KEY: &str = "v=DKIM1; h=sha256; k=rsa; p=MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A";

fn cloudflare_records() -> Vec<(&'static str, u8, Vec<u8>)> {
    vec![
        ("cf-bounce.acme.com", MX, mx(10, "route1.mx.cloudflare.net")),
        ("cf-bounce.acme.com", MX, mx(20, "route2.mx.cloudflare.net")),
        ("cf-bounce.acme.com", MX, mx(30, "Route3.mx.cloudflare.net")),
        ("cf-bounce.acme.com", TXT, txt("v=spf1 include:_spf.mx.cloudflare.net ~all")),
        ("cf-bounce._domainkey.acme.com", TXT, txt(KEY)),
        ("_dmarc.acme.com", TXT, txt("v=DMARC1; p=reject;")),
    ]
}

fn ses_records() -> Vec<(&'static str, u8, Vec<u8>)> {
    vec![
        ("aaa._domainkey.acme.com", CNAME, labels("aaa.dkim.amazonses.com")),
        ("bbb._domainkey.acme.com", CNAME, labels("bbb.dkim.amazonses.com")),
        ("ccc._domainkey.acme.com", CNAME, labels("ccc.dkim.amazonses.com")),
        ("_dmarc.acme.com", TXT, txt("v=DMARC1;p=none;rua=mailto:dmarc@acme.com")),
    ]
}

/// What `preview` prints for Cloudflare, without the lines about what nobody can see.
async fn by_cloudflare(domain: &str, dns: &Dns) -> String {
    let all = BTreeMap::from([(domain.to_owned(), Sending { cloudflare: true, ..Default::default() })]);
    let lines = report(&all, &BTreeMap::new(), dns).await;
    let unseen = lines.iter().position(|l| l.contains("can't see whether")).unwrap();
    assert!(lines.len() == unseen + 2 && lines[unseen + 1].contains("Workers Paid"), "{lines:?}");
    lines[..unseen].join("\n")
}

async fn by_ses(domain: &str, ses: &FakeSes, dns: &Dns) -> String {
    let one = Ses { at: ("1".into(), "eu-west-1".into()), clients: &ses.clients, addresses: BTreeSet::from([format!("orders@{domain}")]) };
    let all = BTreeMap::from([(domain.to_owned(), Sending { ses: vec![one], ..Default::default() })]);
    report(&all, &BTreeMap::new(), dns).await.join("\n")
}

#[tokio::test]
async fn says_nothing_if_all_is_there() {
    let dns = FakeDns::new(&cloudflare_records());
    assert_eq!(by_cloudflare("acme.com", &dns.client()).await, "");
    let (dns, ses) = (FakeDns::new(&ses_records()), fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, identity(true, "SUCCESS"))]));
    assert_eq!(by_ses("acme.com", &ses, &dns.client()).await, "");
    let mut asked = ses.asked.lock().unwrap().clone();
    asked.sort();
    assert_eq!(asked, ["GET /v2/email/account", "GET /v2/email/identities/acme.com", "GET /v2/email/identities/orders%40acme.com"]);
}

#[tokio::test]
async fn shows_what_cloudflare_adds_to_a_new_domain() {
    let dns = FakeDns::new(&[]);
    let got = by_cloudflare("acme.com", &dns.client()).await;
    let want = "
emails from acme.com:
  ! in Cloudflare, onboard the domain `acme.com` under Email Service > Email Sending. It has to use Cloudflare's DNS. It then adds the records below itself
  ! before that, add the DMARC record below if other services send emails from acme.com too: without one, Cloudflare adds `p=reject`, and theirs can be refused
  dns records for emails from acme.com:
    MX   cf-bounce.acme.com             route1.mx.cloudflare.net                    takes returned emails           add it
    MX   cf-bounce.acme.com             route2.mx.cloudflare.net                    takes returned emails           add it
    MX   cf-bounce.acme.com             route3.mx.cloudflare.net                    takes returned emails           add it
    TXT  cf-bounce.acme.com             v=spf1 include:_spf.mx.cloudflare.net ~all  says who may send               add it
    TXT  cf-bounce._domainkey.acme.com  (under Email Sending > Settings)            proves who sent an email        add it
    TXT  _dmarc.acme.com                v=DMARC1; p=none;                           what to do with forged emails   recommended: add it";
    assert_eq!(got, want);
}

#[tokio::test]
async fn shows_each_missing_record_of_cloudflare() {
    for (name, kind, rows) in [("cf-bounce.acme.com", MX, 3), ("cf-bounce.acme.com", TXT, 1), ("cf-bounce._domainkey.acme.com", TXT, 1), ("_dmarc.acme.com", TXT, 1)] {
        let dns = FakeDns::without(&cloudflare_records(), name, kind);
        let got = by_cloudflare("acme.com", &dns.client()).await;
        assert!(got.matches("add it").count() == rows && got.contains(name) && !got.contains("onboard") && !got.contains("could not"), "{got}");
        assert_eq!(got.contains("  ! "), name != "_dmarc.acme.com", "{got}");
    }
}

#[tokio::test]
async fn sees_wrong_values() {
    let (bounce, key) = ("cf-bounce.acme.com", "cf-bounce._domainkey.acme.com");
    let good = txt("v=spf1 include:_spf.mx.cloudflare.net ~all");
    let cases: Vec<(&str, u8, Vec<Vec<u8>>, &str)> = vec![
        (bounce, MX, vec![mx(5, "mail.other.com")], "the name has MX 5 mail.other.com; change it yourself"),
        (bounce, TXT, vec![txt("v=spf1 include:other.com -all")], "the name has TXT v=spf1 include:other.com -all; change"),
        // nothing after `all` counts
        (bounce, TXT, vec![txt("v=spf1 ~all include:_spf.mx.cloudflare.net")], "the name has TXT v=spf1 ~all"),
        (bounce, TXT, vec![good.clone(), txt("v=spf1 -all")], "the name has 2 SPF records, and only one may be there"),
        (bounce, TXT, vec![txt("something else")], "add it"),
        (key, TXT, vec![txt("v=DKIM1; p=")], "the name has a key that was withdrawn"),
        (key, TXT, vec![txt("v=spf1 -all")], "add it"),
        ("_dmarc.acme.com", TXT, vec![txt("v=DMARC1; p=none"), txt("v=DMARC1; p=reject")], "the name has 2 DMARC records"),
        ("_dmarc.acme.com", TXT, vec![txt("v=DMARC1; p=\x1b[31mno\n")], "the name has TXT v=DMARC1; p=?[31mno?"),
        ("_dmarc.acme.com", TXT, vec![txt("v=spf1 -all")], "recommended: add it"),
    ];
    for (name, kind, values, want) in cases {
        let dns = FakeDns::without(&cloudflare_records(), name, kind);
        dns.zone.lock().unwrap().records.insert((name.to_owned(), kind), values);
        let got = by_cloudflare("acme.com", &dns.client()).await;
        assert!(got.contains(want) && !got.contains("onboard"), "{want}: {got}");
        assert!(got.chars().all(|c| c == '\n' || !c.is_control()), "{got:?}");
    }
    // other texts at the name don't matter
    let mut more = cloudflare_records();
    more.push((bounce, TXT, txt("google-site-verification=abc")));
    assert_eq!(by_cloudflare("acme.com", &FakeDns::new(&more).client()).await, "");
}

#[tokio::test]
async fn a_wildcard_is_not_an_answer() {
    let wild = [("*.acme.com", TXT, txt("v=spf1 -all")), ("*.acme.com", MX, mx(1, "mail.acme.com")), ("*._domainkey.acme.com", CNAME, labels("www.acme.com"))];
    let dns = FakeDns::new(&wild);
    let got = by_cloudflare("acme.com", &dns.client()).await;
    assert!(got.contains("onboard") && got.contains("TXT v=spf1 -all") && got.matches("MX 1 mail.acme.com").count() == 3 && got.contains("recommended"), "{got}");
    let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, identity(false, "PENDING"))]);
    let got = by_ses("acme.com", &ses, &dns.client()).await;
    assert_eq!(got.matches("the name has CNAME www.acme.com").count(), 3, "{got}");
}

#[tokio::test]
async fn reads_a_long_answer_over_tcp() {
    let key = format!("v=DKIM1; k=rsa; p={}", "A".repeat(700));
    let mut records = cloudflare_records();
    records[4].2 = txt(&key);
    let dns = FakeDns::new(&records);
    assert_eq!(by_cloudflare("acme.com", &dns.client()).await, "");
    assert!(dns.zone.lock().unwrap().asked.contains(&("cf-bounce._domainkey.acme.com".into(), TXT, true)));
    // one that is far too long is not "missing"
    records[4].2 = txt(&"A".repeat(20_000));
    let got = by_cloudflare("acme.com", &FakeDns::new(&records).client()).await;
    assert!(got.contains("? could not check") && !got.contains("add it"), "{got}");
}

#[tokio::test]
async fn a_parent_domain_counts() {
    // the policy of the parent covers its subdomains, and so does its identity
    let dns = FakeDns::new(&ses_records());
    let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, identity(true, "SUCCESS"))]);
    assert_eq!(by_ses("shop.acme.com", &ses, &dns.client()).await, "");
    // a closer one that isn't verified changes nothing: SES uses the settings of the parent
    let mut parent = identity(true, "SUCCESS");
    parent["MailFromAttributes"] = json!({ "MailFromDomain": "bounce.acme.com", "MailFromDomainStatus": "PENDING" });
    let closer = |verified| ("identities/shop.acme.com", 200, identity(verified, "PENDING"));
    let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, parent.clone()), closer(false)]);
    let got = by_ses("shop.acme.com", &ses, &dns.client()).await;
    assert!(!got.contains("_domainkey") && got.contains("10 feedback-smtp.eu-west-1.amazonses.com"), "{got}");
    // a verified one does, and the parent isn't even asked for
    let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, parent), closer(true)]);
    let got = by_ses("shop.acme.com", &ses, &dns.client()).await;
    assert!(got.contains("aaa._domainkey.shop.acme.com") && !got.contains("feedback-smtp"), "{got}");
    assert!(!ses.asked.lock().unwrap().contains(&"GET /v2/email/identities/acme.com".to_owned()));
    // without a verified one, the closest shows what to add
    let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, identity(false, "PENDING")), closer(false)]);
    let got = by_ses("shop.acme.com", &ses, &dns.client()).await;
    assert!(got.contains("`shop.acme.com` is not verified") && !got.contains("_domainkey.acme.com"), "{got}");
    // Cloudflare's records are for the sender's domain itself
    let got = by_cloudflare("shop.acme.com", &FakeDns::new(&cloudflare_records()).client()).await;
    assert!(got.contains("cf-bounce._domainkey.shop.acme.com") && !got.contains("_dmarc"), "{got}");
}

#[tokio::test]
async fn shows_what_amazon_ses_needs() {
    let fine = ("account", 200, account(true));
    let pending = ("identities/acme.com", 200, identity(false, "PENDING"));
    let all = FakeDns::new(&ses_records());

    let got = by_ses("acme.com", &fake_ses(&[fine.clone(), pending.clone()]), &FakeDns::without(&ses_records(), "bbb._domainkey.acme.com", CNAME).client()).await;
    let want = "
emails from acme.com:
  ! in Amazon SES in eu-west-1, the domain `acme.com` is not verified until the DKIM records below are right
  dns records for emails from acme.com:
    CNAME  bbb._domainkey.acme.com  bbb.dkim.amazonses.com  proves who sent an email        add it";
    assert_eq!(got, want);

    let got = by_ses("acme.com", &fake_ses(std::slice::from_ref(&fine)), &all.client()).await;
    assert!(got.contains("add the domain `acme.com` or its parent as an identity") && !got.contains("could not"), "{got}");
    let got = by_ses("acme.com", &fake_ses(&[fine.clone(), ("identities/orders%40acme.com", 200, json!({ "VerifiedForSendingStatus": true }))]), &all.client()).await;
    assert!(got.contains("only the sender's address is verified"), "{got}");
    let got = by_ses("acme.com", &fake_ses(&[fine.clone(), pending.clone()]), &all.client()).await;
    assert!(got.contains("72 hours") && !got.contains("CNAME"), "{got}");
    let got = by_ses("acme.com", &fake_ses(&[fine.clone(), ("identities/acme.com", 200, identity(false, "FAILED"))]), &all.client()).await;
    assert!(got.contains("start the DKIM verification of `acme.com` again"), "{got}");
    let got = by_ses("acme.com", &fake_ses(&[("account", 200, account(false)), ("identities/acme.com", 200, identity(true, "SUCCESS"))]), &all.client()).await;
    assert!(got.contains("request production access") && got.lines().count() == 3, "{got}");

    // the Region's own host for the keys
    let mut other = identity(true, "SUCCESS");
    other["DkimAttributes"]["SigningHostedZone"] = json!("dkim.eu-south-1.amazonses.com");
    let got = by_ses("acme.com", &fake_ses(&[fine.clone(), ("identities/acme.com", 200, other)]), &all.client()).await;
    assert!(got.contains("aaa.dkim.eu-south-1.amazonses.com") && got.contains("the name has CNAME aaa.dkim.amazonses.com; change"), "{got}");
}

#[tokio::test]
async fn reads_an_own_key_from_a_text_record() {
    let mut own = identity(true, "SUCCESS");
    own["DkimAttributes"] = json!({ "SigningEnabled": true, "Status": "SUCCESS", "SigningAttributesOrigin": "EXTERNAL", "Tokens": ["mine"] });
    let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, own)]);
    let mut records = ses_records();
    let got = by_ses("acme.com", &ses, &FakeDns::new(&records).client()).await;
    assert!(got.contains("TXT  mine._domainkey.acme.com") && got.contains("your own key"), "{got}");
    // also behind an alias
    records.extend([("mine._domainkey.acme.com", CNAME, labels("key.acme.com")), ("key.acme.com", TXT, txt("p=MIIB"))]);
    assert_eq!(by_ses("acme.com", &ses, &FakeDns::new(&records).client()).await, "");
}

#[tokio::test]
async fn spf_only_matters_for_a_custom_mail_from_domain() {
    let mut custom = identity(true, "SUCCESS");
    custom["MailFromAttributes"] = json!({ "MailFromDomain": "bounce.acme.com", "MailFromDomainStatus": "SUCCESS", "BehaviorOnMxFailure": "USE_DEFAULT_VALUE" });
    let with = |status: &str| {
        let mut id = custom.clone();
        id["MailFromAttributes"]["MailFromDomainStatus"] = json!(status);
        fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, id)])
    };
    let ses = with("SUCCESS");
    let mut records = ses_records();
    let got = by_ses("acme.com", &ses, &FakeDns::new(&records).client()).await;
    assert!(got.contains("10 feedback-smtp.eu-west-1.amazonses.com") && got.contains("v=spf1 include:amazonses.com ~all") && got.matches("add it").count() == 2, "{got}");
    records.extend([("bounce.acme.com", MX, mx(10, "feedback-smtp.eu-west-1.amazonses.com")), ("bounce.acme.com", TXT, txt("v=spf1 include:amazonses.com ~all"))]);
    assert_eq!(by_ses("acme.com", &ses, &FakeDns::new(&records).client()).await, "");
    // right records are not enough if SES doesn't use the domain
    let got = by_ses("acme.com", &with("FAILED"), &FakeDns::new(&records).client()).await;
    assert!(got.contains("set the MAIL FROM domain `bounce.acme.com` again") && !got.contains("add it"), "{got}");
    let got = by_ses("acme.com", &with("PENDING"), &FakeDns::new(&records).client()).await;
    assert!(got.contains("isn't in use yet") && got.contains("72 hours"), "{got}");
    records.push(("bounce.acme.com", MX, mx(20, "mail.acme.com")));
    let got = by_ses("acme.com", &ses, &FakeDns::new(&records).client()).await;
    assert!(got.contains("several MX records"), "{got}");
}

#[tokio::test]
async fn without_an_answer_it_says_why_and_what_to_do() {
    for (mode, why) in [(Mode::Silent, "don't answer"), (Mode::Interceptor, "something in this network answers in place of"), (Mode::Refuses, "answer with error 5")] {
        let dns = FakeDns::new(&cloudflare_records()).mode(mode);
        let start = Instant::now();
        let got = by_cloudflare("acme.com", &dns.client()).await;
        assert!(start.elapsed() < LIMIT, "{:?}", start.elapsed());
        assert!(got.contains("? could not check Cloudflare's DNS records of acme.com: ") && got.contains(why) && got.contains("onboard the domain `acme.com`"), "{got}");
        assert!(got.contains("could not check the DMARC record") && !got.contains("add it") && !got.contains("exist"), "{got}");
        // what SES says is still worth something
        let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, identity(true, "SUCCESS"))]);
        let got = by_ses("acme.com", &ses, &dns.client()).await;
        assert!(got.contains(why) && got.contains("Amazon SES says that it found them") && !got.contains("verify the domain"), "{got}");
    }
}

#[tokio::test]
async fn the_time_limit_is_for_everything() {
    let dns = FakeDns::new(&[]).mode(Mode::Silent);
    let start = Instant::now();
    let got = by_cloudflare("acme.com", &Dns::starting_at("acme.com", vec![dns.at; 3], Duration::from_millis(300))).await;
    assert!(got.contains("took too long") && start.elapsed() < Duration::from_secs(2), "{got}");
}

#[tokio::test]
async fn without_permission_it_says_which_one() {
    let dns = FakeDns::new(&ses_records());
    let no = |path| (path, 403, json!({ "Message": "User: arn:aws:iam::1:user/ada is not authorized" }));
    let ses = fake_ses(&[no("account"), no("identities/acme.com"), no("identities/orders%40acme.com")]);
    let got = by_ses("acme.com", &ses, &dns.client()).await;
    let want = "
Amazon SES in eu-west-1 (account 1):
  ? could not check whether it is still in the sandbox: this sign-in lacks the permission `ses:GetAccount`
    a person does this once: in Amazon SES in eu-west-1, request production access: until then it only delivers to verified addresses, 200 emails a day

emails from acme.com:
  ? could not check the domain acme.com in Amazon SES in eu-west-1: this sign-in lacks the permission `ses:GetEmailIdentity`
    a person does this once: in Amazon SES in eu-west-1, verify the domain `acme.com` or its parent, by creating the CNAME records it shows";
    assert_eq!(got, want);
    // only one of the two
    let ses = fake_ses(&[no("account"), ("identities/acme.com", 200, identity(true, "SUCCESS"))]);
    let got = by_ses("acme.com", &ses, &dns.client()).await;
    assert!(got.contains("the sandbox") && !got.contains("GetEmailIdentity"), "{got}");
    let ses = fake_ses(&[("account", 500, json!({})), ("identities/acme.com", 200, identity(true, "SUCCESS"))]);
    let got = by_ses("acme.com", &ses, &dns.client()).await;
    assert!(got.contains("`ses:GetAccount` failed with 500"), "{got}");
}

#[tokio::test]
async fn finds_the_servers_of_a_zone() {
    let dns = FakeDns::new(&cloudflare_records());
    dns.zone.lock().unwrap().refers = Some("acme.com".into());
    assert_eq!(by_cloudflare("acme.com", &Dns::starting_at("com", vec![dns.at], LIMIT)).await, "");
    // its server has a name in another zone, and nobody sent the address
    let mut records = cloudflare_records();
    records.push(("ns.other.com", A, vec![127, 0, 0, 1]));
    let dns = FakeDns::new(&records);
    (dns.zone.lock().unwrap().refers, dns.zone.lock().unwrap().glue) = (Some("acme.com".into()), false);
    assert_eq!(by_cloudflare("acme.com", &Dns::starting_at("com", vec![dns.at], LIMIT)).await, "");
    assert!(dns.zone.lock().unwrap().asked.contains(&("ns.other.com".into(), A, false)));
    // nobody has this one, as far as anybody can tell
    let got = by_cloudflare("acme.co.za", &Dns::starting_at("co.za", vec![FakeDns::new(&[]).at], LIMIT)).await;
    assert!(got.contains("  ! `acme.co.za` doesn't exist in the public DNS yet. If nobody has `co.za` but its registry"), "{got}");
    // nobody has this one
    let got = by_cloudflare("acme.com", &Dns::starting_at("com", vec![FakeDns::new(&[]).at], LIMIT)).await;
    assert!(got.contains("the domain `acme.com` doesn't exist") && got.lines().count() == 3, "{got}");
}

#[tokio::test]
async fn every_domain_and_provider_once() {
    let manifest = json!({ "emails": [{ "var": "EMAIL_RECEIPTS" }, { "var": "EMAIL_ALERTS" }] });
    let t = |name: &str, provider: &str| json!({ "name": name, "provider": provider });
    let all = [t("a", "aws"), t("b", "aws"), t("c", "aws"), t("edge", "cloudflare"), t("gcp", "gcp"), t("azure", "azure")];
    let json = json!({
        "vars": { "EMAIL_RECEIPTS": "Acme <orders@acme.com>", "EMAIL_ALERTS": "alerts@Acme.com" },
        "extension_vars": { "gcp": { "EMAIL_ALERTS": "local" } },
    });
    let env = Env { name: "prod".into(), production: true, targets: all.iter().collect(), leader: None, json: &json, local: false, root: Default::default() };
    let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, identity(true, "SUCCESS"))]);
    let accounts = ["1", "1", "2", "x", "x", "x"];
    let app = |manifest| {
        let targets = all.iter().zip(accounts).map(|(t, account)| Target { t, account, aws: (t["provider"] == "aws").then_some((&ses.clients, "eu-west-1")) });
        App { manifest, env: &env, targets: targets.collect() }
    };
    // a second app that sends the same way changes nothing
    let found = sendings(&[app(&manifest), app(&manifest)]);
    let s = &found["acme.com"];
    assert!(found.len() == 1 && s.cloudflare && s.token && s.ses.len() == 2);
    assert_eq!(s.ses[0].addresses.len(), 2);

    let dns = FakeDns::new(&[]);
    let lines = report(&found, &BTreeMap::new(), &dns.client()).await;
    // the two accounts have the same keys here
    assert_eq!(lines.iter().filter(|l| l.contains("CNAME") && l.contains("aaa._domainkey")).count(), 1, "{lines:?}");
    assert!(lines.last().unwrap().contains("API token"), "{lines:?}");
    let mut asked = dns.zone.lock().unwrap().asked.clone();
    asked.retain(|(name, ..)| name.starts_with("cf-bounce") || name.starts_with("_dmarc"));
    assert_eq!(asked.len(), 4, "{asked:?}");
    // each of the two accounts: itself, the domain and two addresses
    assert_eq!(ses.asked.lock().unwrap().len(), 8);
    assert!(sendings(&[app(&json!({ "emails": [] })), app(&json!({}))]).is_empty());
    assert!(report(&BTreeMap::new(), &BTreeMap::new(), &dns.client()).await.is_empty());
}

#[tokio::test]
async fn amazon_ses_is_asked_again_if_it_is_busy() {
    let dns = FakeDns::new(&ses_records());
    let ses = fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, identity(true, "SUCCESS"))]);
    *ses.busy.lock().unwrap() = 2;
    assert_eq!(by_ses("acme.com", &ses, &dns.client()).await, "");
    assert_eq!(ses.asked.lock().unwrap().len(), 5);
    // never in time: nothing is known, and nothing is called missing
    *ses.busy.lock().unwrap() = usize::MAX;
    let start = Instant::now();
    let got = by_ses("acme.com", &ses, &dns.client()).await;
    assert!(start.elapsed() < LIMIT && got.matches("only takes one request per second").count() == 2 && !got.contains("  ! "), "{got}");
}

#[tokio::test]
async fn two_domains_share_what_amazon_ses_said() {
    let dns = FakeDns::new(&ses_records());
    let ses = fake_ses(&[("account", 200, account(false)), ("identities/acme.com", 200, identity(true, "SUCCESS"))]);
    let of = |domain: &str| {
        let one = Ses { at: ("1".into(), "eu-west-1".into()), clients: &ses.clients, addresses: BTreeSet::from([format!("orders@{domain}")]) };
        (domain.to_owned(), Sending { ses: vec![one], ..Default::default() })
    };
    let got = report(&BTreeMap::from([of("a.acme.com"), of("b.acme.com")]), &BTreeMap::new(), &dns.client()).await.join("\n");
    assert!(got.matches("request production access").count() == 1 && !got.contains("emails from"), "{got}");
    let asked = ses.asked.lock().unwrap();
    for path in ["account", "identities/acme.com"] {
        assert_eq!(asked.iter().filter(|a| **a == format!("GET /v2/email/{path}")).count(), 1, "{asked:?}");
    }
}

#[tokio::test]
async fn a_failed_question_is_never_an_answer() {
    let dns = FakeDns::new(&ses_records());
    let fine = ("account", 200, account(true));
    let parent = ("identities/acme.com", 200, identity(true, "SUCCESS"));
    // the closer one could have other settings than the parent
    let ses = fake_ses(&[fine.clone(), parent.clone(), ("identities/shop.acme.com", 500, json!({}))]);
    let got = by_ses("shop.acme.com", &ses, &dns.client()).await;
    assert!(got.contains("? could not check the domain shop.acme.com in Amazon SES in eu-west-1: `ses:GetEmailIdentity` failed with 500") && !got.contains("  ! "), "{got}");
    // perhaps the address is verified, so the domain may not be needed
    let ses = fake_ses(&[fine.clone(), ("identities/orders%40acme.com", 500, json!({}))]);
    let got = by_ses("acme.com", &ses, &dns.client()).await;
    assert!(got.contains("? could not check the sender's address") && !got.contains("  ! "), "{got}");
    let ses = fake_ses(&[fine, parent, ("identities/orders%40acme.com", 500, json!({}))]);
    let got = by_ses("acme.com", &ses, &dns.client()).await;
    assert!(got.contains("? could not check the sender's address") && got.lines().count() == 3, "{got}");
}

#[tokio::test]
async fn says_if_an_address_may_not_be_signed() {
    let mut address = json!({ "IdentityType": "EMAIL_ADDRESS", "VerifiedForSendingStatus": true, "DkimAttributes": { "SigningEnabled": false } });
    let dns = FakeDns::new(&ses_records());
    let ses = |a: &Value| fake_ses(&[("account", 200, account(true)), ("identities/acme.com", 200, identity(true, "SUCCESS")), ("identities/orders%40acme.com", 200, a.clone())]);
    let got = by_ses("acme.com", &ses(&address), &dns.client()).await;
    assert!(got.contains("? could not check whether emails from the sender's address at acme.com are signed") && !got.contains("orders@"), "{got}");
    address["DkimAttributes"]["SigningEnabled"] = json!(true);
    assert_eq!(by_ses("acme.com", &ses(&address), &dns.client()).await, "");
}

/// What `preview` prints about a domain with a mailbox.
async fn to_ses(domain: &str, region: &str, ses: &FakeSes, dns: &Dns) -> String {
    let all = BTreeMap::from([(domain.to_owned(), Receiving { ses: vec![(("1".into(), region.into()), &ses.clients)], cloudflare: false })]);
    report(&BTreeMap::new(), &all, dns).await.join("\n")
}

async fn to_cloudflare(domain: &str, dns: &Dns) -> String {
    let all = BTreeMap::from([(domain.to_owned(), Receiving { ses: vec![], cloudflare: true })]);
    report(&BTreeMap::new(), &all, dns).await.join("\n")
}

#[tokio::test]
async fn emails_reach_the_right_servers() {
    let routes: Vec<_> = (1..4).map(|n| ("in.acme.com", MX, mx(n * 10, &format!("route{n}.mx.cloudflare.net")))).collect();
    assert_eq!(to_cloudflare("in.acme.com", &FakeDns::new(&routes).client()).await, "");
    let got = to_cloudflare("in.acme.com", &FakeDns::new(&[]).client()).await;
    assert!(got.starts_with("\nemails to in.acme.com:") && got.contains("turn on Email Routing") && got.matches("add it").count() == 3, "{got}");
    // where people get their emails today
    let theirs = FakeDns::new(&[("acme.com", MX, mx(1, "smtp.google.com"))]);
    let got = to_cloudflare("acme.com", &theirs.client()).await;
    assert!(got.contains("better use a domain of its own for the app, such as `in.acme.com`") && got.contains("the name has MX 1 smtp.google.com") && !got.contains("turn on"), "{got}");
    // not known is not missing
    let got = to_cloudflare("in.acme.com", &FakeDns::new(&routes).mode(Mode::Silent).client()).await;
    assert!(got.contains("? could not check the MX records of in.acme.com") && !got.contains("add it"), "{got}");

    let ses = fake_ses(&[("identities/acme.com", 200, identity(true, "SUCCESS"))]);
    let dns = FakeDns::new(&[("in.acme.com", MX, mx(10, "inbound-smtp.eu-west-1.amazonaws.com"))]);
    assert_eq!(to_ses("in.acme.com", "eu-west-1", &ses, &dns.client()).await, "");
    assert!(!ses.asked.lock().unwrap().iter().any(|a| a.contains("account")), "receiving works in the sandbox too");
    let got = to_ses("in.acme.com", "eu-west-1", &fake_ses(&[("identities/acme.com", 200, identity(false, "PENDING"))]), &FakeDns::new(&[]).client()).await;
    assert!(got.contains("`acme.com` is not verified yet") && got.contains("10 inbound-smtp.eu-west-1.amazonaws.com") && got.contains("add it"), "{got}");
    let got = to_ses("in.acme.com", "eu-west-9", &fake_ses(&[]), &dns.client()).await;
    assert!(got.contains("isn't known to receive emails in eu-west-9") && got.contains("as an identity"), "{got}");
}
