use super::*;
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

/// The receipt rules of an account, as SES keeps them.
#[derive(Default)]
struct Ses {
    sets: Vec<(String, Vec<Rule>)>,
    active: Option<String>,
    changes: Vec<String>,
    /// So often the function's permission doesn't work yet.
    not_yet: u32,
}

#[derive(Clone, Default, Debug, PartialEq)]
struct Rule {
    name: String,
    enabled: bool,
    recipients: Vec<String>,
    bucket: String,
    function: String,
}

impl Rule {
    fn xml(&self) -> String {
        let to: String = self.recipients.iter().map(|r| format!("<member>{r}</member>")).collect();
        format!(
            "<member><Name>{}</Name><Enabled>{}</Enabled><ScanEnabled>true</ScanEnabled><TlsPolicy>Optional</TlsPolicy><Recipients>{to}</Recipients><Actions>\
             <member><S3Action><BucketName>{}</BucketName><ObjectKeyPrefix>ses/</ObjectKeyPrefix></S3Action></member>\
             <member><LambdaAction><FunctionArn>{}</FunctionArn><InvocationType>Event</InvocationType></LambdaAction></member></Actions></member>",
            self.name, self.enabled, self.bucket, self.function
        )
    }
    fn of(form: &[(String, String)]) -> Rule {
        let get = |k: &str| form.iter().find(|(n, _)| n == &format!("Rule.{k}")).map(|(_, v)| v.clone()).unwrap_or_default();
        assert_eq!((get("Actions.member.1.S3Action.ObjectKeyPrefix"), get("Actions.member.2.LambdaAction.InvocationType")), ("ses/".into(), "Event".into()));
        assert_eq!((get("ScanEnabled"), get("TlsPolicy")), ("true".into(), "Optional".into()));
        let recipients = form.iter().filter(|(k, _)| k.starts_with("Rule.Recipients.member.")).map(|(_, v)| v.clone()).collect();
        Rule { name: get("Name"), enabled: get("Enabled") == "true", recipients, bucket: get("Actions.member.1.S3Action.BucketName"), function: get("Actions.member.2.LambdaAction.FunctionArn") }
    }
}

impl Ses {
    fn rules(&mut self, set: &str) -> &mut Vec<Rule> {
        &mut self.sets.iter_mut().find(|(n, _)| n == set).expect("the set exists").1
    }
    fn answer(&mut self, form: &[(String, String)]) -> (u16, String) {
        let get = |k: &str| form.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()).unwrap_or_default();
        let (action, set) = (get("Action"), get("RuleSetName"));
        if !action.starts_with("Describe") {
            self.changes.push(action.clone());
        }
        let described = |name: &str, rules: &[Rule]| format!("<Metadata><Name>{name}</Name></Metadata><Rules>{}</Rules>", rules.iter().map(Rule::xml).collect::<String>());
        let error = |code: &str| (400, format!("<ErrorResponse><Error><Type>Sender</Type><Code>{code}</Code><Message>no</Message></Error></ErrorResponse>"));
        let result = match action.as_str() {
            "DescribeActiveReceiptRuleSet" => match self.active.clone() {
                Some(name) => described(&name, self.rules(&name)),
                None => String::new(),
            },
            "DescribeReceiptRuleSet" => described(&set, self.rules(&set)),
            "CreateReceiptRuleSet" if self.sets.iter().any(|(n, _)| *n == set) => return error("AlreadyExists"),
            "CreateReceiptRuleSet" => {
                self.sets.push((set, Vec::new()));
                String::new()
            }
            "SetActiveReceiptRuleSet" => {
                self.active = Some(set);
                String::new()
            }
            "CreateReceiptRule" | "UpdateReceiptRule" if self.not_yet > 0 => {
                self.not_yet -= 1;
                return error("InvalidLambdaFunction");
            }
            "CreateReceiptRule" => {
                assert!(get("After").is_empty());
                self.rules(&set).insert(0, Rule::of(form));
                String::new()
            }
            "UpdateReceiptRule" => {
                let new = Rule::of(form);
                *self.rules(&set).iter_mut().find(|r| r.name == new.name).unwrap() = new.clone();
                String::new()
            }
            "DeleteReceiptRule" => {
                self.rules(&set).retain(|r| r.name != get("RuleName"));
                String::new()
            }
            other => panic!("{other}"),
        };
        (200, format!("<{action}Response xmlns=\"http://ses.amazonaws.com/doc/2010-12-01/\"><{action}Result>{result}</{action}Result></{action}Response>"))
    }
}

fn decoded(s: &str) -> String {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::new(), 0);
    while i < b.len() {
        match b[i] {
            b'%' => {
                out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
                i += 2;
            }
            b'+' => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8(out).unwrap()
}

fn ses(state: Ses) -> (aws_sdk_ses::Client, Arc<Mutex<Ses>>) {
    let state = Arc::new(Mutex::new(state));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let shared = state.clone();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let mut s = s.unwrap();
            let (mut got, mut buf) = (String::new(), [0u8; 4096]);
            let whole = |got: &str| got.split_once("\r\n\r\n").is_some_and(|(h, b)| b.len() >= h.to_lowercase().lines().find_map(|l| l.strip_prefix("content-length: ")?.parse().ok()).unwrap_or(0usize));
            while !whole(&got) {
                let n = s.read(&mut buf).unwrap();
                got.push_str(&String::from_utf8_lossy(&buf[..n]));
            }
            let form: Vec<_> = got.split_once("\r\n\r\n").unwrap().1.split('&').filter_map(|p| p.split_once('=')).map(|(k, v)| (decoded(k), decoded(v))).collect();
            let (status, body) = shared.lock().unwrap().answer(&form);
            let _ = write!(s, "HTTP/1.1 {status} X\r\ncontent-type: text/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
        }
    });
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("eu-west-1"))
        .credentials_provider(aws_credential_types::provider::SharedCredentialsProvider::new(aws_credential_types::Credentials::new("a", "b", None, None, "test")))
        .endpoint_url(endpoint)
        .build();
    (aws_sdk_ses::Client::new(&sdk), state)
}

fn want(addresses: &[&str]) -> MailRule {
    MailRule { name: "orders-prod-aws-mail".into(), bucket: "orders-emails".into(), function: "arn:aws:lambda:eu-west-1:1:function:orders".into(), addresses: addresses.iter().map(|a| (*a).to_owned()).collect() }
}

fn theirs() -> Rule {
    Rule { name: "archive".into(), enabled: true, recipients: vec!["acme.com".into()], bucket: "archive".into(), function: "arn:aws:lambda:eu-west-1:1:function:archive".into() }
}

#[tokio::test]
async fn one_rule_in_the_active_set() {
    let (ses, state) = ses(Ses { sets: vec![("main".into(), vec![theirs()])], active: Some("main".into()), ..Default::default() });
    let w = want(&["support@in.acme.com", "orders@in.acme.com"]);
    let new = rule_changes(&ses, &w).await.unwrap();
    assert!(new.len() == 2 && new.iter().all(|(_, c)| *c == Change::Create) && state.lock().unwrap().changes.is_empty());
    assert!(ensure_mail_rule(&ses, &w).await.unwrap());
    assert!(!ensure_mail_rule(&ses, &w).await.unwrap(), "it's there");
    {
        let mut s = state.lock().unwrap();
        assert_eq!(s.changes, ["CreateReceiptRule"]);
        let all = s.rules("main").clone();
        assert_eq!((all[0].name.as_str(), &all[0].recipients, &all[1]), ("orders-prod-aws-mail", &w.addresses, &theirs()));
        s.rules("main")[0].enabled = false;
    }
    let w = want(&["support@in.acme.com", "sales@in.acme.com"]);
    let steps = rule_changes(&ses, &w).await.unwrap();
    assert!(matches!(&steps[..], [(_, Change::Update(_)), (_, Change::Create), (gone, Change::Delete)] if gone == "orders@in.acme.com"), "{steps:?}");
    assert!(ensure_mail_rule(&ses, &w).await.unwrap());
    assert!(state.lock().unwrap().rules("main")[0].enabled);

    assert!(remove_mail_rule(&ses, &w.name, &w.bucket).await.unwrap());
    assert!(!remove_mail_rule(&ses, &w.name, &w.bucket).await.unwrap());
    let mut s = state.lock().unwrap();
    assert_eq!((s.rules("main").clone(), s.active.as_deref()), (vec![theirs()], Some("main")));
}

#[tokio::test]
async fn a_set_is_made_only_if_none_is_active() {
    let (client, state) = ses(Ses::default());
    let w = want(&["support@in.acme.com"]);
    assert_eq!(rule_changes(&client, &w).await.unwrap(), [("support@in.acme.com".to_owned(), Change::Create)]);
    assert!(ensure_mail_rule(&client, &w).await.unwrap());
    assert_eq!(state.lock().unwrap().changes, ["CreateReceiptRuleSet", "SetActiveReceiptRuleSet", "CreateReceiptRule"]);
    // somebody turned it off, and our rule is still in it
    state.lock().unwrap().active = None;
    assert!(ensure_mail_rule(&client, &w).await.unwrap());
    {
        let mut s = state.lock().unwrap();
        assert_eq!((s.rules(RULE_SET).len(), s.active.as_deref()), (1, Some(RULE_SET)));
    }

    // activating it would also activate the rules of others
    let (client, state) = ses(Ses { sets: vec![(RULE_SET.into(), vec![theirs()])], ..Default::default() });
    assert!(ensure_mail_rule(&client, &w).await.unwrap_err().message().contains("activate the one you want"));
    assert_eq!(state.lock().unwrap().active, None);
}

#[tokio::test]
async fn a_rule_of_somebody_else_stays() {
    let w = want(&["support@in.acme.com"]);
    let other = Rule { name: w.name.clone(), ..theirs() };
    let (ses, state) = ses(Ses { sets: vec![("main".into(), vec![other])], active: Some("main".into()), ..Default::default() });
    for e in [rule_changes(&ses, &w).await.unwrap_err(), ensure_mail_rule(&ses, &w).await.unwrap_err(), remove_mail_rule(&ses, &w.name, &w.bucket).await.unwrap_err()] {
        assert!(e.message().contains("refusing"), "{}", e.message());
    }
    assert!(state.lock().unwrap().changes.is_empty());
}

#[tokio::test]
async fn a_new_permission_takes_a_moment() {
    let (ses, state) = ses(Ses { sets: vec![("main".into(), vec![])], active: Some("main".into()), not_yet: 1, ..Default::default() });
    assert!(ensure_mail_rule(&ses, &want(&["support@in.acme.com"])).await.unwrap());
    assert_eq!(state.lock().unwrap().changes, ["CreateReceiptRule", "CreateReceiptRule"]);
}

#[test]
fn only_our_rule_may_store_emails() {
    let ours = statement("b", "eu-west-1", "123", "orders-mail");
    assert_eq!(ours["Resource"], "arn:aws:s3:::b/ses/*");
    assert_eq!(ours["Condition"]["ArnLike"]["aws:SourceArn"], "arn:aws:ses:eu-west-1:123:receipt-rule-set/*:receipt-rule/orders-mail");
    let others = r#"{"Version":"2012-10-17","Statement":{"Sid":"Theirs","Effect":"Deny"}}"#;
    let both = with_statement(Some(others), Some(ours.clone())).unwrap().to_string();
    assert!(has_statement(Some(&both)) && !has_statement(Some(others)) && !has_statement(None));
    assert_eq!(with_statement(Some(&both), Some(ours.clone())).unwrap().to_string(), both, "stable");
    assert_eq!(with_statement(Some(&both), None).unwrap()["Statement"], json!([{ "Sid": "Theirs", "Effect": "Deny" }]));
    assert_eq!(with_statement(Some(&with_statement(None, Some(ours)).unwrap().to_string()), None), None);
}
