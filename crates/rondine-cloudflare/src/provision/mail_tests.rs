use super::super::api::Api;
use super::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

const ORIGIN: &str = "https://orders-1.us-central1.run.app";
const SCRIPT: &str = "orders-prod-gcp-mail";

#[derive(Default)]
struct Account {
    scripts: BTreeMap<String, Value>,
    rules: Vec<Value>,
    changes: Vec<String>,
    /// The token may not do anything with email.
    forbidden: bool,
}

impl Account {
    fn answer(&mut self, method: &str, path: &str, query: &str, body: &str) -> (u16, Value) {
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        if method != "GET" {
            self.changes.push(format!("{method} {}", parts[2..].join("/")));
        }
        let ok = |v: Value| (200, v);
        match (method, &parts[..]) {
            ("GET", ["zones"]) => match query.contains("name=acme.com&") {
                true => ok(json!([{ "id": "z", "name": "acme.com", "type": "full", "account": { "id": "acc" } }])),
                false => ok(json!([])),
            },
            (_, ["zones", "z", "email", ..]) if self.forbidden => (403, Value::Null),
            ("GET", ["zones", "z", "email", "routing", "rules"]) => ok(json!(self.rules)),
            ("POST", ["zones", "z", "email", "routing", "rules"]) => {
                let mut r: Value = serde_json::from_str(body).unwrap();
                let worker = r["actions"][0]["value"][0].as_str().unwrap().to_owned();
                assert!(self.scripts.contains_key(&worker), "the Worker comes first");
                r["id"] = json!(format!("r{}", self.changes.len()));
                self.rules.push(r.clone());
                ok(r)
            }
            ("PUT", ["zones", "z", "email", "routing", "rules", id]) => {
                let r = self.rules.iter_mut().find(|r| r["id"] == **id).unwrap();
                *r = serde_json::from_str(body).unwrap();
                r["id"] = json!(id);
                ok(r.clone())
            }
            ("DELETE", ["zones", "z", "email", "routing", "rules", id]) => {
                self.rules.retain(|r| r["id"] != **id);
                ok(Value::Null)
            }
            ("GET", ["accounts", "acc", "workers", "scripts"]) => ok(json!(self.scripts.keys().map(|k| json!({ "id": k })).collect::<Vec<_>>())),
            ("GET", ["accounts", "acc", "workers", "scripts", name, "settings"]) => ok(json!({ "bindings": self.scripts[*name] })),
            ("PUT", ["accounts", "acc", "workers", "scripts", name]) => {
                let meta = body.split("\r\n\r\n").nth(1).unwrap().split("\r\n--").next().unwrap();
                let meta: Value = serde_json::from_str(meta).unwrap();
                self.scripts.insert((*name).to_owned(), meta["bindings"].clone());
                ok(json!({}))
            }
            ("DELETE", ["accounts", "acc", "workers", "scripts", name]) => {
                assert!(self.rules.iter().all(|r| r["actions"][0]["value"][0] != **name), "the rules go first");
                self.scripts.remove(*name);
                ok(Value::Null)
            }
            _ => panic!("{method} {path}"),
        }
    }
}

async fn cloudflare(account: Account) -> (Clients, Arc<Mutex<Account>>) {
    let state = Arc::new(Mutex::new(account));
    let shared = state.clone();
    let base = super::super::testing::serve(move |method, path, query, body| shared.lock().unwrap().answer(method, path, query, body)).await;
    (Clients::new(Api::with_base("t", &base)), state)
}

fn relay(mailboxes: &[(&str, &str)]) -> Relay {
    let mailboxes = mailboxes.iter().map(|(n, a)| ((*n).to_owned(), (*a).to_owned())).collect();
    Relay { app: "orders".into(), env: "prod".into(), target: "gcp".into(), suffix: None, account: "acc".into(), mailboxes }
}

fn other_rule(address: &str) -> Value {
    json!({ "id": "theirs", "enabled": true, "matchers": [{ "type": "literal", "field": "to", "value": address }], "actions": [{ "type": "forward", "value": ["ceo@example.com"] }] })
}

fn changes(steps: Vec<Step>) -> Vec<Change> {
    steps.into_iter().map(|s| s.change).collect()
}

#[tokio::test]
async fn from_nothing_to_nothing() {
    let (c, state) = cloudflare(Account { rules: vec![other_rule("ceo@acme.com")], ..Default::default() }).await;
    let r = relay(&[("support", "support@in.acme.com"), ("orders", "orders@in.acme.com")]);
    assert_eq!(account_of(&c, None, &r.mailboxes).await.unwrap(), "acc");
    assert_eq!(changes(r.plan(&c, None).await.unwrap()), [Change::Create, Change::Create, Change::Create]);
    assert!(state.lock().unwrap().changes.is_empty());

    let quiet = |l: String| assert!(!l.contains("s3cret") && !l.contains('@'), "{l}");
    r.apply(&c, ORIGIN, "s3cret", &quiet).await.unwrap();
    {
        let s = state.lock().unwrap();
        assert_eq!(s.changes, ["PUT workers/scripts/orders-prod-gcp-mail", "POST email/routing/rules", "POST email/routing/rules"]);
        assert_eq!((&s.rules[1]["matchers"][0]["value"], &s.rules[1]["actions"][0]["value"]), (&json!("support@in.acme.com"), &json!([SCRIPT])));
    }
    assert_eq!(changes(r.plan(&c, Some(ORIGIN)).await.unwrap()), [Change::Keep, Change::Keep, Change::Keep]);
    assert!(matches!(changes(r.plan(&c, Some("https://else.run.app")).await.unwrap())[0], Change::Update(_)));

    // one is renamed, and somebody turned the other one off
    state.lock().unwrap().rules[1]["enabled"] = json!(false);
    let r = relay(&[("support", "support@in.acme.com"), ("orders", "sales@in.acme.com")]);
    assert!(matches!(&changes(r.plan(&c, Some(ORIGIN)).await.unwrap())[..], [Change::Keep, Change::Update(_), Change::Create, Change::Delete]));
    r.apply(&c, ORIGIN, "s3cret", &quiet).await.unwrap();
    let left: Vec<Value> = state.lock().unwrap().rules.iter().map(|r| r["matchers"][0]["value"].clone()).collect();
    assert_eq!(left, ["ceo@acme.com", "support@in.acme.com", "sales@in.acme.com"]);
    assert_eq!(state.lock().unwrap().rules[1]["enabled"], true);

    // the old address is forgotten, and the one that is there isn't
    assert_eq!(changes(r.plan(&c, Some(ORIGIN)).await.unwrap()), [Change::Keep, Change::Keep, Change::Keep]);
    r.apply(&c, ORIGIN, "s3cret", &quiet).await.unwrap();
    let marker = state.lock().unwrap().scripts[SCRIPT].to_string();
    assert!(marker.contains("sales@in.acme.com") && !marker.contains("orders@in.acme.com"), "{marker}");

    relay(&[]).remove(&c, &quiet).await.unwrap();
    relay(&[]).remove(&c, &quiet).await.unwrap();
    let s = state.lock().unwrap();
    assert!(s.scripts.is_empty() && s.rules == [other_rule("ceo@acme.com")]);
}

#[tokio::test]
async fn what_belongs_to_others_stays() {
    let (c, state) = cloudflare(Account { rules: vec![other_rule("Support@acme.com")], ..Default::default() }).await;
    let r = relay(&[("support", "support@acme.com")]);
    assert!(matches!(&changes(r.plan(&c, None).await.unwrap())[1], Change::Attention(why) if why.contains("another email routing rule")));
    let e = r.apply(&c, ORIGIN, "s", &|_| ()).await.unwrap_err();
    assert!(e.message().contains("mailbox `support`") && !e.message().contains('@'), "{}", e.message());
    remove_rules(&c, Some("acc"), SCRIPT, &["support@acme.com".to_owned()], &|_| ()).await.unwrap();
    assert!(state.lock().unwrap().changes.is_empty());

    let theirs = BTreeMap::from([(SCRIPT.to_owned(), json!([]))]);
    let (c, state) = cloudflare(Account { scripts: theirs, ..Default::default() }).await;
    assert!(r.apply(&c, ORIGIN, "s", &|_| ()).await.unwrap_err().message().contains("refusing"));
    assert!(r.remove(&c, &|_| ()).await.unwrap_err().message().contains("refusing"));
    assert!(state.lock().unwrap().changes.is_empty());
}

#[tokio::test]
async fn nothing_changes_without_the_domain_or_the_permission() {
    let (c, state) = cloudflare(Account::default()).await;
    let r = relay(&[("support", "support@example.com")]);
    assert!(account_of(&c, None, &r.mailboxes).await.unwrap_err().message().contains("no active zone for example.com"));
    assert!(matches!(&changes(r.plan(&c, None).await.unwrap())[1], Change::Attention(why) if why.contains("no active zone")));
    assert!(r.apply(&c, ORIGIN, "s", &|_| ()).await.is_err());
    state.lock().unwrap().forbidden = true;
    let e = relay(&[("support", "support@acme.com")]).apply(&c, ORIGIN, "s", &|_| ()).await.unwrap_err();
    assert!(e.message().contains("Email Routing Rules Write"), "{}", e.message());
    assert!(state.lock().unwrap().changes.is_empty());
}
