//! `.behind_cloudflare()`: a small generated Worker that has the domain of an app on another cloud, caches what the
//! app allows and forwards the rest with a secret header. See `docs/design/custom-domains.md`.

use super::api::Part;
use super::domain::{attach, detach, find_zone, plan_attach, record, zone_for};
use super::function::{script, upload};
use super::script::{check_owner, marker, metadata, ScriptBinding};
use super::spec::{fit, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use rondine::front::{Progress, Record, Setup};
use rondine::{Error, Result};
use serde_json::json;
use sha2::{Digest, Sha256};

/// The Worker. It has no settings but its bindings: `ORIGIN`, `DOMAIN` and the secret `SECRET`.
pub const WORKER: &str = include_str!("front.js");

/// Whose front it is.
#[derive(Debug, Clone)]
pub struct Front {
    pub app: String,
    pub env: String,
    pub target: String,
    pub suffix: Option<String>,
    pub domain: String,
    /// The only account to use; else the one with the zone.
    pub account: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct FrontPlan {
    pub steps: Vec<Step>,
    pub records: Vec<Record>,
    /// With the account, if the zone was found.
    pub setup: Option<Setup>,
}

impl Front {
    /// Names and the ownership marker are those of a target.
    fn owner(&self) -> TargetSpec {
        TargetSpec { app: self.app.clone(), env: self.env.clone(), target: self.target.clone(), suffix: self.suffix.clone(), ..Default::default() }
    }
    pub fn script(&self) -> String {
        fit(&format!("{}-front", Names::new(&self.owner()).base), 63)
    }
    /// Says whether the Worker has to be uploaded again. The secret isn't in it.
    fn code(&self, origin: &str) -> String {
        let digest = Sha256::digest(format!("{WORKER}\n{origin}\n{}", self.domain));
        digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
    }
}

/// Read-only: what `apply` would do. `origin` is the app's address, `None` until it has one.
pub async fn plan(c: &Clients, f: &Front, origin: Option<&str>) -> Result<FrontPlan> {
    let zone = find_zone(c, f.account.as_deref(), &f.domain).await?;
    let name = f.script();
    let mut steps = Vec::new();
    if let Some(z) = &zone {
        let change = match script(c, &z.account, &name).await? {
            None => Change::Create,
            Some(s) => {
                let have = check_owner(&f.owner(), &name, s.deployment.as_deref())?;
                if origin.is_some_and(|o| have.code == f.code(o)) { Change::Keep } else { Change::Update("another version".into()) }
            }
        };
        steps.push(step("front", "worker", &name, change));
    }
    let (domain, state) = plan_attach(c, zone.as_ref(), f.account.as_deref(), &name, &f.domain).await?;
    steps.push(domain);
    let records = if zone.is_some() { vec![record(&f.domain, state)] } else { Vec::new() };
    Ok(FrontPlan { steps, records, setup: zone.map(|z| Setup { domain: f.domain.clone(), cloudflare: Some(z.account) }) })
}

/// Uploads the Worker, then gives it the domain.
pub async fn apply(c: &Clients, f: &Front, origin: &str, secret: &str, log: &(dyn Fn(String) + Sync)) -> Result<Progress> {
    let zone = zone_for(c, f.account.as_deref(), &f.domain).await?;
    let name = f.script();
    if let Some(s) = script(c, &zone.account, &name).await? {
        check_owner(&f.owner(), &name, s.deployment.as_deref())?;
    }
    let bindings = [
        ScriptBinding::PlainText { name: "ORIGIN".into(), text: origin.to_owned() },
        ScriptBinding::PlainText { name: "DOMAIN".into(), text: f.domain.clone() },
        marker(&f.owner(), &f.code(origin), "", false),
    ];
    let mut meta = metadata("front.js", &bindings, None);
    meta["cache_options"] = json!({ "enabled": true });
    // the app writes its own log
    meta["observability"] = json!({ "enabled": false });
    meta["bindings"].as_array_mut().ok_or_else(|| Error::internal("no bindings"))?.push(json!({ "type": "secret_text", "name": "SECRET", "text": secret }));
    let parts = [Part { name: "front.js".into(), content_type: "application/javascript+module".into(), bytes: WORKER.into() }];
    upload(c, &zone.account, &name, &meta, &parts).await?;
    log(format!("worker {name}"));
    attach(c, &zone, &name, &f.domain, log).await?;
    Ok(Progress { ready: true, records: vec![record(&f.domain, rondine::front::RecordState::Present)] })
}

/// Removes the domain, then the Worker. `f.account` must be the one it is in.
pub async fn remove(c: &Clients, f: &Front, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let account = f.account.as_deref().ok_or_else(|| Error::internal("the front's account is not known"))?;
    let name = f.script();
    let Some(s) = script(c, account, &name).await? else { return Ok(()) };
    check_owner(&f.owner(), &name, s.deployment.as_deref())?;
    detach(c, account, &name, &f.domain, log).await?;
    c.api.delete(&format!("/accounts/{account}/workers/scripts/{name}?force=true")).await?;
    log(format!("worker {name} (removed)"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::api::Api;
    use super::*;
    use rondine::front::RecordState;
    use serde_json::Value;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    const DOMAIN: &str = "app.example.com";
    const ORIGIN: &str = "https://orders-1.us-central1.run.app";

    #[derive(Default)]
    pub(crate) struct Account {
        zones: Vec<&'static str>,
        /// Name to its bindings.
        scripts: BTreeMap<String, Value>,
        domains: Vec<Value>,
        uploaded: Vec<Value>,
        changes: Vec<String>,
    }

    impl Account {
        fn answer(&mut self, method: &str, path: &str, query: &str, body: &str) -> (u16, Value) {
            let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
            if method != "GET" {
                self.changes.push(format!("{method} {}", parts[3..].join("/")));
            }
            let ok = |v: Value| (200, v);
            match (method, &parts[..]) {
                ("GET", ["zones"]) => {
                    let name = query.split('&').find_map(|q| q.strip_prefix("name=")).unwrap();
                    assert!(query.contains("status=active"));
                    let mine = !query.contains("account.id=") || query.contains("account.id=acc");
                    ok(json!(self.zones.iter().filter(|z| mine && **z == name).map(|z| json!({ "id": format!("zone of {z}"), "name": z, "type": "full", "account": { "id": "acc" } })).collect::<Vec<_>>()))
                }
                ("GET", ["accounts", "acc", "workers", "scripts"]) => ok(json!(self.scripts.keys().map(|k| json!({ "id": k })).collect::<Vec<_>>())),
                ("GET", ["accounts", "acc", "workers", "scripts", name, "settings"]) => ok(json!({ "bindings": self.scripts[*name] })),
                ("PUT", ["accounts", "acc", "workers", "scripts", name]) => {
                    let meta = body.split("\r\n\r\n").nth(1).unwrap().split("\r\n--").next().unwrap();
                    let meta: Value = serde_json::from_str(meta).unwrap();
                    self.scripts.insert((*name).to_owned(), meta["bindings"].clone());
                    self.uploaded.push(meta);
                    ok(json!({}))
                }
                ("DELETE", ["accounts", "acc", "workers", "scripts", name]) => {
                    assert!(self.domains.iter().all(|d| d["service"] != *name), "the domain goes first");
                    self.scripts.remove(*name);
                    ok(Value::Null)
                }
                ("GET", ["accounts", "acc", "workers", "domains"]) => ok(json!(self.domains)),
                ("PUT", ["accounts", "acc", "workers", "domains"]) => {
                    let mut d: Value = serde_json::from_str(body).unwrap();
                    assert!(d.get("override_existing_origin").is_none() && d.get("override_existing_dns_record").is_none());
                    d["id"] = json!("d1");
                    self.domains.push(d.clone());
                    ok(d)
                }
                ("DELETE", ["accounts", "acc", "workers", "domains", id]) => {
                    self.domains.retain(|d| d["id"] != *id);
                    ok(Value::Null)
                }
                _ => panic!("{method} {path}"),
            }
        }
    }

    async fn cloudflare(account: Account) -> (Clients, Arc<Mutex<Account>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let state = Arc::new(Mutex::new(account));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let shared = state.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut got = String::new();
                let mut buf = [0u8; 8192];
                loop {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    got.push_str(&String::from_utf8_lossy(&buf[..n]));
                    let whole = got.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                        let length = head.to_ascii_lowercase().lines().find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok()).unwrap_or(0usize);
                        body.len() >= length
                    });
                    if whole || n == 0 {
                        break;
                    }
                }
                let (head, body) = got.split_once("\r\n\r\n").unwrap_or((&got, ""));
                let mut first = head.split(' ');
                let (method, at) = (first.next().unwrap_or_default(), first.next().unwrap_or_default());
                let (path, query) = at.split_once('?').unwrap_or((at, ""));
                let (status, result) = shared.lock().unwrap().answer(method, path, query, body);
                let body = json!({ "success": status == 200, "result": result }).to_string();
                let _ = socket.write_all(format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            }
        });
        (Clients::new(Api::with_base("t", &base)), state)
    }

    fn front(account: Option<&str>) -> Front {
        Front { app: "orders".into(), env: "prod".into(), target: "gcp".into(), suffix: None, domain: DOMAIN.into(), account: account.map(str::to_owned) }
    }

    #[tokio::test]
    async fn from_nothing_to_nothing() {
        let (c, state) = cloudflare(Account { zones: vec!["example.com"], ..Default::default() }).await;
        let f = front(None);
        let before = plan(&c, &f, None).await.unwrap();
        assert_eq!(before.steps.iter().map(|s| s.change.clone()).collect::<Vec<_>>(), [Change::Create, Change::Create]);
        assert_eq!(before.setup, Some(Setup { domain: DOMAIN.into(), cloudflare: Some("acc".into()) }), "the zone tells the account");
        assert!(state.lock().unwrap().changes.is_empty());

        assert!(apply(&c, &f, ORIGIN, "s3cret", &|l| assert!(!l.contains("s3cret"))).await.unwrap().ready);
        {
            let s = state.lock().unwrap();
            assert_eq!(s.changes, ["PUT scripts/orders-prod-gcp-front", "PUT domains"]);
            assert_eq!((&s.domains[0]["service"], &s.domains[0]["zone_id"]), (&json!("orders-prod-gcp-front"), &json!("zone of example.com")));
            let meta = &s.uploaded[0];
            assert_eq!(meta["cache_options"], json!({ "enabled": true }));
            let secrets: Vec<&Value> = meta["bindings"].as_array().unwrap().iter().filter(|b| b.to_string().contains("s3cret")).collect();
            assert_eq!(secrets, [&json!({ "type": "secret_text", "name": "SECRET", "text": "s3cret" })]);
        }
        let changes = |p: FrontPlan| p.steps.into_iter().map(|s| s.change).collect::<Vec<_>>();
        assert_eq!(changes(plan(&c, &f, Some(ORIGIN)).await.unwrap()), [Change::Keep, Change::Keep]);
        assert!(matches!(changes(plan(&c, &f, Some("https://else.run.app")).await.unwrap())[0], Change::Update(_)));

        remove(&c, &front(Some("acc")), &|_| ()).await.unwrap();
        let s = state.lock().unwrap();
        assert!(s.scripts.is_empty() && s.domains.is_empty());
    }

    #[tokio::test]
    async fn without_a_zone_nothing_changes() {
        let (c, state) = cloudflare(Account { zones: vec!["example.com"], ..Default::default() }).await;
        let other = front(Some("other"));
        let p = plan(&c, &other, None).await.unwrap();
        assert!(matches!(&p.steps[..], [Step { change: Change::Attention(why), .. }] if why.contains("no active zone")));
        assert!(p.setup.is_none());
        assert!(apply(&c, &other, ORIGIN, "s", &|_| ()).await.unwrap_err().message().contains("account other"));
        assert!(state.lock().unwrap().changes.is_empty());
    }

    #[tokio::test]
    async fn what_belongs_to_others_stays() {
        let domains = vec![json!({ "id": "d0", "hostname": DOMAIN, "service": "website" })];
        let (c, state) = cloudflare(Account { zones: vec!["example.com"], domains, ..Default::default() }).await;
        let f = front(Some("acc"));
        assert_eq!(plan(&c, &f, None).await.unwrap().records[0].state, RecordState::Conflict("Worker website".into()));
        assert!(apply(&c, &f, ORIGIN, "s", &|_| ()).await.unwrap_err().message().contains("refusing"));
        remove(&c, &f, &|_| ()).await.unwrap();
        assert_eq!(state.lock().unwrap().domains.len(), 1);

        let theirs = BTreeMap::from([("orders-prod-gcp-front".to_owned(), json!([]))]);
        let (c, state) = cloudflare(Account { zones: vec!["example.com"], scripts: theirs, ..Default::default() }).await;
        assert!(apply(&c, &f, ORIGIN, "s", &|_| ()).await.unwrap_err().message().contains("refusing"));
        assert!(remove(&c, &f, &|_| ()).await.unwrap_err().message().contains("refusing"));
        assert!(state.lock().unwrap().changes.is_empty());
    }

    #[tokio::test]
    async fn the_apps_own_worker_changes_its_domain() {
        use super::super::domain::plan_domain;
        let (c, state) = cloudflare(Account { zones: vec!["example.com", "b.example.com"], ..Default::default() }).await;
        let show = |steps: &[Step]| steps.iter().map(|s| format!("{} {}", s.physical, s.change)).collect::<Vec<_>>();
        let mut steps = Vec::new();
        plan_domain(&c, "acc", "orders", Some("x.b.example.com"), Some("old.example.com"), &mut steps).await.unwrap();
        assert_eq!(show(&steps), ["old.example.com delete", "x.b.example.com create"]);
        let zone = zone_for(&c, Some("acc"), "x.b.example.com").await.unwrap();
        assert_eq!(zone.name, "b.example.com");
        attach(&c, &zone, "orders", "x.b.example.com", &|_| ()).await.unwrap();
        attach(&c, &zone, "orders", "x.b.example.com", &|_| ()).await.unwrap();
        detach(&c, "acc", "another", "x.b.example.com", &|_| ()).await.unwrap();
        assert_eq!(state.lock().unwrap().domains.len(), 1);
        detach(&c, "acc", "orders", "x.b.example.com", &|_| ()).await.unwrap();
        assert_eq!(state.lock().unwrap().changes, ["PUT domains", "DELETE domains/d1"]);
    }
}
