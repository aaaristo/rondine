//! The app's own domain without anything in front: the hostname on the function app, its managed certificate, and
//! the DNS records in Azure DNS if the zone is in this subscription. See `docs/design/custom-domains.md`.
//!
//! Azure documents managed certificates of Flex Consumption apps only for the portal, so the order and the bodies
//! here still have to be proven on a real subscription.

use super::arm::Response;
use super::resources::{check_owner, identity, tag_map, Ids, API_WEB};
use super::spec::{Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use rondine::front::{bare, zone_of, Deployed, Progress, Record, RecordState, PROVES, SENDS};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::time::Duration;

const API_DNS: &str = "2018-05-01";
/// The first version with certificates of one site.
const API_CERTIFICATES: &str = "2024-11-01";

/// The preview of a domain.
#[derive(Debug, Clone, Default)]
pub struct DomainPlan {
    pub steps: Vec<Step>,
    pub records: Vec<Record>,
}

/// What the deployed function app says about its domain.
pub async fn deployed(c: &Clients, t: &TargetSpec) -> Result<Deployed> {
    let n = Names::new(t);
    let ids = Ids::new(&identity(c, t).await?, &n);
    if site(c, t, &ids, &n).await?.is_none() {
        return Ok(Deployed::default());
    }
    let settings = c.arm.post(&format!("{}/config/appsettings/list", ids.site(&n)), API_WEB, None).await?;
    Ok(Deployed::from_vars(|k| settings["properties"][k].as_str().map(str::to_owned)))
}

/// The address that something in front of the app forwards to.
pub async fn origin(c: &Clients, t: &TargetSpec) -> Result<String> {
    let n = Names::new(t);
    let ids = Ids::new(&identity(c, t).await?, &n);
    let site = site(c, t, &ids, &n).await?;
    let host = site.as_ref().and_then(|s| s["properties"]["defaultHostName"].as_str());
    // never guessed: Azure can add something to it
    host.map(|h| format!("https://{h}")).ok_or_else(|| Error::invalid("the function app has no address yet"))
}

async fn site(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names) -> Result<Option<Value>> {
    let site = c.arm.get(&ids.site(n), API_WEB).await?;
    if let Some(s) = &site {
        check_owner("function app", &n.function_app(), &tag_map(s), t)?;
    }
    Ok(site)
}

struct Zone {
    name: String,
    /// Its resource ID.
    id: String,
}

/// The public zone for `domain` in this subscription. Without the permission to look, there is none to change.
async fn zone(c: &Clients, ids: &Ids, domain: &str) -> Option<Zone> {
    let have = c.arm.list(&format!("/subscriptions/{}/providers/Microsoft.Network/dnszones", ids.sub), API_DNS).await.unwrap_or_default();
    let public = have.iter().filter(|z| z["properties"]["zoneType"] != "Private");
    zone_of(domain, public.filter_map(|z| Some((z["name"].as_str()?.to_owned(), z["id"].as_str()?.to_owned())))).map(|(name, id)| Zone { name, id })
}

/// One record the domain needs.
struct Want {
    kind: &'static str,
    name: String,
    value: Option<String>,
    why: &'static str,
}

fn wanted(site: Option<&Value>, domain: &str) -> [Want; 2] {
    let of = |k: &str| site.and_then(|s| s["properties"][k].as_str()).map(str::to_owned);
    [
        Want { kind: "TXT", name: format!("asuid.{domain}"), value: of("customDomainVerificationId"), why: PROVES },
        Want { kind: "CNAME", name: domain.to_owned(), value: of("defaultHostName").map(|h| bare(&h)), why: SENDS },
    ]
}

impl Zone {
    fn path(&self, kind: &str, name: &str) -> String {
        let relative = name.strip_suffix(&format!(".{}", self.name)).unwrap_or("@");
        format!("{}/{kind}/{relative}", self.id)
    }

    async fn state(&self, c: &Clients, w: &Want) -> Result<RecordState> {
        let other = if w.kind == "TXT" { Vec::new() } else { vec!["A", "AAAA"] };
        for kind in other {
            if c.arm.get(&self.path(kind, &w.name), API_DNS).await?.is_some() {
                return Ok(RecordState::Conflict(format!("a record of type {kind}")));
            }
        }
        let Some(r) = c.arm.get(&self.path(w.kind, &w.name), API_DNS).await? else { return Ok(RecordState::Added) };
        let have = match w.kind {
            "TXT" => {
                let texts = r["properties"]["TXTRecords"].as_array().cloned().unwrap_or_default();
                texts.iter().map(|t| t["value"].as_array().into_iter().flatten().filter_map(Value::as_str).collect::<String>()).collect()
            }
            _ => vec![bare(r["properties"]["CNAMERecord"]["cname"].as_str().unwrap_or_default())],
        };
        Ok(if w.value.as_ref().is_some_and(|v| have.contains(v)) { RecordState::Present } else { RecordState::Conflict(have.join(", ")) })
    }

    async fn add(&self, c: &Clients, w: &Want, log: &(dyn Fn(String) + Sync)) -> Result<()> {
        let Some(value) = &w.value else { return Ok(()) };
        if self.state(c, w).await? == RecordState::Added {
            let body = match w.kind {
                "TXT" => json!({ "properties": { "TTL": 300, "TXTRecords": [{ "value": [value] }] } }),
                _ => json!({ "properties": { "TTL": 300, "CNAMERecord": { "cname": value } } }),
            };
            c.arm.put_plain(&self.path(w.kind, &w.name), API_DNS, &body).await?;
            log(format!("dns {} {}", w.kind, w.name));
        }
        Ok(())
    }
}

fn binding_path(ids: &Ids, n: &Names, domain: &str) -> String {
    format!("{}/hostNameBindings/{domain}", ids.site(n))
}
fn certificate_path(ids: &Ids, n: &Names, domain: &str) -> String {
    format!("{}/certificates/{domain}", ids.site(n))
}

async fn records(c: &Clients, zone: Option<&Zone>, site: Option<&Value>, domain: &str, bound: bool) -> Result<Vec<Record>> {
    let mut out = Vec::new();
    for w in wanted(site, domain) {
        let state = match zone {
            Some(z) => z.state(c, &w).await?,
            // Azure looked at them before it accepted the hostname
            None if bound => RecordState::Present,
            None => RecordState::AddIt,
        };
        out.push(Record::new(w.kind, &w.name, w.value, w.why, state));
    }
    Ok(out)
}

/// Whether the hostname is served with a certificate.
fn secured(binding: &Value) -> bool {
    binding["properties"]["sslState"] == "SniEnabled" && binding["properties"]["thumbprint"].as_str().is_some_and(|t| !t.is_empty())
}

/// Read-only: what `apply` would do for `domain`.
pub async fn plan(c: &Clients, t: &TargetSpec, domain: &str) -> Result<DomainPlan> {
    let n = Names::new(t);
    let ids = Ids::new(&identity(c, t).await?, &n);
    let site = site(c, t, &ids, &n).await?;
    let binding = match &site {
        Some(_) => c.arm.get(&binding_path(&ids, &n, domain), API_WEB).await?,
        None => None,
    };
    let zone = zone(c, &ids, domain).await;
    let records = records(c, zone.as_ref(), site.as_ref(), domain, binding.is_some()).await?;
    // Azure refuses it until the DNS records are there; whether they are, only it can say
    let mut steps = vec![
        step("domain", "hostname", domain, if binding.is_some() { Change::Keep } else { Change::Create }),
        step("domain", "certificate", domain, if binding.as_ref().is_some_and(secured) { Change::Keep } else { Change::Create }),
    ];
    if let Some(z) = &zone {
        for r in &records {
            let change = match &r.state {
                RecordState::Added => Change::Create,
                RecordState::Conflict(other) => Change::Attention(format!("has {other}, which Rondine doesn't change")),
                _ => Change::Keep,
            };
            steps.push(step("dns", &format!("{} in {}", r.kind, z.name), &r.name, change));
        }
    }
    Ok(DomainPlan { steps, records })
}

fn refusal(r: &Response) -> String {
    let text = [&r.body["error"]["message"], &r.body["Message"], &r.body["message"]].into_iter().find_map(|m| m.as_str().map(str::to_owned));
    text.unwrap_or_else(|| format!("HTTP {}", r.status))
}

/// Does as much as possible for `domain`; the app must be deployed. Azure checks the DNS records itself, so if it
/// refuses the hostname, this ends there and the next call goes on.
pub async fn apply(c: &Clients, t: &TargetSpec, domain: &str, poll: Duration, log: &(dyn Fn(String) + Sync)) -> Result<Progress> {
    let n = Names::new(t);
    let ids = Ids::new(&identity(c, t).await?, &n);
    let site = site(c, t, &ids, &n).await?.ok_or_else(|| Error::invalid("the function app is not deployed yet"))?;
    let zone = zone(c, &ids, domain).await;
    if let Some(z) = &zone {
        for w in wanted(Some(&site), domain) {
            z.add(c, &w, log).await?;
        }
    }
    let path = binding_path(&ids, &n, domain);
    let bind = |ssl: Value| {
        let mut p = json!({ "siteName": n.function_app(), "hostNameType": "Verified", "customHostNameDnsRecordType": "CName" });
        p.as_object_mut().unwrap().extend(ssl.as_object().cloned().unwrap_or_default());
        json!({ "properties": p })
    };
    let mut binding = c.arm.get(&path, API_WEB).await?;
    // a record that was only just added may need a moment
    for attempt in 1..=if zone.is_some() { 12 } else { 1 } {
        if binding.is_some() {
            break;
        }
        let r = c.arm.put_raw(&path, API_WEB, &bind(json!({ "sslState": "Disabled" }))).await?;
        match r.status {
            200..=299 => {
                log(format!("hostname {domain}"));
                binding = Some(r.body);
            }
            400 | 404 | 409 if attempt < 12 && zone.is_some() => tokio::time::sleep(poll).await,
            400 | 404 | 409 => {
                log(format!("Azure doesn't accept {domain} yet: {}", refusal(&r)));
                return Ok(Progress { ready: false, records: records(c, zone.as_ref(), Some(&site), domain, false).await? });
            }
            _ => return Err(Error::unavailable(format!("hostname {domain}: {}", refusal(&r)))),
        }
    }
    if !binding.as_ref().is_some_and(secured) {
        let now = c.arm.get(&ids.site(&n), API_CERTIFICATES).await?.unwrap_or(Value::Null);
        if now["properties"]["siteScopedCertificatesEnabled"] != true {
            c.arm.patch(&ids.site(&n), API_CERTIFICATES, &json!({ "properties": { "siteScopedCertificatesEnabled": true } })).await?;
        }
        log("waiting for the certificate (up to 10 minutes)".to_owned());
        let at = certificate_path(&ids, &n, domain);
        let body = json!({ "location": t.region, "tags": super::resources::tags(t, "domain"), "properties": {
            "canonicalName": domain, "domainValidationMethod": "cname-delegation", "serverFarmId": ids.plan(&n)
        } });
        let mut cert = c.arm.put(&at, API_CERTIFICATES, &body).await?;
        for _ in 0..60 {
            if cert["properties"]["thumbprint"].is_string() {
                break;
            }
            tokio::time::sleep(poll).await;
            cert = c.arm.get(&at, API_CERTIFICATES).await?.unwrap_or(Value::Null);
        }
        let Some(thumbprint) = cert["properties"]["thumbprint"].as_str() else {
            return Ok(Progress { ready: false, records: records(c, zone.as_ref(), Some(&site), domain, true).await? });
        };
        c.arm.put_plain(&path, API_WEB, &bind(json!({ "sslState": "SniEnabled", "thumbprint": thumbprint }))).await?;
        log(format!("certificate for {domain}"));
    }
    Ok(Progress { ready: true, records: records(c, zone.as_ref(), Some(&site), domain, true).await? })
}

/// Removes what `apply` made for `domain`: first the DNS records, if they still point to this app.
pub async fn remove(c: &Clients, t: &TargetSpec, domain: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let n = Names::new(t);
    let ids = Ids::new(&identity(c, t).await?, &n);
    let Some(site) = site(c, t, &ids, &n).await? else { return Ok(()) };
    if let Some(z) = zone(c, &ids, domain).await {
        let mut wanted = wanted(Some(&site), domain);
        wanted.reverse(); // visitors first
        for w in wanted {
            if z.state(c, &w).await? == RecordState::Present {
                c.arm.delete(&z.path(w.kind, &w.name), API_DNS).await?;
                log(format!("dns {} {}", w.kind, w.name));
            }
        }
    }
    for path in [binding_path(&ids, &n, domain), certificate_path(&ids, &n, domain)] {
        c.arm.delete(&path, API_CERTIFICATES).await?;
    }
    log(format!("hostname {domain}"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::spec::tests::target;
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    const DOMAIN: &str = "app.example.com";

    #[derive(Default)]
    struct Subscription {
        zones: Vec<&'static str>,
        /// Outside Azure DNS: whether somebody added the records.
        added: bool,
        resources: BTreeMap<String, Value>,
        changes: Vec<String>,
    }

    impl Subscription {
        fn answer(&mut self, method: &str, path: &str, mut body: Value) -> (u16, Value) {
            if path.ends_with("/subscriptions/00000000-0000-0000-0000-000000000001") {
                return (200, json!({ "subscriptionId": "00000000-0000-0000-0000-000000000001", "state": "Enabled" }));
            }
            if path.ends_with("/dnszones") {
                let zones: Vec<Value> = self.zones.iter().map(|z| json!({ "name": z, "id": format!("/zones/{z}"), "properties": { "zoneType": "Public" } })).collect();
                return (200, json!({ "value": zones }));
            }
            let short = path.rsplit("/sites/").next().unwrap_or_default().split_once('/').map_or("site", |(_, r)| r).to_owned();
            let key = if path.starts_with("/zones/") { path.to_owned() } else { short };
            if key == "site" {
                if method == "PATCH" {
                    self.changes.push(format!("PATCH {}", body["properties"]));
                }
                return (200, json!({ "tags": super::super::resources::tags(&target(), "function"), "properties": {
                    "defaultHostName": "orders-x1.westeurope-01.azurewebsites.net", "customDomainVerificationId": "ABC123"
                } }));
            }
            match method {
                "PUT" => {
                    let proven = self.added || self.resources.contains_key("/zones/example.com/TXT/asuid.app");
                    if key.starts_with("hostNameBindings") && !proven {
                        return (400, json!({ "Message": "A TXT record pointing from asuid.app.example.com was not found." }));
                    }
                    self.changes.push(format!("PUT {key} {}", body["properties"]["sslState"].as_str().unwrap_or_default()).trim().to_owned());
                    if key.starts_with("certificates") {
                        assert!(self.resources.contains_key(&format!("hostNameBindings/{DOMAIN}")), "the hostname comes first");
                        body["properties"]["thumbprint"] = json!("AA11");
                    }
                    self.resources.insert(key, body.clone());
                    (200, body)
                }
                "DELETE" => {
                    self.changes.push(format!("DELETE {key}"));
                    (if self.resources.remove(&key).is_some() { 200 } else { 404 }, Value::Null)
                }
                _ => self.resources.get(&key).map_or((404, json!({})), |r| (200, r.clone())),
            }
        }
    }

    async fn azure(s: Subscription) -> (Clients, Arc<Mutex<Subscription>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let state = Arc::new(Mutex::new(s));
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
                let (method, path) = (first.next().unwrap_or_default(), first.next().unwrap_or_default().split('?').next().unwrap_or_default());
                let (status, body) = shared.lock().unwrap().answer(method, path, serde_json::from_str(body).unwrap_or_default());
                let body = body.to_string();
                let _ = socket.write_all(format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            }
        });
        let mut c = Clients::new(reqwest::Client::new(), Arc::new(crate::auth::StaticToken("t".into())));
        c.arm = c.arm.with_endpoint(&base);
        (c, state)
    }

    const POLL: Duration = Duration::from_millis(1);

    #[tokio::test]
    async fn a_zone_in_the_subscription_needs_nobody() {
        let (c, state) = azure(Subscription { zones: vec!["example.com"], ..Default::default() }).await;
        let t = target();
        let before = plan(&c, &t, DOMAIN).await.unwrap();
        assert_eq!(before.steps.iter().map(|s| s.change.clone()).collect::<Vec<_>>(), vec![Change::Create; 4]);
        assert_eq!(before.records[1].value.as_deref(), Some("orders-x1.westeurope-01.azurewebsites.net"));
        assert!(state.lock().unwrap().changes.is_empty());

        let done = apply(&c, &t, DOMAIN, POLL, &|_| ()).await.unwrap();
        assert!(done.ready && done.records.iter().all(|r| r.state == RecordState::Present), "{done:?}");
        assert_eq!(
            state.lock().unwrap().changes,
            [
                "PUT /zones/example.com/TXT/asuid.app",
                "PUT /zones/example.com/CNAME/app",
                "PUT hostNameBindings/app.example.com Disabled",
                "PATCH {\"siteScopedCertificatesEnabled\":true}",
                "PUT certificates/app.example.com",
                "PUT hostNameBindings/app.example.com SniEnabled"
            ]
        );
        assert!(plan(&c, &t, DOMAIN).await.unwrap().steps.iter().all(|s| s.change == Change::Keep));

        state.lock().unwrap().changes.clear();
        remove(&c, &t, DOMAIN, &|_| ()).await.unwrap();
        let s = state.lock().unwrap();
        assert!(s.resources.is_empty());
        assert_eq!(s.changes[0], "DELETE /zones/example.com/CNAME/app", "visitors first");
    }

    #[tokio::test]
    async fn with_dns_elsewhere_it_says_what_to_add() {
        let (c, state) = azure(Subscription::default()).await;
        let t = target();
        let said = Mutex::new(Vec::new());
        let first = apply(&c, &t, DOMAIN, POLL, &|l| said.lock().unwrap().push(l)).await.unwrap();
        assert!(!first.ready && said.lock().unwrap()[0].contains("asuid.app.example.com was not found"));
        let shown: Vec<_> = first.records.iter().map(|r| (r.kind.as_str(), r.name.as_str(), r.value.as_deref().unwrap(), &r.state)).collect();
        assert_eq!(shown[0], ("TXT", "asuid.app.example.com", "ABC123", &RecordState::AddIt));
        assert_eq!(shown[1], ("CNAME", DOMAIN, "orders-x1.westeurope-01.azurewebsites.net", &RecordState::AddIt));
        assert!(state.lock().unwrap().changes.is_empty());

        state.lock().unwrap().added = true;
        assert!(apply(&c, &t, DOMAIN, POLL, &|_| ()).await.unwrap().ready);
    }

    #[tokio::test]
    async fn records_of_others_stay() {
        let theirs = json!({ "properties": { "CNAMERecord": { "cname": "shop.other.example" } } });
        let resources = BTreeMap::from([("/zones/example.com/CNAME/app".to_owned(), theirs.clone())]);
        let (c, state) = azure(Subscription { zones: vec!["example.com"], resources, ..Default::default() }).await;
        let done = apply(&c, &target(), DOMAIN, POLL, &|_| ()).await.unwrap();
        assert_eq!(done.records[1].state, RecordState::Conflict("shop.other.example".into()));
        remove(&c, &target(), DOMAIN, &|_| ()).await.unwrap();
        assert_eq!(state.lock().unwrap().resources["/zones/example.com/CNAME/app"], theirs);
    }
}
