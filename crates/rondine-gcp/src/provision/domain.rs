//! The app's own domain without anything in front: a domain mapping of Cloud Run, and the DNS records in Cloud DNS
//! if the zone is in this project. See `docs/design/custom-domains.md`.

use super::function::{env_of, run_service};
use super::spec::TargetSpec;
use super::target::{get_opt, identity, step, Change, Clients, Step, Target};
use super::{api_err, check_owner, labels_of, list_all, Labels};
use crate::rest::enc;
use rondine::front::{bare, zone_of, Deployed, Progress, Record, RecordState, SENDS};
use rondine::{Error, ErrorKind, Result};
use serde_json::{json, Value};
use std::time::Duration;

/// The preview of a domain.
#[derive(Debug, Clone, Default)]
pub struct DomainPlan {
    pub steps: Vec<Step>,
    pub records: Vec<Record>,
}

/// What the deployed service says about its domain, and its address.
pub async fn deployed(c: &Clients, t: &TargetSpec) -> Result<Deployed> {
    let x = identity(c, t).await?;
    let env = run_service(c, &x).await?.map(|s| env_of(&s)).unwrap_or_default();
    Ok(Deployed::from_vars(|k| env.get(k).cloned()))
}

/// The address that something in front of the app forwards to.
pub async fn origin(c: &Clients, t: &TargetSpec) -> Result<String> {
    Ok(identity(c, t).await?.service_url())
}

fn mappings_url(c: &Clients, x: &Target<'_>) -> String {
    let base = c.apis.run_region.replace("{region}", &x.t.region);
    format!("{base}/apis/domains.cloudrun.com/v1/namespaces/{}/domainmappings", x.project)
}

async fn mapping(c: &Clients, x: &Target<'_>, domain: &str) -> Result<Option<Value>> {
    let m = get_opt(c, &format!("{}/{domain}", mappings_url(c, x)), "get domain mapping").await?;
    if let Some(m) = &m {
        check_owner("domain mapping", domain, &labels_of(&m["metadata"]), x.t)?;
    }
    Ok(m)
}

fn is_ready(m: &Value) -> bool {
    m["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "Ready" && c["status"] == "True")
}

/// The public zone for `domain` in this project: its DNS name and its ID. Without the API or the permission to look,
/// there is none to change.
async fn zone(c: &Clients, x: &Target<'_>, domain: &str) -> Result<Option<(String, String)>> {
    let url = format!("{}/dns/v1/projects/{}/managedZones", c.apis.dns, x.project);
    let have = match list_all(&c.rest, &url, "managedZones").await {
        Ok(z) => z,
        Err(e) if e.status == 403 => return Ok(None),
        Err(e) => return Err(api_err("list DNS zones")(e)),
    };
    let public = have.iter().filter(|z| z["visibility"] != "private");
    Ok(zone_of(domain, public.filter_map(|z| Some((z["dnsName"].as_str()?.to_owned(), z["name"].as_str()?.to_owned())))))
}

/// The record sets of addresses that `name` has: type and values.
async fn records_at(c: &Clients, x: &Target<'_>, zone: &str, name: &str) -> Result<Vec<(String, Vec<String>)>> {
    let url = format!("{}/dns/v1/projects/{}/managedZones/{zone}/rrsets?name={}", c.apis.dns, x.project, enc(&format!("{}.", bare(name))));
    let sets = list_all(&c.rest, &url, "rrsets").await.map_err(api_err("list DNS records"))?;
    let of = |s: &Value| Some((s["type"].as_str()?.to_owned(), values(s["rrdatas"].as_array()?)));
    Ok(sets.iter().filter_map(of).filter(|(kind, _)| ["A", "AAAA", "CNAME"].contains(&kind.as_str())).collect())
}

fn values(list: &[Value]) -> Vec<String> {
    let mut out: Vec<String> = list.iter().filter_map(Value::as_str).map(bare).collect();
    out.sort();
    out
}

/// The records Google wants for the mapping: type, name and all values. The names in the answer are relative.
fn wanted(m: Option<&Value>, domain: &str) -> Vec<(String, Vec<String>)> {
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for r in m.and_then(|m| m["status"]["resourceRecords"].as_array()).into_iter().flatten() {
        let (Some(kind), Some(value)) = (r["type"].as_str(), r["rrdata"].as_str()) else { continue };
        match out.iter_mut().find(|(k, _)| k == kind) {
            Some((_, all)) => all.push(bare(value)),
            None => out.push((kind.to_owned(), vec![bare(value)])),
        }
    }
    out.iter_mut().for_each(|(_, v)| v.sort());
    if out.is_empty() {
        out.push((if domain.split('.').count() == 2 { "A, AAAA" } else { "CNAME" }.to_owned(), Vec::new()));
    }
    out
}

async fn records(c: &Clients, x: &Target<'_>, domain: &str, zone: Option<&str>, m: Option<&Value>) -> Result<Vec<Record>> {
    let have = match zone {
        Some(z) => records_at(c, x, z, domain).await?,
        None => Vec::new(),
    };
    let want = wanted(m, domain);
    let foreign = have.iter().find(|h| !want.contains(h));
    let state = |kind: &str, values: &Vec<String>| match (zone, foreign) {
        (None, _) if m.is_some_and(is_ready) => RecordState::Present,
        (None, _) => RecordState::AddIt,
        (Some(_), Some((kind, values))) => RecordState::Conflict(format!("{kind} {}", values.join(", "))),
        (Some(_), None) if have.contains(&(kind.to_owned(), values.clone())) => RecordState::Present,
        (Some(_), None) => RecordState::Added,
    };
    let one = |kind: &str, value: Option<String>, all: &Vec<String>| Record::new(kind, domain, value, SENDS, state(kind, all));
    Ok(want.iter().flat_map(|(kind, all)| if all.is_empty() { vec![one(kind, None, all)] } else { all.iter().map(|v| one(kind, Some(v.clone()), all)).collect() }).collect())
}

/// Read-only: what `apply` would do for `domain`.
pub async fn plan(c: &Clients, t: &TargetSpec, domain: &str) -> Result<DomainPlan> {
    let x = identity(c, t).await?;
    let m = mapping(c, &x, domain).await?;
    let zone = zone(c, &x, domain).await?;
    let change = match &m {
        None => Change::Create,
        Some(m) if m["spec"]["routeName"] != x.n.service().as_str() => Change::Update("another service".into()),
        Some(m) if is_ready(m) => Change::Keep,
        Some(_) => Change::Attention("waits for DNS, or for the certificate (15 minutes to 24 hours)".into()),
    };
    let mut steps = vec![step("domain", "mapping", domain, change)];
    let records = records(c, &x, domain, zone.as_ref().map(|z| z.1.as_str()), m.as_ref()).await?;
    if let Some((name, _)) = &zone {
        let mut seen = Vec::new();
        for r in records.iter().filter(|r| !std::mem::replace(&mut seen, [seen.clone(), vec![r.kind.clone()]].concat()).contains(&r.kind)) {
            let change = match &r.state {
                RecordState::Added => Change::Create,
                RecordState::Conflict(other) => Change::Attention(format!("has {other}, which Rondine doesn't change")),
                _ => Change::Keep,
            };
            steps.push(step("dns", &format!("{} in {name}", r.kind), domain, change));
        }
    }
    Ok(DomainPlan { steps, records })
}

/// Maps `domain` to the service, and adds the DNS records if the zone is here. Google makes the certificate later.
pub async fn apply(c: &Clients, t: &TargetSpec, domain: &str, poll: Duration, log: &(dyn Fn(String) + Sync)) -> Result<Progress> {
    let x = identity(c, t).await?;
    let url = mappings_url(c, &x);
    let mut m = mapping(c, &x, domain).await?;
    // a mapping can't be changed
    if m.take_if(|m| m["spec"]["routeName"] != x.n.service().as_str()).is_some() {
        super::delete(&c.rest, &format!("{url}/{domain}"), "delete domain mapping").await?;
    }
    if m.is_none() {
        let body = json!({
            "apiVersion": "domains.cloudrun.com/v1",
            "kind": "DomainMapping",
            "metadata": { "name": domain, "namespace": x.project, "labels": Labels::of(t).json("domain") },
            "spec": { "routeName": x.n.service(), "certificateMode": "AUTOMATIC" },
        });
        c.rest.post(&url, &body).await.map_err(|e| {
            let e = api_err("create domain mapping")(e);
            match e.kind() {
                ErrorKind::Unavailable => e,
                _ => Error::invalid(format!(
                    "{}\nGoogle only maps domains that you verified (`gcloud domains verify` with the zone's name, once), and only in some regions",
                    e.message()
                )),
            }
        })?;
        log(format!("domain mapping {domain}"));
    }
    // Google says which records it wants a few seconds later
    for _ in 0..30 {
        m = mapping(c, &x, domain).await?;
        if m.as_ref().is_some_and(|m| m["status"]["resourceRecords"].as_array().is_some_and(|r| !r.is_empty())) {
            break;
        }
        tokio::time::sleep(poll).await;
    }
    let zone = zone(c, &x, domain).await?.map(|z| z.1);
    if let Some(z) = &zone {
        let have = records_at(c, &x, z, domain).await?;
        let want: Vec<_> = wanted(m.as_ref(), domain).into_iter().filter(|(_, v)| !v.is_empty()).collect();
        if have.iter().all(|h| want.contains(h)) {
            for (kind, values) in want.iter().filter(|w| !have.contains(w)) {
                let data: Vec<String> = values.iter().map(|v| if kind == "CNAME" { format!("{v}.") } else { v.clone() }).collect();
                let body = json!({ "name": format!("{domain}."), "type": kind, "ttl": 300, "rrdatas": data });
                let url = format!("{}/dns/v1/projects/{}/managedZones/{z}/rrsets", c.apis.dns, x.project);
                c.rest.post(&url, &body).await.map_err(api_err("create DNS record"))?;
                log(format!("dns {kind} {domain}"));
            }
        }
    }
    let records = records(c, &x, domain, zone.as_deref(), m.as_ref()).await?;
    Ok(Progress { ready: m.as_ref().is_some_and(is_ready), records })
}

/// Removes what `apply` made for `domain`: first the DNS records, if they are still the ones Google wanted.
pub async fn remove(c: &Clients, t: &TargetSpec, domain: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let x = identity(c, t).await?;
    let Some(m) = mapping(c, &x, domain).await? else { return Ok(()) };
    if let Some((_, z)) = zone(c, &x, domain).await? {
        let have = records_at(c, &x, &z, domain).await?;
        for (kind, _) in wanted(Some(&m), domain).iter().filter(|w| have.contains(w)) {
            let url = format!("{}/dns/v1/projects/{}/managedZones/{z}/rrsets/{domain}./{kind}", c.apis.dns, x.project);
            super::delete(&c.rest, &url, "delete DNS record").await?;
            log(format!("dns {kind} {domain}"));
        }
    }
    super::delete(&c.rest, &format!("{}/{domain}", mappings_url(c, &x)), "delete domain mapping").await?;
    log(format!("domain mapping {domain}"));
    Ok(())
}
