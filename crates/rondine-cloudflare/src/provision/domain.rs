//! Custom Domains of Workers, for an app's own Worker and for [`super::front`]. Cloudflare makes the DNS record and
//! the certificate. See `docs/design/custom-domains.md`.

use super::target::{step, Change, Clients, Step};
use rondine::front::{zones, Record, RecordState, SENDS};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::time::Duration;

/// The zone of a domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Zone {
    pub id: String,
    pub name: String,
    pub account: String,
    /// The zone's own name servers.
    pub servers: Vec<String>,
}

/// The closest active zone for `domain`, in `account` or in any that the sign-in reaches.
pub async fn find_zone(c: &Clients, account: Option<&str>, domain: &str) -> Result<Option<Zone>> {
    let only = account.map(|a| format!("&account.id={a}")).unwrap_or_default();
    for name in zones(domain) {
        let found = c.api.list(&format!("/zones?name={name}&status=active{only}")).await?;
        // other types only have their DNS elsewhere, so a Custom Domain can't work there
        for z in found.iter().filter(|z| z["type"].as_str().is_none_or(|t| t == "full")) {
            let (Some(id), Some(at)) = (z["id"].as_str(), z["account"]["id"].as_str().or(account)) else { continue };
            if account.is_none_or(|a| a == at) {
                let servers = z["name_servers"].as_array().into_iter().flatten().filter_map(|s| s.as_str().map(str::to_owned)).collect();
                return Ok(Some(Zone { id: id.to_owned(), name: name.to_owned(), account: at.to_owned(), servers }));
            }
        }
    }
    Ok(None)
}

pub(super) fn no_zone(account: Option<&str>, domain: &str) -> String {
    let place = account.map_or("this Cloudflare sign-in".to_owned(), |a| format!("Cloudflare account {a}"));
    format!("no active zone for {domain} in {place}; add the zone there first, or allow the sign-in to read zones")
}

pub(super) async fn zone_for(c: &Clients, account: Option<&str>, domain: &str) -> Result<Zone> {
    find_zone(c, account, domain).await?.ok_or_else(|| Error::invalid(no_zone(account, domain)))
}

/// The Custom Domain with this name, whichever Worker has it.
pub(super) async fn custom_domain(c: &Clients, account: &str, domain: &str) -> Result<Option<Value>> {
    let have = c.api.get(&format!("/accounts/{account}/workers/domains?hostname={domain}")).await?.unwrap_or(Value::Null);
    Ok(have.as_array().into_iter().flatten().find(|d| d["hostname"] == domain).cloned())
}

/// The record, for the preview: Cloudflare makes it with the Custom Domain.
pub(super) fn record(domain: &str, state: RecordState) -> Record {
    Record::new("proxied", domain, Some("by Cloudflare".into()), SENDS, state)
}

/// The step for `domain`, and the state of its DNS record.
pub(super) async fn plan_attach(c: &Clients, zone: Option<&Zone>, account: Option<&str>, script: &str, domain: &str) -> Result<(Step, RecordState)> {
    let Some(zone) = zone else {
        return Ok((step("domain", "custom domain", domain, Change::Attention(no_zone(account, domain))), RecordState::AddIt));
    };
    let (change, state) = match custom_domain(c, &zone.account, domain).await? {
        None => (Change::Create, RecordState::Added),
        Some(d) if d["service"] == script => (Change::Keep, RecordState::Present),
        Some(d) => {
            let other = format!("Worker {}", d["service"].as_str().unwrap_or("?"));
            (Change::Attention(format!("belongs to {other}, which Rondine doesn't change")), RecordState::Conflict(other))
        }
    };
    Ok((step("domain", "custom domain", domain, change), state))
}

/// The preview of the app's own Worker.
pub(super) async fn plan_domain(c: &Clients, account: &str, script: &str, want: Option<&str>, old: Option<&str>, steps: &mut Vec<Step>) -> Result<Vec<Record>> {
    if let Some(old) = old.filter(|old| want != Some(*old)) {
        steps.push(step("domain", "no longer declared", old, Change::Delete));
    }
    let Some(domain) = want else { return Ok(Vec::new()) };
    let zone = find_zone(c, Some(account), domain).await?;
    let (step, state) = plan_attach(c, zone.as_ref(), Some(account), script, domain).await?;
    steps.push(step);
    Ok(if zone.is_some() { vec![record(domain, state)] } else { Vec::new() })
}

/// Gives `domain` to the Worker. One that another Worker has stays there.
pub(super) async fn attach(c: &Clients, zone: &Zone, script: &str, domain: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    match custom_domain(c, &zone.account, domain).await? {
        Some(d) if d["service"] == script => return Ok(()),
        Some(d) => return Err(Error::conflict(format!("{domain} belongs to Worker {}; refusing to take it", d["service"]))),
        None => {}
    }
    let body = json!({ "hostname": domain, "service": script, "zone_id": zone.id, "zone_name": zone.name });
    // without the options that would replace a DNS record or another Worker's domain
    c.api.put(&format!("/accounts/{}/workers/domains", zone.account), &body).await?;
    log(format!("custom domain {domain}"));
    wait_for_name(&zone.servers, domain).await;
    Ok(())
}

/// Until the zone's own name servers know `domain`, or for a minute. Whoever asks for a name too early is told that it
/// doesn't exist, and every resolver on the way remembers that, for 30 minutes at Cloudflare. The zone's servers don't.
async fn wait_for_name(servers: &[String], domain: &str) {
    for _ in 0..30 {
        let mut heard = false;
        for server in servers {
            let Some(at) = tokio::net::lookup_host((server.as_str(), 53)).await.ok().and_then(|mut a| a.find(SocketAddr::is_ipv4)) else { continue };
            match knows(at, domain).await {
                Some(true) => return,
                Some(false) => heard = true,
                None => {}
            }
        }
        if !heard {
            // some networks only let their own resolver ask
            return;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Asks one name server whether `domain` has an address. `None` without an answer.
async fn knows(server: SocketAddr, domain: &str) -> Option<bool> {
    let id = [0x52, 0x6e];
    // one question, type A, class IN
    let mut question = vec![id[0], id[1], 0, 0, 0, 1, 0, 0, 0, 0, 0, 0];
    for label in domain.split('.') {
        question.push(u8::try_from(label.len()).ok()?);
        question.extend(label.as_bytes());
    }
    question.extend([0, 0, 1, 0, 1]);
    let socket = tokio::net::UdpSocket::bind("0.0.0.0:0").await.ok()?;
    socket.connect(server).await.ok()?;
    let mut answer = [0; 1500];
    for _ in 0..2 {
        socket.send(&question).await.ok()?;
        if let Ok(Ok(n)) = tokio::time::timeout(Duration::from_secs(3), socket.recv(&mut answer)).await {
            return (n >= 12 && answer[..2] == id).then(|| answer[6..8] != [0, 0]);
        }
    }
    None
}

/// Takes `domain` from the Worker, if it still has it.
pub(super) async fn detach(c: &Clients, account: &str, script: &str, domain: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let Some(d) = custom_domain(c, account, domain).await?.filter(|d| d["service"] == script) else { return Ok(()) };
    let id = d["id"].as_str().ok_or_else(|| Error::unavailable("Cloudflare: a custom domain without an ID"))?;
    c.api.delete(&format!("/accounts/{account}/workers/domains/{id}")).await?;
    log(format!("custom domain {domain} (removed)"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn asks_a_name_server() {
        for (answers, want) in [(0u8, Some(false)), (2, Some(true))] {
            let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let at = server.local_addr().unwrap();
            tokio::spawn(async move {
                let mut buf = [0; 512];
                let (n, from) = server.recv_from(&mut buf).await.unwrap();
                assert_eq!(&buf[12..n], b"\x03app\x07example\x03com\0\0\x01\0\x01");
                buf[7] = answers;
                server.send_to(&buf[..n], from).await.unwrap();
            });
            assert_eq!(knows(at, "app.example.com").await, want);
        }
    }
}
