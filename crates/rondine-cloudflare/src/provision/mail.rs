//! Emails that arrive: the routing rules that lead them to a Worker, and the generated Worker that gives them to an
//! app on another cloud. See `docs/design/receiving-email.md`.
//!
//! Turning on Email Routing for a domain, and with it its MX records, is up to a person: they decide where all
//! emails of the domain go.

use super::api::Part;
use super::domain::{zone_for, Zone};
use super::function::{script, upload};
use super::script::{check_owner, marker_with_mail, metadata, Deployment, ScriptBinding};
use super::spec::{fit, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use rondine::{Error, ErrorKind, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// The Worker. Its settings are its bindings: `ORIGIN`, and the secret `SECRET`.
pub const WORKER: &str = include_str!("mail.js");

fn domain_of(address: &str) -> &str {
    address.rsplit_once('@').map_or("", |(_, d)| d)
}

/// A rule for an address, as far as it matters here.
struct Rule {
    id: String,
    enabled: bool,
    /// The Worker it leads to, if it does.
    worker: Option<String>,
}

fn allowed<T>(found: Result<T>) -> Result<T> {
    found.map_err(|e| match e.kind() {
        ErrorKind::Invalid if e.message().contains(": 403") || e.message().contains(": 401") => {
            Error::invalid(format!("{}. An app with mailboxes also needs the permission Email Routing Rules Write for the domain", e.message()))
        }
        _ => e,
    })
}

/// The rule for exactly this address.
async fn rule(c: &Clients, zone: &Zone, address: &str) -> Result<Option<Rule>> {
    let all = allowed(c.api.for_emails()?.list(&format!("/zones/{}/email/routing/rules", zone.id)).await)?;
    let about = |r: &&Value| r["matchers"].as_array().into_iter().flatten().any(|m| m["type"] == "literal" && m["value"].as_str().is_some_and(|v| v.eq_ignore_ascii_case(address)));
    let Some(r) = all.iter().find(about) else { return Ok(None) };
    let actions: Vec<&Value> = r["actions"].as_array().into_iter().flatten().collect();
    let worker = match &actions[..] {
        [a] if a["type"] == "worker" => a["value"][0].as_str().map(str::to_owned),
        _ => None,
    };
    let id = r["id"].as_str().or(r["tag"].as_str()).ok_or_else(|| Error::unavailable("Cloudflare: an email rule without an ID"))?;
    Ok(Some(Rule { id: id.to_owned(), enabled: r["enabled"] != false, worker }))
}

fn taken(mailbox: &str) -> Error {
    Error::conflict(format!("the address of the mailbox `{mailbox}` has another email routing rule, which Rondine doesn't change"))
}

/// The addresses in `old` that aren't wanted anymore, and still lead to the Worker.
pub(super) async fn stale(c: &Clients, account: Option<&str>, script: &str, want: &[(String, String)], old: &[String]) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for address in old.iter().filter(|a| !want.iter().any(|(_, w)| w == *a)) {
        if our_rule(c, account, script, address).await?.is_some() {
            out.push(address.clone());
        }
    }
    Ok(out)
}

/// The zone and the ID of the rule for this address, if it leads to the Worker.
async fn our_rule(c: &Clients, account: Option<&str>, script: &str, address: &str) -> Result<Option<(Zone, String)>> {
    let zone = match zone_for(c, account, domain_of(address)).await {
        // the rules went with the zone
        Err(e) if e.kind() == ErrorKind::Invalid => return Ok(None),
        zone => zone?,
    };
    let ours = rule(c, &zone, address).await?.filter(|r| r.worker.as_deref() == Some(script));
    Ok(ours.map(|r| (zone, r.id)))
}

/// Read-only: the steps for mailboxes with their addresses. `old` are those of the deployed app.
pub(super) async fn plan_rules(c: &Clients, account: Option<&str>, script: &str, want: &[(String, String)], old: &[String]) -> Result<Vec<Step>> {
    let mut steps = Vec::new();
    for (mailbox, address) in want {
        let change = match zone_for(c, account, domain_of(address)).await {
            Err(e) if e.kind() == ErrorKind::Invalid => Change::Attention(e.message().to_owned()),
            Err(e) => return Err(e),
            Ok(zone) => match rule(c, &zone, address).await? {
                None => Change::Create,
                Some(r) if r.worker.as_deref() != Some(script) => Change::Attention("has another email routing rule, which Rondine doesn't change".into()),
                Some(r) if r.enabled => Change::Keep,
                Some(_) => Change::Update("turn the rule on".into()),
            },
        };
        steps.push(step("mailbox", mailbox, address, change));
    }
    let gone = stale(c, account, script, want, old).await?;
    steps.extend(gone.iter().map(|address| step("mailbox", "no longer declared", address, Change::Delete)));
    Ok(steps)
}

/// Errors that must stop `up` before it changes anything.
pub(super) async fn check_rules(c: &Clients, account: Option<&str>, script: &str, want: &[(String, String)]) -> Result<()> {
    for (mailbox, address) in want {
        let zone = zone_for(c, account, domain_of(address)).await?;
        if rule(c, &zone, address).await?.is_some_and(|r| r.worker.as_deref() != Some(script)) {
            return Err(taken(mailbox));
        }
    }
    Ok(())
}

/// Leads the addresses to the Worker, and no longer those in `old` that aren't wanted anymore.
pub(super) async fn ensure_rules(c: &Clients, account: Option<&str>, script: &str, want: &[(String, String)], old: &[String], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for (mailbox, address) in want {
        let zone = zone_for(c, account, domain_of(address)).await?;
        let path = format!("/zones/{}/email/routing/rules", zone.id);
        let body = json!({
            "name": format!("rondine: {script}, {mailbox}"),
            "enabled": true,
            "matchers": [{ "type": "literal", "field": "to", "value": address }],
            "actions": [{ "type": "worker", "value": [script] }],
        });
        match rule(c, &zone, address).await? {
            Some(r) if r.worker.as_deref() != Some(script) => return Err(taken(mailbox)),
            Some(r) if r.enabled => continue,
            Some(r) => allowed(c.api.for_emails()?.put(&format!("{path}/{}", r.id), &body).await)?,
            None => allowed(c.api.for_emails()?.post(&path, &body).await)?,
        };
        log(format!("mailbox {mailbox}"));
    }
    let gone: Vec<String> = old.iter().filter(|a| !want.iter().any(|(_, w)| w == *a)).cloned().collect();
    remove_rules(c, account, script, &gone, log).await
}

/// Removes the rules for these addresses, if they still lead to the Worker.
pub(super) async fn remove_rules(c: &Clients, account: Option<&str>, script: &str, addresses: &[String], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for address in addresses {
        if let Some((zone, id)) = our_rule(c, account, script, address).await? {
            allowed(c.api.for_emails()?.delete(&format!("/zones/{}/email/routing/rules/{id}", zone.id)).await)?;
            log("mailbox (removed)".to_owned());
        }
    }
    Ok(())
}

/// The generated Worker of an app on another cloud.
#[derive(Debug, Clone)]
pub struct Relay {
    pub app: String,
    pub env: String,
    pub target: String,
    pub suffix: Option<String>,
    /// The account with the zones of all addresses.
    pub account: String,
    /// Each mailbox with its address.
    pub mailboxes: Vec<(String, String)>,
}

/// The account with the zones of these addresses. `only` is the one to use, if the target names one.
pub async fn account_of(c: &Clients, only: Option<&str>, mailboxes: &[(String, String)]) -> Result<String> {
    let mut found: Option<String> = None;
    for (mailbox, address) in mailboxes {
        let zone = zone_for(c, only, domain_of(address)).await?;
        if found.as_ref().is_some_and(|f| *f != zone.account) {
            return Err(Error::invalid(format!("the domain of the mailbox `{mailbox}` is in another Cloudflare account than that of the others")));
        }
        found = Some(zone.account);
    }
    found.ok_or_else(|| Error::internal("no mailbox has an address"))
}

impl Relay {
    fn owner(&self) -> TargetSpec {
        TargetSpec { app: self.app.clone(), env: self.env.clone(), target: self.target.clone(), suffix: self.suffix.clone(), ..Default::default() }
    }
    pub fn script(&self) -> String {
        fit(&format!("{}-mail", Names::new(&self.owner()).base), 63)
    }
    /// Says whether the Worker has to be uploaded again. The secret isn't in it.
    fn code(origin: &str) -> String {
        Sha256::digest(format!("{WORKER}\n{origin}")).iter().take(8).map(|b| format!("{b:02x}")).collect()
    }
    async fn deployed(&self, c: &Clients) -> Result<Option<Deployment>> {
        let name = self.script();
        match script(c, &self.account, &name).await? {
            Some(s) => check_owner(&self.owner(), &name, s.deployment.as_deref()).map(Some),
            None => Ok(None),
        }
    }

    /// Read-only: what `apply` would do. `origin` is the app's address, `None` until it has one.
    pub async fn plan(&self, c: &Clients, origin: Option<&str>) -> Result<Vec<Step>> {
        let (name, have) = (self.script(), self.deployed(c).await?);
        let change = match &have {
            None => Change::Create,
            Some(d) if origin.is_some_and(|o| d.code == Self::code(o)) => Change::Keep,
            Some(_) => Change::Update("another version".into()),
        };
        let mut steps = vec![step("mail", "worker", &name, change)];
        let old = have.map(|d| d.mail).unwrap_or_default();
        steps.extend(plan_rules(c, Some(&self.account), &name, &self.mailboxes, &old).await?);
        Ok(steps)
    }

    /// Errors that must stop `up` before it changes anything.
    pub async fn check(&self, c: &Clients) -> Result<()> {
        self.deployed(c).await?;
        check_rules(c, Some(&self.account), &self.script(), &self.mailboxes).await
    }

    /// Uploads the Worker, then leads the emails to it. The app has to know its mailboxes and `secret` already.
    pub async fn apply(&self, c: &Clients, origin: &str, secret: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
        self.check(c).await?;
        let (name, old) = (self.script(), self.deployed(c).await?.map(|d| d.mail).unwrap_or_default());
        let old = stale(c, Some(&self.account), &name, &self.mailboxes, &old).await?;
        let all: Vec<String> = self.mailboxes.iter().map(|(_, a)| a.clone()).chain(old.iter().cloned()).collect();
        let bindings = [ScriptBinding::PlainText { name: "ORIGIN".into(), text: origin.to_owned() }, marker_with_mail(&self.owner(), &Self::code(origin), "", false, all)];
        let mut meta = metadata("mail.js", &bindings, None);
        // only what the Worker writes itself, which has no address
        meta["observability"] = json!({ "enabled": true, "logs": { "enabled": true, "invocation_logs": false } });
        meta["bindings"].as_array_mut().ok_or_else(|| Error::internal("no bindings"))?.push(json!({ "type": "secret_text", "name": "SECRET", "text": secret }));
        let parts = [Part { name: "mail.js".into(), content_type: "application/javascript+module".into(), bytes: WORKER.into() }];
        upload(c, &self.account, &name, &meta, &parts).await?;
        log(format!("worker {name}"));
        ensure_rules(c, Some(&self.account), &name, &self.mailboxes, &old, log).await
    }

    /// Removes the rules, then the Worker.
    pub async fn remove(&self, c: &Clients, log: &(dyn Fn(String) + Sync)) -> Result<()> {
        let Some(d) = self.deployed(c).await? else { return Ok(()) };
        let name = self.script();
        remove_rules(c, Some(&self.account), &name, &d.mail, log).await?;
        c.api.delete(&format!("/accounts/{}/workers/scripts/{name}?force=true", self.account)).await?;
        log(format!("worker {name} (removed)"));
        Ok(())
    }
}

#[cfg(test)]
#[path = "mail_tests.rs"]
mod tests;
