//! Secret Manager: the secrets an app declares, and their values.

use super::leftovers::Leftovers;
use super::spec::{ManifestSpec, TargetSpec};
use super::target::{create, delete_labeled, get_opt, identity, step, Change, Clients, Step, Target};
use super::{api_err, check_owner, labels_of, Labels};
use crate::rest::enc;
use base64::Engine;
use rondine::{Error, Result};
use serde_json::json;

/// Whether a secret exists and holds an enabled version; never reads the value.
pub enum SecretStatus {
    Set,
    Missing,
}

async fn secret_has_version(c: &Clients, secret: &str) -> Result<bool> {
    let url = format!("{}/v1/{secret}/versions?filter=state:ENABLED&pageSize=1", c.apis.secretmanager);
    match c.rest.get(&url).await {
        Ok(v) => Ok(v["versions"].as_array().is_some_and(|a| !a.is_empty())),
        Err(e) if e.is_not_found() => Ok(false),
        Err(e) => Err(api_err("list secret versions")(e)),
    }
}

pub(super) async fn plan_secrets(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    for s in &m.secrets {
        let (secret, _) = x.secret(&s.name);
        let referenced = t.secret_refs.contains_key(&s.name);
        let change = match get_opt(c, &format!("{}/v1/{secret}", c.apis.secretmanager), "get secret").await? {
            Some(v) => {
                if !referenced {
                    check_owner("secret", &secret, &labels_of(&v), t)?;
                }
                if secret_has_version(c, &secret).await? {
                    Change::Keep
                } else {
                    Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, s.name))
                }
            }
            None if referenced => Change::Attention("the referenced secret does not exist".into()),
            None => Change::Create,
        };
        steps.push(step("secret", &s.name, &secret, change));
    }
    Ok(())
}

async fn ensure_secret(c: &Clients, x: &Target<'_>, name: &str) -> Result<()> {
    let (secret, _) = x.secret(name);
    match get_opt(c, &format!("{}/v1/{secret}", c.apis.secretmanager), "get secret").await? {
        Some(v) => check_owner("secret", &secret, &labels_of(&v), x.t),
        None => {
            let id = x.n.secret(name);
            let url = format!("{}/v1/projects/{}/secrets?secretId={}", c.apis.secretmanager, x.project, enc(&id));
            let body = json!({ "replication": { "automatic": {} }, "labels": Labels::of(x.t).json(&name.to_lowercase()) });
            create(c, &url, &body, "create secret").await?;
            Ok(())
        }
    }
}

pub(super) async fn apply_secrets(c: &Clients, x: &Target<'_>, m: &ManifestSpec) -> Result<()> {
    let t = x.t;
    for s in m.secrets.iter().filter(|s| !t.secret_refs.contains_key(&s.name)) {
        ensure_secret(c, x, &s.name).await?;
    }
    Ok(())
}

// ------------------------------------------------------------------ secrets

pub async fn secret_status(c: &Clients, t: &TargetSpec, name: &str) -> Result<SecretStatus> {
    let x = identity(c, t).await?;
    let (secret, _) = x.secret(name);
    Ok(if secret_has_version(c, &secret).await? { SecretStatus::Set } else { SecretStatus::Missing })
}

/// The value of a secret, for copying an encryption key to another target of the same environment.
pub async fn secret_value(c: &Clients, t: &TargetSpec, name: &str) -> Result<Option<String>> {
    use crate::secrets::{SecretManager, SecretSource};
    let x = identity(c, t).await?;
    SecretManager::new(c.rest.clone(), &c.apis.secretmanager).access(&x.secret(name).1).await
}

/// Stores a secret's value as a new version of the target's managed secret (created and
/// labeled if needed). Secrets that a target references (`secret_refs`) are managed outside
/// rondine. Returns the secret's resource name.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    let x = identity(c, t).await?;
    if let Some(r) = t.secret_refs.get(name) {
        return Err(Error::invalid(format!("target `{}` takes `{name}` from the existing secret `{r}`; set it there", t.target)));
    }
    ensure_secret(c, &x, name).await?;
    let (secret, _) = x.secret(name);
    let body = json!({ "payload": { "data": base64::engine::general_purpose::STANDARD.encode(value) } });
    c.rest.post(&format!("{}/v1/{secret}:addVersion", c.apis.secretmanager), &body).await.map_err(api_err("add secret version"))?;
    Ok(secret)
}

pub(super) async fn delete_secrets(c: &Clients, x: &Target<'_>, m: &ManifestSpec, left: &Leftovers, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    let declared = m.secrets.iter().filter(|s| !t.secret_refs.contains_key(&s.name)).map(|s| x.secret(&s.name).0);
    for secret in declared.chain(left.of("secret").into_iter().map(|id| format!("projects/{}/secrets/{id}", x.project))) {
        delete_labeled(c, t, &format!("{}/v1/{secret}", c.apis.secretmanager), "secret", &secret, log).await?;
    }
    Ok(())
}
