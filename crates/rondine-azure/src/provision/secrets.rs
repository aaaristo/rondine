//! Secrets: the Key Vault and the values in it.

use super::access::{self, Access, CalledApp};
use super::permissions::{assign_role, deployer, roles};
use super::resources::{check_owner, ensure_owned, identity, tag_map, tags, Ids};
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use crate::keyvault::{secret_url, KeyVault};
use rondine::{Error, Result};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::time::Duration;

const API_VAULT: &str = "2023-07-01";

/// Whether a secret exists and holds a value; never reads the value.
pub enum SecretStatus {
    Set,
    Missing,
}

pub(super) fn vault_uri(n: &Names) -> String {
    format!("https://{}.vault.azure.net", n.key_vault())
}

/// The Key Vault secret a declared secret resolves to on this target (name or URI).
pub(super) fn secret_ref(t: &TargetSpec, n: &Names, name: &str) -> String {
    t.secret_refs.get(name).cloned().unwrap_or_else(|| n.secret(name))
}

pub(super) fn vault_body(t: &TargetSpec, tenant: &str, recover: bool) -> Value {
    let mut props = json!({
        "tenantId": tenant,
        "sku": { "family": "A", "name": "standard" },
        "enableRbacAuthorization": true,
        "enableSoftDelete": true,
        "softDeleteRetentionInDays": 7,
        "publicNetworkAccess": "Enabled"
    });
    if recover {
        props["createMode"] = json!("recover");
    }
    json!({ "location": t.region, "tags": tags(t, "secrets"), "properties": props })
}

async fn ensure_vault(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, tenant: &str) -> Result<()> {
    let path = ids.vault(n);
    let existing = ensure_owned(c, t, "key vault", &path, API_VAULT, &n.key_vault()).await?;
    let recover = existing.is_none()
        && c.arm
            .get(&format!("/subscriptions/{}/providers/Microsoft.KeyVault/locations/{}/deletedVaults/{}", ids.sub, t.region, n.key_vault()), API_VAULT)
            .await?
            .is_some();
    c.arm.put(&path, API_VAULT, &vault_body(t, tenant, recover)).await?;
    Ok(())
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, have_vault: bool, steps: &mut Vec<Step>) -> Result<()> {
    // secrets: values are never read, only whether they exist
    for sec in &m.secrets {
        let reference = secret_ref(t, n, &sec.name);
        let status = if have_vault { secret_status(c, t, &sec.name).await? } else { SecretStatus::Missing };
        let change = match status {
            SecretStatus::Set => Change::Keep,
            SecretStatus::Missing if t.secret_refs.contains_key(&sec.name) => Change::Attention("the referenced secret does not exist".into()),
            SecretStatus::Missing => Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, sec.name)),
        };
        steps.push(step("secret", &sec.name, &reference, change));
    }
    Ok(())
}

pub(super) async fn apply(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, tenant: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    // secrets
    ensure_vault(c, t, ids, n, tenant).await?;
    log(format!("key vault {}", n.key_vault()));
    if let Ok((oid, kind)) = deployer(c).await {
        // so `rondine secret set` works for whoever deploys
        assign_role(c, ids, &ids.vault(n), roles::KEY_VAULT_SECRETS_OFFICER, &oid, kind).await?;
    }
    Ok(())
}

pub(super) async fn store_call_keys(c: &Clients, t: &TargetSpec, n: &Names, called: &[CalledApp], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    // the keys for the apps it calls
    for a in called.iter().filter(|a| a.access == Access::Key) {
        let key = access::ensure_key(c, a, n).await?;
        let url = secret_url(&vault_uri(n), &access::key_secret(&a.name));
        store_secret(c, t, &access::key_secret(&a.name), &url, &key, true).await?;
        log(format!("key to call {}", a.name));
    }
    Ok(())
}

/// The key with which the app signs its calls to itself. It is made once and never leaves the vault and the app.
pub(super) async fn ensure_piece_key(c: &Clients, t: &TargetSpec, n: &Names, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let name = crate::platform::PIECE_SECRET;
    if m.pieces.is_empty() {
        return Ok(());
    }
    let (kv, url) = (vault_client(c), secret_url(&vault_uri(n), name));
    // a new role assignment takes up to a few minutes to apply; never replace a key that only can't be read yet
    let mut tries = 0;
    let have = loop {
        match kv.describe(&url).await {
            Err(e) if tries < 24 && (e.message().contains("access denied") || e.message().contains("HTTP 403")) => {
                tries += 1;
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
            found => break found?.is_some(),
        }
    };
    if !have {
        store_secret(c, t, name, &url, &crate::util::hex(&crate::util::random_bytes::<32>()), false).await?;
        log("key for fan-outs".to_owned());
    }
    Ok(())
}

// ------------------------------------------------------------------ secrets

fn vault_client(c: &Clients) -> KeyVault {
    KeyVault::new(c.http.clone(), c.credential.clone())
}

pub async fn secret_status(c: &Clients, t: &TargetSpec, name: &str) -> Result<SecretStatus> {
    let n = Names::new(t);
    if !t.secret_refs.contains_key(name) {
        let ids = Ids::new(&identity(c, t).await?, &n);
        if c.arm.get(&ids.vault(&n), API_VAULT).await?.is_none() {
            return Ok(SecretStatus::Missing); // never deployed, so there is no address to ask
        }
    }
    let url = secret_url(&vault_uri(&n), &secret_ref(t, &n, name));
    match vault_client(c).describe(&url).await {
        Ok(Some(_)) => Ok(SecretStatus::Set),
        Ok(None) => Ok(SecretStatus::Missing),
        Err(e) => Err(e),
    }
}

/// The value of a secret, for copying an encryption key to another target of the same environment.
pub async fn secret_value(c: &Clients, t: &TargetSpec, name: &str) -> Result<Option<String>> {
    let n = Names::new(t);
    vault_client(c).get(&secret_url(&vault_uri(&n), &secret_ref(t, &n, name))).await
}

/// Stores a secret's value in the target's Key Vault (the vault must exist: run `up` first).
/// Secrets that a target references (`secret_ref`) are managed outside rondine.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    let account = identity(c, t).await?;
    if let Some(r) = t.secret_refs.get(name) {
        return Err(Error::invalid(format!("target `{}` takes `{name}` from the existing secret `{r}`; set it there", t.target)));
    }
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    let vault = c
        .arm
        .get(&ids.vault(&n), API_VAULT)
        .await?
        .ok_or_else(|| Error::invalid(format!("target `{}` has no key vault yet; run `rondine up` first", t.target)))?;
    check_owner("key vault", &n.key_vault(), &tag_map(&vault), t)?;
    let (oid, kind) = deployer(c).await?;
    assign_role(c, &ids, &ids.vault(&n), roles::KEY_VAULT_SECRETS_OFFICER, &oid, kind).await?;
    let url = secret_url(&vault_uri(&n), &n.secret(name));
    store_secret(c, t, name, &url, value, false).await
}

/// Writes a secret of this target. `only_if_new`: not if it already has this value.
pub(super) async fn store_secret(c: &Clients, t: &TargetSpec, name: &str, url: &str, value: &str, only_if_new: bool) -> Result<String> {
    let kv = vault_client(c);
    let pairs: Vec<(String, String)> = tags(t, name)
        .as_object()
        .map(|m: &Map<String, Value>| m.iter().map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_owned())).collect())
        .unwrap_or_default();
    // a new role assignment takes up to a few minutes to apply to the data plane
    let mut last = None;
    for _ in 0..24 {
        match kv.describe(url).await {
            Ok(Some(existing)) => {
                let tags: HashMap<String, String> =
                    existing.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect();
                check_owner("secret", &Names::new(t).secret(name), &tags, t)?;
                if only_if_new && kv.get(url).await?.as_deref() == Some(value) {
                    return Ok(url.to_owned());
                }
            }
            Ok(None) => {}
            Err(e) if e.message().contains("access denied") || e.message().contains("HTTP 403") => {
                last = Some(e);
                tokio::time::sleep(Duration::from_secs(10)).await;
                continue;
            }
            Err(e) => return Err(e),
        }
        return kv.set(url, value, &pairs).await;
    }
    Err(last.unwrap_or_else(|| Error::unavailable("Key Vault did not accept the secret")))
}
