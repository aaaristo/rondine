//! The secrets of the Worker, with the presigning key.

use super::function::script;
use super::script::check_owner;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{identity, step, Change, Clients, Step};
use crate::bindings::SIGNING_KEY_BINDING;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeSet;

/// Whether a secret has a value; never reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecretStatus {
    Set,
    Missing,
}

pub(super) async fn secrets(c: &Clients, account: &str, script: &str) -> Result<BTreeSet<String>> {
    let v = c.api.get(&format!("/accounts/{account}/workers/scripts/{script}/secrets")).await?.unwrap_or(Value::Null);
    Ok(v.as_array().map(|a| a.iter().filter_map(|s| s["name"].as_str().map(str::to_owned)).collect()).unwrap_or_default())
}

pub(super) fn check_refs(t: &TargetSpec) -> Result<()> {
    if let Some(name) = t.secret_refs.keys().next() {
        return Err(Error::invalid(format!(
            "target `{}` references an existing secret for `{name}`; Cloudflare targets keep secrets on the Worker, set it with `rondine secret set`",
            t.target
        )));
    }
    Ok(())
}

/// The secrets' part of `plan`: values are never read, only whether they exist.
pub(super) fn plan_secrets(t: &TargetSpec, m: &ManifestSpec, script_name: &str, have_secrets: &BTreeSet<String>, steps: &mut Vec<Step>) {
    steps.push(step(
        "secret",
        "presigning key",
        SIGNING_KEY_BINDING,
        if have_secrets.contains(SIGNING_KEY_BINDING) { Change::Keep } else { Change::Create },
    ));
    for sec in &m.secrets {
        let change = if have_secrets.contains(&sec.name) {
            Change::Keep
        } else {
            Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, sec.name))
        };
        steps.push(step("secret", &sec.name, &format!("{script_name}/{}", sec.name), change));
    }
}

/// Makes the presigning key, once.
pub(super) async fn ensure_signing_key(c: &Clients, account: &str, script_name: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if !secrets(c, account, script_name).await?.contains(SIGNING_KEY_BINDING) {
        c.api
            .put(
                &format!("/accounts/{account}/workers/scripts/{script_name}/secrets"),
                &json!({ "name": SIGNING_KEY_BINDING, "text": random_hex(32), "type": "secret_text" }),
            )
            .await?;
        log("secret presigning key".into());
    }
    Ok(())
}

pub(super) fn random_hex(bytes: usize) -> String {
    let mut b = vec![0u8; bytes];
    getrandom::getrandom(&mut b).expect("OS randomness");
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub async fn secret_status(c: &Clients, t: &TargetSpec, name: &str) -> Result<SecretStatus> {
    let account = identity(c, t).await?;
    let script_name = Names::new(t).script();
    if script(c, &account, &script_name).await?.is_none() {
        return Ok(SecretStatus::Missing);
    }
    Ok(if secrets(c, &account, &script_name).await?.contains(name) { SecretStatus::Set } else { SecretStatus::Missing })
}

/// Stores a secret on the target's Worker. Workers secrets belong to a script, so the
/// target must be deployed first (`rondine up`); the value survives later deploys.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    check_refs(t)?;
    let account = identity(c, t).await?;
    if name.starts_with("RONDINE_") && !rondine::encrypted::is_key_name(name) {
        return Err(Error::invalid(format!("`{name}` is reserved for rondine")));
    }
    let script_name = Names::new(t).script();
    let state = script(c, &account, &script_name)
        .await?
        .ok_or_else(|| Error::invalid(format!("Worker `{script_name}` does not exist yet; run `rondine up {}` first", t.env)))?;
    check_owner(t, &script_name, state.deployment.as_deref())?;
    c.api
        .put(
            &format!("/accounts/{account}/workers/scripts/{script_name}/secrets"),
            &json!({ "name": name, "text": value, "type": "secret_text" }),
        )
        .await?;
    Ok(format!("{script_name}/{name}"))
}
