//! The environment and the targets that a command is about.

use super::Selection;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Provider {
    Aws,
    Azure,
    Gcp,
    Cloudflare,
    K8s,
}

impl Provider {
    pub(super) fn name(self) -> &'static str {
        match self {
            Provider::Aws => "aws",
            Provider::Azure => "azure",
            Provider::Gcp => "gcp",
            Provider::Cloudflare => "cloudflare",
            Provider::K8s => "k8s",
        }
    }

    pub(super) fn of(t: &Value) -> Result<Self, String> {
        match t["provider"].as_str() {
            Some("aws") => Ok(Provider::Aws),
            Some("azure") => Ok(Provider::Azure),
            Some("gcp") => Ok(Provider::Gcp),
            Some("cloudflare") => Ok(Provider::Cloudflare),
            Some("k8s") => Ok(Provider::K8s),
            Some(other) => Err(format!(
                "target `{}` uses {other}, which has no adapter yet",
                t["name"].as_str().unwrap_or("?")
            )),
            None => Err("target without a provider".to_owned()),
        }
    }
}

pub(super) struct Env<'a> {
    pub(super) name: String,
    pub(super) production: bool,
    pub(super) targets: Vec<&'a Value>,
    pub(super) leader: Option<String>,
    pub(super) json: &'a Value,
    pub(super) local: bool,
    /// The project's folder, for the tools in it.
    pub(super) root: std::path::PathBuf,
}

impl Env<'_> {
    /// What to do with the data lock: on for production, off if the code allows it, else as it is.
    pub(super) fn lock_data(&self) -> Option<bool> {
        if self.json["allow_data_deletion"] == true {
            Some(false)
        } else {
            self.production.then_some(true)
        }
    }

    pub(super) fn providers(&self) -> BTreeSet<Provider> {
        self.targets.iter().filter_map(|t| Provider::of(t).ok()).collect()
    }
}

pub(super) fn strings(v: &Value) -> BTreeMap<String, String> {
    v.as_object()
        .map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect())
        .unwrap_or_default()
}

pub(super) fn select<'a>(root: &std::path::Path, d: &'a Value, sel: &Selection) -> Result<Env<'a>, String> {
    let errors: Vec<&str> = d["errors"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    if !errors.is_empty() {
        return Err(format!("the topology has problems (see `rondine describe`):\n  - {}", errors.join("\n  - ")));
    }
    let name = sel
        .env
        .clone()
        .or_else(|| d["default_env"].as_str().map(str::to_owned))
        .ok_or("no environment given and no default declared")?;
    let e = d["environments"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|e| e["name"] == name.as_str())
        .ok_or_else(|| format!("no environment named `{name}`"))?;
    let all: Vec<&Value> = e["targets"].as_array().into_iter().flatten().collect();
    let local = all.iter().all(|t| t["provider"] == "local");
    let mut targets = Vec::new();
    for t in &all {
        if sel.target.as_deref().is_some_and(|only| Some(only) != t["name"].as_str()) {
            continue;
        }
        if !local {
            Provider::of(t)?;
        }
        targets.push(*t);
    }
    if targets.is_empty() {
        return Err(format!("no matching target in environment `{name}`"));
    }
    let leader = e["leader"]
        .as_array()
        .and_then(|l| l.first())
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| (all.len() == 1).then(|| all[0]["name"].as_str().unwrap_or_default().to_owned()));
    Ok(Env { name, production: e["production"] == true, targets, leader, json: e, local, root: root.to_owned() })
}

/// A `Selection` that only names an environment.
pub(super) fn only_env(name: &str) -> Selection {
    Selection { app: None, env: Some(name.to_owned()), target: None }
}

/// What the target has instead of the environment's value.
pub(super) fn target_var<'a>(env: &'a Env<'_>, t: &Value, var: &str) -> Option<&'a str> {
    env.json["extension_vars"][t["name"].as_str().unwrap_or_default()][var].as_str()
}
