//! Builds, saved releases, and whether one fits an environment.

use super::env::{only_env, select, target_var, Env, Provider};
use super::secrets::without_unneeded_keys;
use super::s;
use crate::project::Project;
use crate::release::{self, Files, Release};
use crate::solution::{self, Member};
use rondine::assets::AssetSet;
use rondine::app::var_default;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Build outputs: one compile per provider used by the environment.
#[derive(Default)]
pub(super) struct Built {
    pub(super) aws: Option<rondine_aws::provision::Artifact>,
    pub(super) azure_binary: Option<Vec<u8>>,
    pub(super) gcp: Option<rondine_gcp::provision::Artifact>,
    pub(super) cloudflare: Option<rondine_cloudflare::provision::Artifact>,
    pub(super) k8s: Option<rondine_k8s::provision::app::Artifact>,
    pub(super) assets: Option<Arc<AssetSet>>,
}

/// Compiles the apps and saves the result as one release: an app alone as today, several as a project's. Returns its id.
pub(super) fn build_releases(p: &Project, apps: &[(&Member, BTreeSet<Provider>)]) -> Result<(String, std::path::PathBuf), String> {
    let mut built = Vec::new();
    for (m, providers) in apps {
        built.push(compile(&m.p, &m.d, providers)?);
    }
    let store = release::store(&p.root);
    let (id, dir) = match &built[..] {
        [one] => (one.id.clone(), one.save(&store)?),
        several => release::save_project(&store, several)?,
    };
    println!("rondine: release {id} saved in {}", dir.display());
    Ok((id, dir))
}

/// Compiles an app once for each provider.
fn compile(p: &Project, d: &Value, providers: &BTreeSet<Provider>) -> Result<Release, String> {
    // first, because a missing folder should not cost a build
    let web = d["assets"].as_str().map(|dir| crate::assets::read(&p.root, dir)).transpose()?;
    let mut out = BTreeMap::new();
    for provider in providers {
        let name = provider.name();
        let files = match provider {
            Provider::Cloudflare => {
                let mut files: Files = crate::build::cloudflare_bundle(p)?.modules.into_iter().map(|m| (m.name, m.bytes)).collect();
                if d["manifest"]["jobs"].as_array().is_some_and(|j| !j.is_empty()) {
                    files.insert(rondine_cloudflare::provision::build::PROGRAM.to_owned(), crate::build::cloudflare_container(p)?);
                }
                files
            }
            _ => Files::from([(PROGRAM.to_owned(), crate::build::binary(p, name)?)]),
        };
        out.insert(name.to_owned(), files);
    }
    if let Some(files) = web {
        out.insert(crate::assets::PROVIDER.to_owned(), files);
    }
    Ok(Release::new(d["manifest"].clone(), out))
}

/// The executable's file name inside a release.
const PROGRAM: &str = "app";

/// Turns a release into what the environment's provisioners upload.
pub(super) fn load_built(release: &Release, dir: &std::path::Path, env: &Env<'_>) -> Result<Built, String> {
    let mut built = Built::default();
    if let Some(files) = release.providers.get(crate::assets::PROVIDER) {
        built.assets = Some(Arc::new(crate::assets::from_release(files)?));
    }
    for provider in env.providers() {
        let name = provider.name();
        let missing = || format!("release {} has no {name} build; run `rondine build {}`", release.id, env.name);
        let files = release.providers.get(name).ok_or_else(missing)?;
        let program = || files.get(PROGRAM).ok_or_else(missing);
        match provider {
            Provider::Aws => built.aws = Some(crate::build::aws_artifact(program()?)),
            Provider::Azure => {
                rondine_azure::provision::check_binary(program()?).map_err(s)?;
                built.azure_binary = Some(program()?.clone());
            }
            Provider::Gcp => built.gcp = Some(rondine_gcp::provision::Artifact::from_binary(program()?).map_err(s)?),
            Provider::K8s => built.k8s = Some(rondine_k8s::provision::app::Artifact::from_binary(program()?)?),
            Provider::Cloudflare => {
                built.cloudflare = Some(rondine_cloudflare::provision::Bundle::from_dir(&dir.join(name)).map_err(s)?)
            }
        }
    }
    Ok(built)
}

/// A release may be older than the deploy crate, whose checks only cover the current app.
pub(super) fn check_release(release: &Release, app: &str, env: &Env<'_>) -> Result<(), String> {
    let id = &release.id;
    let theirs = release.manifest["app"].as_str().unwrap_or_default();
    if theirs != app {
        return Err(format!("release {id} is for app `{theirs}`, not `{app}`"));
    }
    let list = |k: &str| release.manifest[k].as_array().cloned().unwrap_or_default();
    for v in list("vars") {
        let name = v["name"].as_str().unwrap_or_default();
        let from_targets =
            !env.targets.is_empty() && env.targets.iter().all(|t| target_var(env, t, name).or(var_default(&v, t["provider"].as_str().unwrap_or_default())).is_some());
        if v["default"].is_null() && env.json["vars"][name].is_null() && !from_targets {
            return Err(format!("release {id} needs the variable `{name}`, which environment `{}` does not set", env.name));
        }
    }
    let provided = env.json["secrets"].as_array().cloned().unwrap_or_default();
    let needed = without_unneeded_keys(release.manifest.clone(), env);
    for v in needed["secrets"].as_array().into_iter().flatten() {
        if !provided.contains(&v["name"]) {
            return Err(format!("release {id} needs the secret {}, which environment `{}` does not provide", v["name"], env.name));
        }
    }
    Ok(())
}

/// `rondine build`: one release for the providers of `env`, or of every environment.
pub fn build(p: &Project, env: Option<String>, app: Option<&str>) -> Result<(), String> {
    let sol = solution::read(p, app)?;
    let mut apps = Vec::new();
    for m in sol.chosen() {
        let names: Vec<String> = match &env {
            Some(e) => vec![e.clone()],
            None => m.d["environments"].as_array().into_iter().flatten().filter_map(|e| e["name"].as_str().map(str::to_owned)).collect(),
        };
        let mut providers = BTreeSet::new();
        for name in names {
            providers.extend(select(&p.root, &m.d, &only_env(&name))?.providers());
        }
        if providers.is_empty() {
            return Err("nothing to build: only local targets".to_owned());
        }
        apps.push((m, providers));
    }
    let (id, _) = build_releases(p, &apps)?;
    let only = app.filter(|_| sol.several).map(|a| format!(" --app {a}")).unwrap_or_default();
    println!("deploy it with: rondine up <env>{only} --artifact {id}");
    Ok(())
}

pub(super) struct Manifests {
    pub(super) aws: rondine_aws::provision::ManifestSpec,
    pub(super) azure: rondine_azure::provision::ManifestSpec,
    pub(super) gcp: rondine_gcp::provision::ManifestSpec,
    pub(super) cloudflare: rondine_cloudflare::provision::ManifestSpec,
    pub(super) k8s: rondine_k8s::provision::app::ManifestSpec,
}

impl Manifests {
    pub(super) fn from_json(v: &Value) -> Result<Self, String> {
        Ok(Manifests {
            aws: rondine_aws::provision::ManifestSpec::from_json(v).map_err(s)?,
            azure: rondine_azure::provision::ManifestSpec::from_json(v).map_err(s)?,
            gcp: rondine_gcp::provision::ManifestSpec::from_json(v).map_err(s)?,
            cloudflare: rondine_cloudflare::provision::ManifestSpec::from_json(v).map_err(s)?,
            k8s: rondine_k8s::provision::app::ManifestSpec::from_json(v)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_release_must_fit_the_environment() {
        let release = |app: &str| {
            Release::new(
                serde_json::json!({ "app": app, "vars": [{ "name": "A", "default": null }, { "name": "B", "default": "b" }], "secrets": [{ "name": "S" }] }),
                BTreeMap::new(),
            )
        };
        let check = |app: &str, json: Value| {
            let env = Env { name: "e".into(), production: false, targets: vec![], leader: None, json: &json, local: false, root: Default::default() };
            check_release(&release(app), "x", &env)
        };
        let full = serde_json::json!({ "vars": { "A": "1" }, "secrets": ["S"] });
        assert_eq!(check("x", full.clone()), Ok(()));
        assert!(check("other", full).is_err());
        // a default of every target's cloud is enough
        let on = Release::new(serde_json::json!({ "app": "x", "vars": [{ "name": "A", "default": null, "on": { "aws": "1" } }] }), BTreeMap::new());
        let json = serde_json::json!({});
        let all = ["aws", "gcp"].map(|p| serde_json::json!({ "name": p, "provider": p }));
        let env = |n: usize| Env { name: "e".into(), production: false, targets: all[..n].iter().collect(), leader: None, json: &json, local: false, root: Default::default() };
        assert_eq!(check_release(&on, "x", &env(1)), Ok(()));
        assert!(check_release(&on, "x", &env(2)).unwrap_err().contains("variable `A`"));
        assert!(check("x", serde_json::json!({ "vars": {}, "secrets": ["S"] })).unwrap_err().contains("variable `A`"));
        assert!(check("x", serde_json::json!({ "vars": { "A": "1" }, "secrets": [] })).unwrap_err().contains("secret"));
    }
}
