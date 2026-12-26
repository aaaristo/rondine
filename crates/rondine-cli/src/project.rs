//! Finds the app crate, the deploy crate and where rondine comes from, using `cargo metadata`.

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Debug, Clone)]
pub struct Package {
    pub name: String,
    pub dir: PathBuf,
}

/// Where the app gets rondine from; generated wrappers use the same source for adapters.
#[derive(Debug, Clone)]
pub enum Source {
    /// Directory of the `rondine` crate in a checkout.
    Path(PathBuf),
    Git { url: String, rev: Option<String> },
    Registry(String),
}

impl Source {
    /// Cargo dependency spec for another crate of the rondine workspace.
    pub fn dependency(&self, crate_name: &str) -> Result<String, String> {
        Ok(match self {
            Source::Path(core_dir) => {
                let dir = core_dir.parent().map(|p| p.join(crate_name)).unwrap_or_default();
                if !dir.join("Cargo.toml").exists() {
                    return Err(format!("cannot find `{crate_name}` next to {}", core_dir.display()));
                }
                format!("{{ path = {:?} }}", dir.display().to_string())
            }
            Source::Git { url, rev: Some(rev) } => format!("{{ git = {url:?}, rev = {rev:?} }}"),
            Source::Git { url, rev: None } => format!("{{ git = {url:?} }}"),
            Source::Registry(v) => format!("\"={v}\""),
        })
    }
}

#[derive(Debug, Clone)]
pub struct Project {
    pub root: PathBuf,
    pub target_dir: PathBuf,
    pub app: Package,
    pub deploy: Package,
    pub rondine: Source,
}

fn dir_of(manifest_path: &str) -> PathBuf {
    Path::new(manifest_path).parent().map(Path::to_path_buf).unwrap_or_default()
}

fn depends_on(pkg: &Value, name: &str) -> bool {
    pkg["dependencies"]
        .as_array()
        .is_some_and(|deps| deps.iter().any(|d| d["name"] == name && d["kind"].is_null()))
}

pub fn discover(deploy_override: Option<&str>) -> Result<Project, String> {
    let out = Command::new("cargo")
        .args(["metadata", "--format-version", "1"])
        .output()
        .map_err(|e| format!("cannot run cargo: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "not inside a cargo workspace (cargo metadata failed):\n{}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let meta: Value = serde_json::from_slice(&out.stdout).map_err(|e| format!("unexpected cargo metadata output: {e}"))?;
    let root = PathBuf::from(meta["workspace_root"].as_str().unwrap_or("."));
    let target_dir = PathBuf::from(meta["target_directory"].as_str().unwrap_or("target"));
    let members: Vec<&str> = meta["workspace_members"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let packages: Vec<&Value> = meta["packages"].as_array().into_iter().flatten().collect();
    let member_pkgs: Vec<&Value> =
        packages.iter().copied().filter(|p| p["id"].as_str().is_some_and(|id| members.contains(&id))).collect();

    let candidates: Vec<&Value> = member_pkgs.iter().copied().filter(|p| depends_on(p, "rondine-deploy")).collect();
    let name_of = |p: &Value| p["name"].as_str().unwrap_or_default().to_owned();
    let deploy = match deploy_override {
        Some(name) => candidates
            .iter()
            .copied()
            .find(|p| p["name"] == name)
            .ok_or_else(|| format!("no deploy crate named `{name}` (a deploy crate depends on rondine-deploy)"))?,
        None => match candidates.as_slice() {
            [] => {
                return Err("no deploy crate found: add a binary crate that depends on rondine-deploy \
                            and calls rondine_deploy::run(..), or run `rondine init`"
                    .to_owned())
            }
            [one] => *one,
            many => {
                let cwd = std::env::current_dir().unwrap_or_default();
                many.iter()
                    .copied()
                    .find(|p| cwd.starts_with(dir_of(p["manifest_path"].as_str().unwrap_or_default())))
                    .ok_or_else(|| {
                        let names: Vec<String> = many.iter().map(|p| name_of(p)).collect();
                        format!("several deploy crates ({}); pick one with --deploy", names.join(", "))
                    })?
            }
        },
    };
    let deploy_pkg = Package { name: name_of(deploy), dir: dir_of(deploy["manifest_path"].as_str().unwrap_or_default()) };

    // the app: a path dependency of the deploy crate that depends on rondine
    let app = deploy["dependencies"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|d| d["kind"].is_null() && !d["name"].as_str().is_some_and(|n| n.starts_with("rondine")))
        .filter_map(|d| d["path"].as_str().map(PathBuf::from))
        .find_map(|path| {
            member_pkgs.iter().copied().find(|p| dir_of(p["manifest_path"].as_str().unwrap_or_default()) == path && depends_on(p, "rondine"))
        })
        .ok_or_else(|| format!("deploy crate `{}` has no path dependency on an app crate that uses rondine", deploy_pkg.name))?;
    let app_pkg = Package { name: name_of(app), dir: dir_of(app["manifest_path"].as_str().unwrap_or_default()) };

    let core = packages
        .iter()
        .find(|p| p["name"] == "rondine")
        .ok_or("the app does not depend on the rondine crate")?;
    let rondine = match core["source"].as_str() {
        None => Source::Path(dir_of(core["manifest_path"].as_str().unwrap_or_default())),
        Some(s) if s.starts_with("git+") => {
            let rest = &s[4..];
            let (url_part, rev) = match rest.split_once('#') {
                Some((u, r)) => (u, Some(r.to_owned())),
                None => (rest, None),
            };
            let url = url_part.split('?').next().unwrap_or(url_part).to_owned();
            Source::Git { url, rev }
        }
        Some(_) => Source::Registry(core["version"].as_str().unwrap_or("*").to_owned()),
    };

    Ok(Project { root, target_dir, app: app_pkg, deploy: deploy_pkg, rondine })
}
