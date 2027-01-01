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
    /// `reference` is what the app asked for, if anything: `("branch" | "tag" | "rev", value)`.
    /// Wrappers must ask for the same thing: cargo treats `git = url` and `git = url, rev = ..` as
    /// two sources, even at the same commit. The exact commit comes from the copied `Cargo.lock`.
    Git { url: String, reference: Option<(String, String)> },
    Registry(String),
}

impl Source {
    /// From cargo's form: `<url>[?branch=..|?tag=..|?rev=..]#<commit>`.
    fn from_git(source: &str) -> Source {
        let spec = source.split('#').next().unwrap_or(source);
        let (url, query) = spec.split_once('?').unwrap_or((spec, ""));
        let reference = query
            .split('&')
            .filter_map(|q| q.split_once('='))
            .find(|(k, _)| matches!(*k, "branch" | "tag" | "rev"))
            .map(|(k, v)| (k.to_owned(), v.replace("%2F", "/")));
        Source::Git { url: url.to_owned(), reference }
    }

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
            Source::Git { url, reference: Some((kind, value)) } => format!("{{ git = {url:?}, {kind} = {value:?} }}"),
            Source::Git { url, reference: None } => format!("{{ git = {url:?} }}"),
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

fn metadata() -> Result<Value, String> {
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
    serde_json::from_slice(&out.stdout).map_err(|e| format!("unexpected cargo metadata output: {e}"))
}

fn members(meta: &Value) -> Vec<&Value> {
    let members: Vec<&str> = meta["workspace_members"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    meta["packages"].as_array().into_iter().flatten().filter(|p| p["id"].as_str().is_some_and(|id| members.contains(&id))).collect()
}

/// The deploy crate of an app has the app as a dependency. One without describes clusters.
fn app_of<'a>(deploy: &Value, members: &[&'a Value]) -> Option<&'a Value> {
    deploy["dependencies"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|d| d["kind"].is_null() && !d["name"].as_str().is_some_and(|n| n.starts_with("rondine")))
        .filter_map(|d| d["path"].as_str().map(PathBuf::from))
        .find_map(|path| members.iter().copied().find(|p| dir_of(p["manifest_path"].as_str().unwrap_or_default()) == path && depends_on(p, "rondine")))
}

/// The workspace and the name of the deploy crate that describes clusters.
pub fn discover_clusters(deploy_override: Option<&str>) -> Result<(PathBuf, String), String> {
    let meta = metadata()?;
    let all = members(&meta);
    let names: Vec<&str> = all.iter().filter(|p| depends_on(p, "rondine-deploy") && app_of(p, &all).is_none()).filter_map(|p| p["name"].as_str()).collect();
    let name = match (deploy_override, names.as_slice()) {
        (Some(n), _) if names.contains(&n) => n,
        (Some(n), _) => return Err(format!("no crate `{n}` that describes clusters (it depends on rondine-deploy, and on no app)")),
        (None, [one]) => one,
        (None, []) => {
            return Err("no crate describes a cluster: add a binary crate that depends on rondine-deploy, without an app, \
                        and calls rondine_deploy::run_clusters([..]). `--local` needs none"
                .to_owned())
        }
        (None, many) => return Err(format!("several crates describe clusters ({}); pick one with --deploy", many.join(", "))),
    };
    Ok((PathBuf::from(meta["workspace_root"].as_str().unwrap_or(".")), name.to_owned()))
}

pub fn discover(deploy_override: Option<&str>) -> Result<Project, String> {
    let meta = metadata()?;
    let root = PathBuf::from(meta["workspace_root"].as_str().unwrap_or("."));
    let target_dir = PathBuf::from(meta["target_directory"].as_str().unwrap_or("target"));
    let packages: Vec<&Value> = meta["packages"].as_array().into_iter().flatten().collect();
    let member_pkgs = members(&meta);

    let deploys: Vec<&Value> = member_pkgs.iter().copied().filter(|p| depends_on(p, "rondine-deploy")).collect();
    // without one that has an app, the error below says what is missing
    let with_app: Vec<&Value> = deploys.iter().copied().filter(|p| app_of(p, &member_pkgs).is_some()).collect();
    let candidates = if with_app.is_empty() { deploys } else { with_app };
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
    let app = app_of(deploy, &member_pkgs)
        .ok_or_else(|| format!("deploy crate `{}` has no path dependency on an app crate that uses rondine", deploy_pkg.name))?;
    let app_pkg = Package { name: name_of(app), dir: dir_of(app["manifest_path"].as_str().unwrap_or_default()) };

    let core = packages
        .iter()
        .find(|p| p["name"] == "rondine")
        .ok_or("the app does not depend on the rondine crate")?;
    let rondine = match core["source"].as_str() {
        None => Source::Path(dir_of(core["manifest_path"].as_str().unwrap_or_default())),
        Some(s) if s.starts_with("git+") => {
            Source::from_git(&s[4..])
        }
        Some(_) => Source::Registry(core["version"].as_str().unwrap_or("*").to_owned()),
    };

    Ok(Project { root, target_dir, app: app_pkg, deploy: deploy_pkg, rondine })
}

/// Starts a wrapper from the workspace lockfile, so it builds the exact same dependency versions;
/// again whenever the workspace lockfile is newer (after `cargo update`, for example).
pub fn seed_lockfile(root: &Path, wrapper: &Path) {
    let (from, to) = (root.join("Cargo.lock"), wrapper.join("Cargo.lock"));
    let modified = |p: &Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
    if modified(&to).is_none() || modified(&from) > modified(&to) {
        let _ = std::fs::copy(from, to);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_dependencies_keep_the_reference_the_app_uses() {
        let dep = |s: &str| Source::from_git(s).dependency("rondine-local").unwrap();
        assert_eq!(dep("https://x.dev/r#abc"), r#"{ git = "https://x.dev/r" }"#);
        assert_eq!(dep("https://x.dev/r?tag=v1#abc"), r#"{ git = "https://x.dev/r", tag = "v1" }"#);
        assert_eq!(dep("https://x.dev/r?rev=abc#abc"), r#"{ git = "https://x.dev/r", rev = "abc" }"#);
        assert_eq!(dep("https://x.dev/r?branch=a%2Fb#abc"), r#"{ git = "https://x.dev/r", branch = "a/b" }"#);
    }
}
