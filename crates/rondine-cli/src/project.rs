//! Finds the app crate, the deploy crate and where rondine comes from, using `cargo metadata`.

use serde_json::Value;
use std::collections::BTreeMap;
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
    /// The app that a build is about.
    pub app: Package,
    /// The app's name, in a project with several: its files then have a folder of their own.
    pub member: Option<String>,
    /// Every path dependency of the deploy crate that uses rondine; `app` is the first one.
    pub packages: Vec<Package>,
    /// Folder of a local package → folders of the local packages it depends on.
    pub local: BTreeMap<PathBuf, Vec<PathBuf>>,
    pub deploy: Package,
    pub rondine: Source,
}

impl Project {
    #[cfg(test)]
    pub fn for_tests(root: PathBuf, packages: Vec<Package>, rondine: Source) -> Project {
        let deploy = Package { name: "deploy".into(), dir: root.join("deploy") };
        Project { target_dir: root.join("target"), root, app: packages[0].clone(), member: None, packages, local: BTreeMap::new(), deploy, rondine }
    }

    /// The same project, for one of its apps.
    pub fn of_app(&self, name: &str, package: Package) -> Project {
        Project { app: package, member: Some(name.to_owned()), ..self.clone() }
    }

    /// `.rondine/<what>`, or `.rondine/<what>/apps/<app>` for one of several apps.
    pub fn folder(&self, what: &str) -> PathBuf {
        let dir = self.root.join(".rondine").join(what);
        match &self.member {
            Some(app) => dir.join("apps").join(app),
            None => dir,
        }
    }

    /// The values of secrets on this computer.
    pub fn local_secrets(&self) -> PathBuf {
        let name = self.member.as_ref().map_or("secrets.local.json".to_owned(), |app| format!("secrets.{app}.local.json"));
        self.root.join(".rondine").join(name)
    }

    /// The package name of a generated crate.
    pub fn wrapper_name(&self, provider: &str) -> String {
        match &self.member {
            Some(app) => format!("rondine-{provider}-{app}-wrapper"),
            None => format!("rondine-{provider}-wrapper"),
        }
    }

    /// The app's folder and those of the local crates it is built from, except Rondine's own.
    pub fn sources(&self) -> Vec<PathBuf> {
        let own = match &self.rondine {
            Source::Path(core) => core.parent().map(Path::to_path_buf),
            _ => None,
        };
        let mut out = vec![self.app.dir.clone()];
        let mut next = 0;
        while let Some(dir) = out.get(next) {
            let more: Vec<PathBuf> = self.local.get(dir).into_iter().flatten().filter(|d| !out.contains(d) && own.as_deref() != d.parent()).cloned().collect();
            out.extend(more);
            next += 1;
        }
        out
    }
}

/// Whether a package has the name of an app.
pub fn same_name(package: &str, app: &str) -> bool {
    package.replace('_', "-") == app.replace('_', "-")
}

/// Which package each app is in: the one the code names, the one with the app's name, or the only one left.
pub fn match_packages(apps: &[(String, Option<String>)], packages: &[Package], deploy: &str) -> Result<Vec<Package>, String> {
    let mut found: Vec<Option<&Package>> = Vec::new();
    for (app, named) in apps {
        let p = packages.iter().find(|p| same_name(&p.name, named.as_ref().unwrap_or(app)));
        if let (Some(named), None) = (named, p) {
            return Err(format!("app `{app}` says it is in the package `{named}`, but `{deploy}` has no path dependency with that name that uses rondine"));
        }
        found.push(p);
    }
    let left: Vec<&Package> = packages.iter().filter(|p| !found.iter().flatten().any(|f| f.dir == p.dir)).collect();
    if let ([one], 1) = (&left[..], found.iter().filter(|f| f.is_none()).count()) {
        found.iter_mut().filter(|f| f.is_none()).for_each(|f| *f = Some(one));
    }
    let mut out: Vec<Package> = Vec::new();
    for ((app, _), package) in apps.iter().zip(found) {
        let package = package.ok_or_else(|| format!("can't tell which crate the app `{app}` is in; say it with `.package(\"..\")` on the app in `{deploy}`"))?;
        if let Some(i) = out.iter().position(|p| p.dir == package.dir) {
            return Err(format!("the apps `{}` and `{app}` are both in the package `{}`; each app needs a crate of its own, with its own `app()`", apps[i].0, package.name));
        }
        out.push(package.clone());
    }
    Ok(out)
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

/// The apps of a deploy crate: its path dependencies that depend on rondine. One without any describes clusters.
fn apps_of<'a>(deploy: &Value, members: &[&'a Value]) -> Vec<&'a Value> {
    let mut out: Vec<&'a Value> = Vec::new();
    for path in deploy["dependencies"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|d| d["kind"].is_null() && !d["name"].as_str().is_some_and(|n| n.starts_with("rondine")))
        .filter_map(|d| d["path"].as_str().map(PathBuf::from))
    {
        let found = members.iter().copied().find(|p| dir_of(p["manifest_path"].as_str().unwrap_or_default()) == path && depends_on(p, "rondine"));
        if let Some(app) = found.filter(|f| !out.iter().any(|a| a["id"] == f["id"])) {
            out.push(app);
        }
    }
    out
}

/// The workspace and the name of the deploy crate that describes clusters.
pub fn discover_clusters(deploy_override: Option<&str>) -> Result<(PathBuf, String), String> {
    let meta = metadata()?;
    let all = members(&meta);
    let names: Vec<&str> = all.iter().filter(|p| depends_on(p, "rondine-deploy") && apps_of(p, &all).is_empty()).filter_map(|p| p["name"].as_str()).collect();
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
    let with_app: Vec<&Value> = deploys.iter().copied().filter(|p| !apps_of(p, &member_pkgs).is_empty()).collect();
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

    let apps: Vec<Package> = apps_of(deploy, &member_pkgs).into_iter().map(|p| Package { name: name_of(p), dir: dir_of(p["manifest_path"].as_str().unwrap_or_default()) }).collect();
    let app_pkg =
        apps.first().cloned().ok_or_else(|| format!("deploy crate `{}` has no path dependency on an app crate that uses rondine", deploy_pkg.name))?;
    let local = packages
        .iter()
        .filter(|p| p["source"].is_null())
        .map(|p| {
            let deps = p["dependencies"].as_array().into_iter().flatten().filter(|d| d["kind"] != "dev").filter_map(|d| d["path"].as_str().map(PathBuf::from));
            (dir_of(p["manifest_path"].as_str().unwrap_or_default()), deps.collect())
        })
        .collect();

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

    Ok(Project { root, target_dir, app: app_pkg, member: None, packages: apps, local, deploy: deploy_pkg, rondine })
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
    fn every_app_finds_its_package() {
        let packages = |names: &[&str]| names.iter().map(|n| Package { name: n.to_string(), dir: n.into() }).collect::<Vec<_>>();
        let find = |apps: &[(&str, Option<&str>)], names: &[&str]| {
            let apps: Vec<_> = apps.iter().map(|(a, p)| (a.to_string(), p.map(str::to_owned))).collect();
            match_packages(&apps, &packages(names), "deploy").map(|p| p.into_iter().map(|p| p.name).collect::<Vec<_>>())
        };
        // by name, in any order; a library that uses rondine too doesn't matter
        assert_eq!(find(&[("shop", None), ("my-bank", None)], &["my_bank", "common", "shop"]).unwrap(), ["shop", "my_bank"]);
        // one of each is left
        assert_eq!(find(&[("shop", None), ("billing", None)], &["acme-billing", "shop"]).unwrap(), ["shop", "acme-billing"]);
        assert_eq!(find(&[("shop", None), ("billing", Some("b2"))], &["b1", "b2", "shop"]).unwrap(), ["shop", "b2"]);
        assert!(find(&[("shop", None), ("billing", None)], &["b1", "b2", "shop"]).unwrap_err().contains("`.package("));
        assert!(find(&[("shop", None), ("billing", Some("b3"))], &["b1", "shop"]).unwrap_err().contains("`b3`"));
        assert!(find(&[("shop", None), ("billing", Some("shop"))], &["shop"]).unwrap_err().contains("both in the package"));
    }

    #[test]
    fn only_one_of_several_apps_has_folders_of_its_own() {
        let package = Package { name: "a".into(), dir: "/w/a".into() };
        let local = BTreeMap::from([
            ("/w/a".into(), vec!["/w/common".into(), "/r/crates/rondine".into()]),
            ("/w/common".into(), vec!["/w/deep".into(), "/w/a".into()]),
        ]);
        let p = Project { root: "/w".into(), target_dir: "/w/target".into(), app: package.clone(), member: None, packages: vec![], local, deploy: package.clone(), rondine: Source::Path("/r/crates/rondine".into()) };
        assert_eq!((p.folder("build"), p.local_secrets(), p.wrapper_name("aws")), ("/w/.rondine/build".into(), "/w/.rondine/secrets.local.json".into(), "rondine-aws-wrapper".into()));
        let one = p.of_app("shop", package);
        assert_eq!((one.folder("build"), one.local_secrets(), one.wrapper_name("aws")), ("/w/.rondine/build/apps/shop".into(), "/w/.rondine/secrets.shop.local.json".into(), "rondine-aws-shop-wrapper".into()));
        assert_eq!(one.sources(), ["/w/a", "/w/common", "/w/deep"].map(PathBuf::from));
    }

    #[test]
    fn git_dependencies_keep_the_reference_the_app_uses() {
        let dep = |s: &str| Source::from_git(s).dependency("rondine-local").unwrap();
        assert_eq!(dep("https://x.dev/r#abc"), r#"{ git = "https://x.dev/r" }"#);
        assert_eq!(dep("https://x.dev/r?tag=v1#abc"), r#"{ git = "https://x.dev/r", tag = "v1" }"#);
        assert_eq!(dep("https://x.dev/r?rev=abc#abc"), r#"{ git = "https://x.dev/r", rev = "abc" }"#);
        assert_eq!(dep("https://x.dev/r?branch=a%2Fb#abc"), r#"{ git = "https://x.dev/r", branch = "a/b" }"#);
    }
}
