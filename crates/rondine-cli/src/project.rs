//! Finds the app crate, the deploy crate and where rondine comes from, using `cargo metadata`.

use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Debug, Clone, Default)]
pub struct Package {
    pub name: String,
    pub dir: PathBuf,
    /// Where cargo gets it from, if it isn't part of this project: for example an app from crates.io.
    pub outside: Option<Outside>,
    /// What the deploy crate asks for beside the source: `features = [..]` and `default-features = false`.
    pub features: String,
}

/// A source other than a folder of the project, as the rest of a dependency table.
#[derive(Debug, Clone, PartialEq)]
pub struct Outside(String);

impl Outside {
    /// From what `cargo metadata` says about the package; `None` for other registries than crates.io.
    fn of(pkg: &Value) -> Option<Outside> {
        let version = format!("version = \"={}\"", pkg["version"].as_str()?);
        let source = pkg["source"].as_str()?;
        if let Some(git) = source.strip_prefix("git+") {
            let table = Source::from_git(git).dependency("").ok()?;
            return Some(Outside(format!("{}, {version}", table.trim_matches(['{', '}', ' ']))));
        }
        source.contains("crates.io").then_some(Outside(version))
    }
}

impl Package {
    /// The table for the generated crates' `Cargo.toml`.
    pub fn dependency(&self) -> String {
        let from = self.outside.as_ref().map_or_else(|| format!("path = {:?}", self.dir.display().to_string()), |o| o.0.clone());
        format!("{{ package = {:?}, {from}{} }}", self.name, self.features)
    }
}

fn features_of(dependency: &Value) -> String {
    let mut out = String::new();
    if dependency["uses_default_features"] == false {
        out += ", default-features = false";
    }
    if let Some(names) = dependency["features"].as_array().filter(|f| !f.is_empty()) {
        out += &format!(", features = {}", Value::from(names.clone()));
    }
    out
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
    /// Every dependency of the deploy crate that uses rondine, those in this project first; `app` is the first one.
    pub packages: Vec<Package>,
    /// Folder of a local package → folders of the local packages it depends on.
    pub local: BTreeMap<PathBuf, Vec<PathBuf>>,
    pub deploy: Package,
    pub rondine: Source,
}

impl Project {
    #[cfg(test)]
    pub fn for_tests(root: PathBuf, packages: Vec<Package>, rondine: Source) -> Project {
        let deploy = Package { name: "deploy".into(), dir: root.join("deploy"), ..Default::default() };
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
        if self.app.outside.is_some() {
            return Vec::new(); // they don't change
        }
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

/// Which package each app is in: the one the code names, the one with the app's name, or the only one left
/// in this project.
pub fn match_packages(apps: &[(String, Option<String>)], packages: &[Package], deploy: &str) -> Result<Vec<Package>, String> {
    let mut found: Vec<Option<&Package>> = Vec::new();
    for (app, named) in apps {
        let p = packages.iter().find(|p| same_name(&p.name, named.as_ref().unwrap_or(app)));
        if let (Some(named), None) = (named, p) {
            return Err(format!("app `{app}` says it is in the package `{named}`, but `{deploy}` has no dependency with that name that uses rondine"));
        }
        found.push(p);
    }
    let left: Vec<&Package> = packages.iter().filter(|p| p.outside.is_none() && !found.iter().flatten().any(|f| f.dir == p.dir)).collect();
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
    let deploy_pkg = Package { name: name_of(deploy), dir: dir_of(deploy["manifest_path"].as_str().unwrap_or_default()), ..Default::default() };

    // the apps: dependencies of the deploy crate that depend on rondine
    let mut apps: Vec<Package> = Vec::new();
    for (path, dependency) in deploy["dependencies"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|d| d["kind"].is_null() && !d["name"].as_str().is_some_and(|n| n.starts_with("rondine")))
        .filter_map(|d| Some((PathBuf::from(d["path"].as_str()?), d)))
    {
        let found = member_pkgs.iter().copied().find(|p| dir_of(p["manifest_path"].as_str().unwrap_or_default()) == path && depends_on(p, "rondine"));
        if let Some(app) = found.filter(|_| !apps.iter().any(|a| a.dir == path)) {
            apps.push(Package { name: name_of(app), dir: path, outside: None, features: features_of(dependency) });
        }
    }
    apps.extend(outside_apps(&meta, deploy, &packages, &members)?);
    let app_pkg =
        apps.first().cloned().ok_or_else(|| format!("deploy crate `{}` has no dependency on an app crate that uses rondine", deploy_pkg.name))?;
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

/// Apps that other projects publish: dependencies of the deploy crate from crates.io or git that depend on rondine.
fn outside_apps(meta: &Value, deploy: &Value, packages: &[&Value], members: &[&str]) -> Result<Vec<Package>, String> {
    let resolved = |id: &Value| -> Vec<&Value> {
        let node = meta["resolve"]["nodes"].as_array().into_iter().flatten().find(|n| n["id"] == *id);
        let ids: Vec<&Value> = node.and_then(|n| n["deps"].as_array()).into_iter().flatten().map(|d| &d["pkg"]).collect();
        packages.iter().copied().filter(|p| ids.contains(&&p["id"])).collect()
    };
    let used = resolved(&deploy["id"]);
    let named = |list: &[&Value], name: &str| list.iter().find(|p| p["name"] == name).map(|p| p["version"].as_str().unwrap_or_default().to_owned());
    let ours = named(&used, "rondine-deploy");
    let mut out: Vec<Package> = Vec::new();
    for d in deploy["dependencies"].as_array().into_iter().flatten().filter(|d| d["kind"].is_null() && d["path"].is_null()) {
        let Some(name) = d["name"].as_str().filter(|n| !n.starts_with("rondine")) else { continue };
        let Some(pkg) = used.iter().find(|p| p["name"] == name && !members.iter().any(|m| p["id"] == *m) && depends_on(p, "rondine")) else { continue };
        let Some(outside) = Outside::of(pkg) else { continue };
        // cargo would only say that two types with the same name differ
        let theirs = named(&resolved(&pkg["id"]), "rondine");
        if let (Some(ours), Some(theirs)) = (&ours, &theirs) {
            if ours != theirs {
                return Err(format!(
                    "`{name}` {} uses rondine {theirs}, but this project uses {ours}; both need the same version",
                    pkg["version"].as_str().unwrap_or_default()
                ));
            }
        }
        let dir = dir_of(pkg["manifest_path"].as_str().unwrap_or_default());
        if !out.iter().any(|a| a.dir == dir) {
            out.push(Package { name: name.to_owned(), dir, outside: Some(outside), features: features_of(d) });
        }
    }
    Ok(out)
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
        let packages = |names: &[&str]| names.iter().map(|n| Package { name: n.to_string(), dir: n.into(), ..Default::default() }).collect::<Vec<_>>();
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
    fn apps_of_other_projects() {
        let registry = "registry+https://github.com/rust-lang/crates.io-index";
        let on = |names: &[&str]| names.iter().map(|n| serde_json::json!({ "name": n, "kind": null })).collect::<Vec<_>>();
        let pkg = |name: &str, version: &str, source: &str, deps: &[&str]| serde_json::json!({ "id": format!("{name}@{version}"), "name": name, "version": version, "source": source, "manifest_path": format!("/r/{name}/Cargo.toml"), "dependencies": on(deps) });
        let node = |id: &str, deps: &[&str]| serde_json::json!({ "id": id, "deps": deps.iter().map(|d| serde_json::json!({ "pkg": d })).collect::<Vec<_>>() });
        let find = |their_rondine: &str| {
            let mut deploy = pkg("deploy", "0.1.0", "", &["rondine-deploy", "calamo", "gheppio", "serde"]);
            deploy["dependencies"][2]["features"] = serde_json::json!(["fast"]);
            let packages = [
                deploy.clone(),
                pkg("rondine-deploy", "0.0.18", registry, &["rondine"]),
                pkg("rondine", "0.0.18", registry, &[]),
                pkg("rondine", "0.0.17", registry, &[]),
                pkg("calamo", "0.1.2", registry, &["rondine"]),
                pkg("gheppio", "0.3.0", "git+https://x.dev/g?tag=v3#abc", &["rondine"]),
                pkg("serde", "1.0.0", registry, &[]),
            ];
            let theirs = format!("rondine@{their_rondine}");
            let meta = serde_json::json!({ "resolve": { "nodes": [
                node("deploy@0.1.0", &["rondine-deploy@0.0.18", "calamo@0.1.2", "gheppio@0.3.0", "serde@1.0.0"]),
                node("calamo@0.1.2", &[&theirs]),
                node("gheppio@0.3.0", &["rondine@0.0.18"]),
            ] } });
            outside_apps(&meta, &deploy, &packages.iter().collect::<Vec<_>>(), &["deploy@0.1.0"])
        };
        let apps: Vec<String> = find("0.0.18").unwrap().iter().map(Package::dependency).collect();
        assert_eq!(
            apps,
            [
                r#"{ package = "calamo", version = "=0.1.2" }"#,
                r#"{ package = "gheppio", git = "https://x.dev/g", tag = "v3", version = "=0.3.0", features = ["fast"] }"#
            ]
        );
        assert!(find("0.0.17").unwrap_err().contains("`calamo` 0.1.2 uses rondine 0.0.17, but this project uses 0.0.18"));
    }

    #[test]
    fn an_app_of_another_project_is_only_found_by_its_name() {
        let local = |n: &str| Package { name: n.into(), dir: n.into(), ..Default::default() };
        let outside = Package { outside: Some(Outside("version = \"=1.0.0\"".into())), ..local("calamo") };
        let find = |apps: &[&str], packages: &[Package]| match_packages(&apps.iter().map(|a| (a.to_string(), None)).collect::<Vec<_>>(), packages, "deploy").map(|p| p.into_iter().map(|p| p.name).collect::<Vec<_>>());
        // the crate of `shop` has another name, and `calamo` doesn't make that ambiguous
        assert_eq!(find(&["shop"], &[local("acme-shop"), outside.clone()]).unwrap(), ["acme-shop"]);
        assert_eq!(find(&["shop", "calamo"], &[local("shop"), outside.clone()]).unwrap(), ["shop", "calamo"]);
        assert!(find(&["shop", "pdf"], &[local("shop"), outside]).unwrap_err().contains("`pdf`"));
    }

    #[test]
    fn only_one_of_several_apps_has_folders_of_its_own() {
        let package = Package { name: "a".into(), dir: "/w/a".into(), ..Default::default() };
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
