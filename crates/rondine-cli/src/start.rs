//! `rondine start`: generates the local wrapper, runs one process per local region,
//! and rebuilds and restarts when app or deploy files change. In a project with several apps, each app has processes,
//! ports and a data folder of its own, and a change restarts only the apps whose program or settings it changes.

use crate::project::{discover, Project};
use crate::release::sha;
use crate::solution::{self, Solution, PROJECT_CALLS};
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime};

pub struct Options {
    /// Only this app of a project.
    pub app: Option<String>,
    pub env: Option<String>,
    pub regions: Option<u32>,
    pub port: Option<u16>,
    pub chaos: bool,
    pub watch: bool,
    pub fresh: bool,
    pub payloads: bool,
}

#[derive(Debug)]
struct Plan {
    env: String,
    regions: Vec<(String, u16)>,
    /// For each region, the addresses of the apps this one calls.
    calls: Vec<BTreeMap<String, String>>,
    vars: Vec<(String, String)>,
    /// Secrets without a value. They can be set while the app runs.
    missing: Vec<String>,
}

impl Plan {
    /// Whether the app would run with the same settings. Secrets are read when they are needed.
    fn same_as(&self, other: &Plan) -> bool {
        (&self.env, &self.regions, &self.calls, &self.vars) == (&other.env, &other.regions, &other.calls, &other.vars)
    }
}

/// `place`: the app's place in the project, whose names `all` has. It decides the ports, also with `--app`.
fn make_plan(d: &Value, opts: &Options, place: usize, all: &[&str]) -> Result<Plan, String> {
    let env = opts.env.clone().or_else(|| d["default_env"].as_str().map(str::to_owned)).unwrap_or_else(|| "dev".to_owned());
    let e = d["environments"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|e| e["name"] == env.as_str())
        .ok_or_else(|| format!("no environment named `{env}`"))?;
    let local = e["targets"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|t| t["provider"] == "local")
        .ok_or_else(|| format!("environment `{env}` has no local target; add `local::target()` to run it locally"))?;
    let n = opts.regions.unwrap_or_else(|| local["regions"].as_u64().unwrap_or(1) as u32).max(1);
    let port = opts.port.unwrap_or_else(|| local["port"].as_u64().unwrap_or(8700) as u16);
    let port_of = |place: usize, region: u32| {
        u16::try_from(u32::from(port) + place as u32 * n + region).map_err(|_| format!("port {port} is too high for {n} region(s) of {} app(s)", all.len()))
    };
    let mut regions = Vec::new();
    for i in 0..n {
        let name = if n == 1 { "local".to_owned() } else { format!("local-{}", (b'a' + i as u8) as char) };
        regions.push((name, port_of(place, i)?));
    }
    let mut vars: Vec<(String, String)> = e["vars"]
        .as_object()
        .map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect())
        .unwrap_or_default();
    let origins: Vec<&str> = e["allowed_origins"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let callees: BTreeMap<String, rondine::calls::Callee> = serde_json::from_value(e["callees"].clone()).unwrap_or_default();
    let addresses: BTreeMap<String, String> = callees.into_iter().filter_map(|(app, c)| Some((app, c.url?))).collect();
    // each region calls the same region of the project's other apps
    let mut calls = vec![addresses; regions.len()];
    for called in e[PROJECT_CALLS].as_array().into_iter().flatten().filter_map(Value::as_str) {
        let Some(at) = all.iter().position(|a| *a == called) else { continue };
        for (i, calls) in calls.iter_mut().enumerate() {
            calls.insert(called.to_owned(), format!("http://127.0.0.1:{}", port_of(at, i as u32)?));
        }
    }
    if let Some(dir) = d["assets"].as_str() {
        vars.push((rondine::assets::ASSETS_DIR_VAR.to_owned(), dir.to_owned()));
    }
    if let Some(level) = e["log_level"].as_str() {
        vars.push((rondine::log::LEVEL_VAR.to_owned(), level.to_owned()));
    }
    if e["telemetry"].is_object() {
        vars.push((rondine::otel::OTLP_VAR.to_owned(), e["telemetry"].to_string()));
    }
    if e["sign_in"].is_object() {
        vars.push((rondine::sign_in::SIGN_IN_VAR.to_owned(), e["sign_in"].to_string()));
    }
    // on this computer it needs no end
    let until = if opts.payloads { Some("9999-12-31T00:00:00Z") } else { e["log_payloads_until"].as_str() };
    if let Some(until) = until {
        vars.push((rondine::watch::PAYLOADS_VAR.to_owned(), until.to_owned()));
    }
    if !origins.is_empty() {
        vars.push(("RONDINE_ALLOWED_ORIGINS".to_owned(), origins.join(" ")));
    }
    if let Some(n) = e["encryption_keys"].as_u64().filter(|n| *n > 1) {
        vars.push((rondine::encrypted::KEYS_VAR.to_owned(), n.to_string()));
    }
    if local["local_servers"] == true {
        vars.push(("RONDINE_LOCAL_SERVERS".to_owned(), "1".to_owned()));
    }
    Ok(Plan { env, regions, calls, vars, missing: Vec::new() })
}

/// Writes the wrapper crate: the app plus exactly one adapter. Returns its directory.
fn write_wrapper(p: &Project) -> Result<PathBuf, String> {
    let dir = p.folder("build").join("local");
    let local_dep = p.rondine.dependency("rondine-local")?;
    let cargo_toml = format!(
        "# generated by `rondine start`; do not edit\n\
         [package]\nname = \"{}\"\nversion = \"0.0.0\"\nedition = \"2021\"\npublish = false\n\n\
         [dependencies]\napp = {}\nrondine-local = {local_dep}\n\n\
         [workspace]\n",
        p.wrapper_name("local"),
        p.app.dependency()
    );
    let main_rs = "// generated by `rondine start`; do not edit\nfn main() {\n    rondine_local::run(app::app())\n}\n";
    write_if_changed(&dir.join("Cargo.toml"), &cargo_toml)?;
    write_if_changed(&dir.join("src").join("main.rs"), main_rs)?;
    // start from the workspace lockfile so the wrapper builds the exact same dependency versions
    crate::project::seed_lockfile(&p.root, &dir);
    Ok(dir)
}

fn write_if_changed(path: &Path, contents: &str) -> Result<(), String> {
    if std::fs::read_to_string(path).ok().as_deref() == Some(contents) {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    }
    std::fs::write(path, contents).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

fn build(p: &Project, wrapper: &Path) -> Result<PathBuf, String> {
    let status = Command::new("cargo")
        .args(["build", "--manifest-path"])
        .arg(wrapper.join("Cargo.toml"))
        .env("CARGO_TARGET_DIR", &p.target_dir)
        .status()
        .map_err(|e| format!("cannot run cargo: {e}"))?;
    if !status.success() {
        return Err("build failed".to_owned());
    }
    let bin = p.target_dir.join("debug").join(format!("{}{}", p.wrapper_name("local"), std::env::consts::EXE_SUFFIX));
    Ok(bin)
}

fn random_token() -> String {
    let mut b = [0u8; 24];
    getrandom::getrandom(&mut b).expect("OS randomness");
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// What the lines of a region's process start with.
fn prefix(app: Option<&str>, region: Option<&str>) -> String {
    match (app, region) {
        (None, None) => String::new(),
        (Some(one), None) | (None, Some(one)) => format!("[{one}] "),
        (Some(app), Some(region)) => format!("[{app} {region}] "),
    }
}

fn spawn(p: &Project, bin: &Path, plan: &Plan, opts: &Options, token: &str) -> Result<Vec<Child>, String> {
    let multi = plan.regions.len() > 1;
    let mut children = Vec::new();
    for (i, (region, port)) in plan.regions.iter().enumerate() {
        let peers: Vec<String> = plan
            .regions
            .iter()
            .filter(|(r, _)| r != region)
            .map(|(r, port)| format!("{r}=http://127.0.0.1:{port}"))
            .collect();
        let mut cmd = Command::new(bin);
        cmd.env("RONDINE_PORT", port.to_string())
            .env("RONDINE_REGION", region)
            .env("RONDINE_DATA_DIR", p.folder("local").join(region))
            .env("RONDINE_PEERS", peers.join(","))
            .env("RONDINE_REPLICATION_TOKEN", token)
            .env("RONDINE_LEADER", if i == 0 { "1" } else { "0" })
            .env("RONDINE_CHAOS", if opts.chaos { "1" } else { "0" })
            .env("RONDINE_SECRETS_FILE", p.local_secrets())
            .envs(plan.vars.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .current_dir(&p.root)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if !plan.calls[i].is_empty() {
            cmd.env(rondine::calls::CALLS_VAR, serde_json::to_string(&plan.calls[i]).map_err(|e| e.to_string())?);
        }
        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(e) => {
                stop(&mut children);
                return Err(format!("cannot start {}: {e}", bin.display()));
            }
        };
        let prefix = prefix(p.member.as_deref(), multi.then_some(region));
        if let Some(out) = child.stdout.take() {
            let prefix = prefix.clone();
            std::thread::spawn(move || BufReader::new(out).lines().map_while(Result::ok).for_each(|l| println!("{prefix}{l}")));
        }
        if let Some(err) = child.stderr.take() {
            std::thread::spawn(move || BufReader::new(err).lines().map_while(Result::ok).for_each(|l| eprintln!("{prefix}{l}")));
        }
        children.push(child);
    }
    Ok(children)
}

fn stop(children: &mut Vec<Child>) {
    for c in children.iter_mut() {
        let _ = c.kill();
    }
    for c in children.iter_mut() {
        let _ = c.wait();
    }
    children.clear();
}

/// Modification times of the files that affect the build.
fn snapshot(dirs: &[PathBuf]) -> BTreeMap<PathBuf, SystemTime> {
    fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, SystemTime>) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for e in entries.flatten() {
            let path = e.path();
            let name = e.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') || name == "target" {
                continue;
            }
            if path.is_dir() {
                walk(&path, out);
            } else if let Ok(m) = e.metadata().and_then(|m| m.modified()) {
                out.insert(path, m);
            }
        }
    }
    let mut out = BTreeMap::new();
    for d in dirs {
        walk(d, &mut out);
    }
    out
}

/// An app that is built and ready to run.
struct Ready {
    p: Project,
    /// Its package for an app alone, its name for one of several.
    name: String,
    plan: Plan,
    bin: PathBuf,
    /// Hash of the program.
    hash: String,
}

/// An app that runs.
struct Running {
    app: Ready,
    token: String,
    children: Vec<Child>,
}

impl Running {
    fn start(app: Ready, token: String, opts: &Options) -> Result<Self, String> {
        let children = spawn(&app.p, &app.bin, &app.plan, opts, &token)?;
        Ok(Running { app, token, children })
    }

    fn exited(&mut self) -> bool {
        self.children.iter_mut().all(|c| matches!(c.try_wait(), Ok(Some(_))))
    }
}

/// Plans and builds the chosen apps. Nothing that runs changes if this fails.
fn prepare(sol: &Solution, opts: &Options) -> Result<Vec<Ready>, String> {
    if !sol.errors.is_empty() {
        return Err(format!("the topology has problems:\n  - {}", sol.errors.join("\n  - ")));
    }
    let all: Vec<&str> = sol.members.iter().map(|m| m.name.as_str()).collect();
    let mut plans = Vec::new();
    for i in &sol.chosen {
        let m = &sol.members[*i];
        let mut plan = make_plan(&m.d, opts, *i, &all)?;
        plan.missing = crate::cloud::missing_locally(&m.p, &m.d, &plan.env);
        plans.push((m, plan));
    }
    let mut out = Vec::new();
    for (m, plan) in plans {
        let bin = build(&m.p, &write_wrapper(&m.p)?)?;
        let program = std::fs::read(&bin).map_err(|e| format!("cannot read {}: {e}", bin.display()))?;
        let name = if sol.several { m.name.clone() } else { m.p.app.name.clone() };
        out.push(Ready { p: m.p.clone(), name, plan, bin, hash: sha(&program) });
    }
    Ok(out)
}

/// The folders whose files matter.
fn watched(p: &Project, sol: &Solution) -> Vec<PathBuf> {
    if !sol.several {
        let app = &sol.members[0].p.app;
        return app.outside.is_none().then(|| app.dir.clone()).into_iter().chain([p.deploy.dir.clone()]).collect();
    }
    let mut dirs: Vec<PathBuf> = Vec::new();
    for dir in sol.chosen().flat_map(|m| m.p.sources()).chain([p.deploy.dir.clone()]) {
        if !dirs.contains(&dir) {
            dirs.push(dir);
        }
    }
    dirs
}

fn addresses(plan: &Plan) -> String {
    plan.regions.iter().map(|(r, port)| format!("{r} → http://127.0.0.1:{port}")).collect::<Vec<_>>().join(", ")
}

fn introduce(ready: &[Ready], several: bool) {
    match ready {
        [one] if !several => println!("rondine: starting `{}` (env `{}`): {}", one.name, one.plan.env, addresses(&one.plan)),
        all => {
            println!("rondine: starting {} (env `{}`)", solution::list(all.iter().map(|a| a.name.as_str())), all[0].plan.env);
            let wide = all.iter().map(|a| a.name.len()).max().unwrap_or(0);
            for a in all {
                println!("  {:<wide$}  {}", a.name, addresses(&a.plan));
            }
        }
    }
    for a in ready {
        say_missing(a, several);
    }
}

fn say_missing(a: &Ready, several: bool) {
    let of = if several { format!(" of `{}`", a.name) } else { String::new() };
    for name in &a.plan.missing {
        println!("rondine: the secret `{name}`{of} has no value; set it with `rondine secret set {} {name}` (no restart needed)", a.plan.env);
    }
}

/// Puts the new builds in place of what runs. Returns what was done, to say it.
fn replace(running: &mut Vec<Running>, ready: Vec<Ready>, several: bool, opts: &Options) -> Result<String, String> {
    let mut did = Vec::new();
    // first everything stops that has to, so that ports are free for others
    let mut keep = Vec::new();
    let mut tokens = BTreeMap::new();
    for mut r in running.drain(..) {
        let same = several && ready.iter().any(|n| n.name == r.app.name && n.p.member == r.app.p.member && n.hash == r.app.hash && n.plan.same_as(&r.app.plan));
        if same && !r.exited() {
            keep.push(r);
            continue;
        }
        stop(&mut r.children);
        if !ready.iter().any(|n| n.name == r.app.name) {
            did.push(format!("stopped `{}`", r.app.name));
        }
        tokens.insert(r.app.name.clone(), r.token);
    }
    for new in ready {
        if let Some(at) = keep.iter().position(|k| k.app.name == new.name) {
            running.push(keep.remove(at));
            continue;
        }
        let token = tokens.remove(&new.name);
        did.push(format!("{} `{}`", if token.is_some() { "restarted" } else { "started" }, new.name));
        running.push(Running::start(new, token.unwrap_or_else(random_token), opts)?);
    }
    Ok(match (several, did.is_empty()) {
        (false, _) => "restarted".to_owned(),
        (true, true) => "nothing that runs has changed".to_owned(),
        (true, false) => did.join(", "),
    })
}

pub fn run(p: &Project, opts: Options) -> Result<(), String> {
    let mut p = p.clone();
    let mut sol = solution::read(&p, opts.app.as_deref())?;
    for (app, called) in sol.unknown_calls() {
        println!("rondine: `{app}` calls `{called}`, which isn't an app of this project; its address is missing here (see `.callee(..)`)");
    }
    // plan errors come before anything is deleted
    if opts.fresh && sol.errors.is_empty() {
        for m in sol.chosen() {
            let data = m.p.folder("local");
            if data.exists() {
                std::fs::remove_dir_all(&data).map_err(|e| format!("cannot delete {}: {e}", data.display()))?;
            }
        }
    }
    let ready = prepare(&sol, &opts)?;
    let old = p.root.join(".rondine").join("local");
    if sol.several && ["local", "local-a"].iter().any(|r| old.join(r).exists()) {
        println!("rondine: the data from before this project had several apps is still in {}; to go on with it, move its folders to apps/<app>/ there", old.display());
    }
    introduce(&ready, sol.several);
    if opts.chaos {
        println!("rondine: chaos on: duplicate and delayed deliveries, replication lag");
    }
    let mut running = Vec::new();
    replace(&mut running, ready, sol.several, &opts)?;
    if !opts.watch {
        for c in running.iter_mut().flat_map(|r| &mut r.children) {
            let _ = c.wait();
        }
        return Ok(());
    }

    let mut dirs = watched(&p, &sol);
    println!("rondine: watching {} for changes (Ctrl-C to stop)", dirs.iter().map(|d| d.display().to_string()).collect::<Vec<_>>().join(" and "));
    let mut seen = snapshot(&dirs);
    let mut gone: Vec<String> = Vec::new();
    loop {
        std::thread::sleep(Duration::from_millis(700));
        let now = snapshot(&dirs);
        if now == seen {
            let exited: Vec<String> = running.iter_mut().filter_map(|r| r.exited().then(|| r.app.name.clone())).collect();
            if exited.len() == running.len() {
                return Err(if sol.several { "all apps exited" } else { "all local regions exited" }.to_owned());
            }
            for name in exited.iter().filter(|e| !gone.contains(e)) {
                println!("rondine: `{name}` exited; the next change starts it again");
            }
            gone = exited;
            continue;
        }
        // let editors finish writing
        std::thread::sleep(Duration::from_millis(300));
        seen = snapshot(&dirs);
        println!("rondine: change detected, rebuilding…");
        // an app that is new in the deploy crate is also a new dependency there
        let next = discover(Some(&p.deploy.name)).and_then(|p| {
            let sol = solution::read(&p, opts.app.as_deref())?;
            let ready = prepare(&sol, &opts)?;
            Ok((p, sol, ready))
        });
        match next {
            Ok((new_p, new_sol, ready)) => {
                let did = replace(&mut running, ready, new_sol.several, &opts)?;
                (p, sol) = (new_p, new_sol);
                let now = watched(&p, &sol);
                if now != dirs {
                    dirs = now;
                    seen = snapshot(&dirs);
                }
                println!("rondine: {did}");
            }
            Err(e) => println!("rondine: {e}; still running the previous build"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn opts() -> Options {
        Options { app: None, env: None, regions: None, port: None, chaos: false, watch: false, fresh: false, payloads: false }
    }

    fn described(regions: u32) -> Value {
        json!({ "default_env": "dev", "environments": [{
            "name": "dev", "vars": { "A": "1" }, "callees": { "mail": { "url": "https://mail.acme.com" } }, "project_calls": ["billing"],
            "targets": [{ "provider": "local", "name": "local", "regions": regions, "port": 8700 }],
        }] })
    }

    #[test]
    fn every_app_has_its_ports_and_calls_the_same_region() {
        let all = ["shop", "billing"];
        let shop = make_plan(&described(2), &opts(), 0, &all).unwrap();
        let billing = make_plan(&described(2), &opts(), 1, &all).unwrap();
        let ports = |p: &Plan| p.regions.iter().map(|(r, port)| format!("{r}:{port}")).collect::<Vec<_>>();
        assert_eq!((ports(&shop), ports(&billing)), (vec!["local-a:8700".into(), "local-b:8701".into()], vec!["local-a:8702".into(), "local-b:8703".into()]));
        assert_eq!((shop.calls[0]["billing"].as_str(), shop.calls[1]["billing"].as_str()), ("http://127.0.0.1:8702", "http://127.0.0.1:8703"));
        assert_eq!(shop.calls[1]["mail"], "https://mail.acme.com");
        assert!(make_plan(&described(2), &Options { port: Some(65534), ..opts() }, 1, &all).unwrap_err().contains("too high"));
    }

    #[test]
    fn lines_say_which_app_they_are_from() {
        let all = [prefix(None, None), prefix(None, Some("local-a")), prefix(Some("shop"), None), prefix(Some("shop"), Some("local-a"))];
        assert_eq!(all, ["", "[local-a] ", "[shop] ", "[shop local-a] "]);
    }
}
