//! Real apps on a real cluster, with the `rondine` command: the one in tests/app, under several names and in several versions.
//! `RONDINE_TEST_CLUSTER` is the context of a cluster made with kind, see tests/cluster.rs.
#![cfg(feature = "provision")]

use rondine::blob::BlobStore;
use rondine_k8s::provision::{Cluster, ClusterSpec, PostgresSpec, Program, StorageSpec};
use rondine_s3::{S3BlobStore, Storage};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SYSTEM: &str = "rondine-system";
const DOMAIN: &str = "apps.example.com";
/// With the password `rondine-secret`.
const REGISTRY_USERS: &str = "rondine:$2b$05$eMli6B9QVs.X1hOogcYZT.JEV9XQD2NNhl8N2gTLIkrS5fcIuqxYG\n";

fn context() -> Option<String> {
    let c = std::env::var("RONDINE_TEST_CLUSTER").ok();
    if c.is_none() {
        eprintln!("skipped: set RONDINE_TEST_CLUSTER to run");
    }
    c
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).trim().to_owned()
}

fn run(c: &mut Command, input: &str) -> Result<String, String> {
    use std::io::Write;
    let mut child = c.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    let all = format!("{}\n{}", text(&out.stdout), text(&out.stderr));
    if out.status.success() { Ok(text(&out.stdout)) } else { Err(all) }
}

fn try_k(args: &[&str]) -> Result<String, String> {
    run(Command::new("kubectl").arg("--context").arg(std::env::var("RONDINE_TEST_CLUSTER").unwrap()).args(args), "")
}

fn k(args: &[&str]) -> String {
    try_k(args).unwrap_or_else(|e| panic!("kubectl {args:?}: {e}"))
}

fn docker(args: &[&str]) -> String {
    run(Command::new("docker").args(args), "").unwrap_or_else(|e| panic!("docker {args:?}: {e}"))
}

/// What the pods of an app can read.
fn given(base: &str, key: &str) -> String {
    k(&["-n", base, "get", "secret", "own", "-o", &format!(r#"go-template={{{{index .data "{key}" | base64decode}}}}"#)])
}

fn node() -> String {
    k(&["get", "nodes", "-l", "node-role.kubernetes.io/control-plane", "-o", "jsonpath={.items[0].status.addresses[0].address}"])
}

async fn cluster() -> ClusterSpec {
    cluster_with(None).await
}

/// `registry`: for the image of the dispatcher, with the secret `pull`.
async fn cluster_with(registry: Option<&str>) -> ClusterSpec {
    // the command builds the dispatcher. Its description can't say that the gateway gets no address here
    let name = "rondine-linux/x86_64-unknown-linux-musl/release/rondine-dispatcher-wrapper";
    App::new("notes").rondine(&["cluster", "preview"], "").unwrap();
    let mut program = std::fs::read(target().join("notes").join(name)).unwrap();
    if registry.is_some() {
        // another image: once the kubelet has pulled one with a password, it doesn't take the same one from elsewhere without any
        program.push(0);
    }
    let spec = ClusterSpec {
        name: "test".into(),
        context: context(),
        domain: Some(DOMAIN.into()),
        postgres: PostgresSpec { disk_gb: Some(1), ..Default::default() },
        storage: Some(StorageSpec::InCluster { disk_gb: Some(1), storage_class: None }),
        local: true,
        dispatcher: Some(Program::from_binary(&program).unwrap()),
        registry: registry.map(str::to_owned),
        pull_secret: registry.map(|_| "pull".to_owned()),
        ..Default::default()
    };
    Cluster::connect(spec.clone()).await.unwrap().apply(false, |l| eprintln!("    {l}")).await.unwrap();
    spec
}

fn target() -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR").map_or_else(|| PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../../target")), PathBuf::from)
}

/// The `rondine` command on one version of the app.
#[derive(Clone)]
struct App {
    name: &'static str,
    version: &'static str,
    more: Vec<(&'static str, String)>,
}

impl App {
    fn new(name: &'static str) -> App {
        App { name, version: "1", more: Vec::new() }
    }
    fn version(&self, version: &'static str) -> App {
        App { version, ..self.clone() }
    }
    fn base(&self) -> String {
        format!("{}-test-here", self.name)
    }
    fn command(&self, args: &[&str]) -> Command {
        static BUILT: std::sync::Once = std::sync::Once::new();
        let root = PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."));
        BUILT.call_once(|| {
            // the versions that everything else is tested with
            std::fs::copy(root.join("Cargo.lock"), concat!(env!("CARGO_MANIFEST_DIR"), "/tests/app/Cargo.lock")).unwrap();
            assert!(Command::new(env!("CARGO")).args(["build", "-p", "rondine-cli", "--locked"]).current_dir(&root).status().unwrap().success())
        });
        let target = target();
        let mut c = Command::new(target.join("debug/rondine"));
        c.args(args)
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/app"))
            .env("CARGO_TARGET_DIR", target.join("notes"))
            .env("NOTES_APP", self.name)
            .env("NOTES_VERSION", self.version)
            .env("NOTES_CONTEXT", std::env::var("RONDINE_TEST_CLUSTER").unwrap())
            .envs(self.more.iter().cloned());
        c
    }
    fn rondine(&self, args: &[&str], input: &str) -> Result<String, String> {
        let started = Instant::now();
        let out = run(&mut self.command(args), input);
        let (Ok(said) | Err(said)) = &out;
        // without what cargo says
        let said: String = said.lines().filter(|l| !l.trim_start().starts_with("Compiling")).map(|l| format!("    {l}\n")).collect();
        eprintln!("{} {}: rondine {} ({} s)\n{said}", self.name, self.version, args.join(" "), started.elapsed().as_secs());
        out
    }
    /// An `up` that is killed when it has begun to change the app.
    async fn up_killed(&self) {
        let mut up = self.command(&["up", "test", "--yes"]).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap();
        let started = Instant::now();
        while k(&["get", "namespace", &self.base(), "-o", r"jsonpath={.metadata.annotations.rondine/unfinished}"]).is_empty() {
            assert!(up.try_wait().unwrap().is_none() && started.elapsed().as_secs() < 300);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(1500)).await;
        up.kill().unwrap();
        up.wait().unwrap();
        eprintln!("{} {}: rondine up killed", self.name, self.version);
    }
    fn built_with(&self, what: &'static str) -> App {
        let mut a = self.clone();
        a.more.push((what, "1".to_owned()));
        a
    }
    fn with(&self, options: &str) -> App {
        let mut a = self.clone();
        a.more.push(("NOTES_OPTIONS", options.to_owned()));
        a
    }
    async fn up(&self) -> Result<String, String> {
        // requests go on meanwhile
        let own = self.clone();
        tokio::task::spawn_blocking(move || own.rondine(&["up", "test", "--yes"], "")).await.unwrap()
    }
    fn preview(&self) -> String {
        let all = self.rondine(&["preview", "test"], "").unwrap();
        all.split_once("\nhere ").map_or(String::new(), |(_, plan)| plan.to_owned())
    }
    async fn ask(&self, method: &str, path: &str) -> Result<(u16, Value), String> {
        self.send(method, path, None).await
    }
    async fn send(&self, method: &str, path: &str, body: Option<Value>) -> Result<(u16, Value), String> {
        let http = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(30)).build().unwrap();
        static NODE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
        let url = format!("http://{}:31080{path}", NODE.get_or_init(node));
        let mut req = http.request(method.parse().unwrap(), url).header("host", format!("{}.{DOMAIN}", self.base()));
        if let Some(b) = body {
            req = req.json(&b);
        }
        let res = req.send().await.map_err(|e| e.to_string())?;
        let status = res.status().as_u16();
        let body = res.text().await.map_err(|e| e.to_string())?;
        Ok((status, serde_json::from_str(&body).unwrap_or(Value::String(body))))
    }
    async fn about(&self) -> Value {
        self.ask("GET", "/about").await.unwrap().1
    }
    /// What happened → the version that worked on it.
    async fn events(&self, kind: &str) -> BTreeMap<String, String> {
        let (status, all) = self.ask("GET", &format!("/events/{kind}")).await.unwrap();
        assert_eq!(status, 200, "{all}");
        let of = |e: &Value, k: &str| e[k].as_str().unwrap().to_owned();
        all.as_array().unwrap().iter().map(|e| (of(e, "what"), of(e, "version"))).collect()
    }
    /// Waits until all of these have happened.
    async fn happened(&self, kind: &str, wanted: &BTreeSet<String>, seconds: u64) {
        let started = Instant::now();
        loop {
            let have = self.events(kind).await;
            let missing: Vec<&String> = wanted.iter().filter(|w| !have.contains_key(*w)).collect();
            if missing.is_empty() {
                eprintln!("{kind}: {} after {} s", wanted.len(), started.elapsed().as_secs());
                return;
            }
            assert!(started.elapsed().as_secs() < seconds, "{kind}: {} of {} are missing: {missing:?}", missing.len(), wanted.len());
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

/// Somebody who writes notes all the time.
struct Writer {
    stop: Arc<AtomicBool>,
    done: tokio::task::JoinHandle<(BTreeSet<String>, Vec<String>)>,
}

impl Writer {
    fn start(app: &App, prefix: &'static str) -> Writer {
        let (app, stop) = (app.clone(), Arc::new(AtomicBool::new(false)));
        let ends = stop.clone();
        let done = tokio::spawn(async move {
            let (mut written, mut failed) = (BTreeSet::new(), Vec::new());
            for n in 0.. {
                if ends.load(SeqCst) {
                    break;
                }
                let id = format!("{prefix}-{n:04}");
                match app.ask("POST", &format!("/notes/{id}")).await {
                    Ok((201, _)) => drop(written.insert(id)),
                    e => failed.push(format!("{id}: {e:?}")),
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            (written, failed)
        });
        Writer { stop, done }
    }
    /// All that were written. None may have failed.
    async fn stop(self) -> BTreeSet<String> {
        self.stop.store(true, SeqCst);
        let (written, failed) = self.done.await.unwrap();
        assert!(failed.is_empty(), "{} written, {} failed: {failed:#?}", written.len(), failed.len());
        written
    }
}

/// The schedule has run in every minute from the first to this one.
async fn every_minute(app: &App) {
    let wanted = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64 / 60;
    let started = Instant::now();
    loop {
        let ran: BTreeSet<i64> = app.events("schedule").await.keys().map(|t| rondine::Timestamp::parse_rfc3339(t).unwrap().as_millis() / 60_000).collect();
        if ran.last().is_some_and(|l| *l >= wanted) {
            let (first, last) = (*ran.first().unwrap(), *ran.last().unwrap());
            assert_eq!(ran, (first..=last).collect(), "a minute is missing");
            eprintln!("schedule: {} minutes", ran.len());
            return;
        }
        assert!(started.elapsed().as_secs() < 90, "no run at {wanted}: {ran:?}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn sql(app: &str, text: &str) -> String {
    let primary = k(&["-n", SYSTEM, "get", "cluster", "postgres", "-o", "jsonpath={.status.currentPrimary}"]);
    k(&["-n", SYSTEM, "exec", &primary, "-c", "postgres", "--", "psql", "-U", "postgres", "-d", app, "-Atc", text])
}

/// Waits until the pods of earlier versions are gone.
async fn only_the_newest(namespace: &str) {
    let started = Instant::now();
    loop {
        let revisions = k(&["-n", namespace, "get", "revisions", "-o", "jsonpath={.items[*].metadata.name}"]).replace(' ', ",");
        let old = k(&["-n", namespace, "get", "pods", "-l", &format!("serving.knative.dev/revision,serving.knative.dev/revision notin ({revisions})"), "-o", "name"]);
        if old.is_empty() {
            return;
        }
        assert!(started.elapsed().as_secs() < 120, "{old}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn no_more_apps() {
    for a in ["notes", "other", "pulled", "set", "alone", "sleeper", "shop", "bills", "scanner", "apart"] {
        let _ = App::new(a).rondine(&["down", "test", "--delete-data", "--yes"], "");
        k(&["delete", "namespace", &format!("{a}-test-here"), "--ignore-not-found"]);
    }
    k(&["-n", SYSTEM, "delete", "service", "files-test", "--ignore-not-found"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn apps_come_and_go() {
    if context().is_none() {
        return;
    }
    cluster().await;
    no_more_apps();
    let notes = App::new("notes");
    let p = notes.preview();
    assert!(p.contains("+ service   web") && p.contains("rondine secret set test PASSWORD"), "{p}");
    notes.rondine(&["secret", "set", "test", "PASSWORD"], "of notes").unwrap();
    notes.up().await.unwrap();
    assert_eq!(notes.about().await, serde_json::json!({ "app": "notes", "version": "1", "cloud": "k8s", "secret": "of notes" }));
    let p = notes.preview();
    assert!(changes(&p).is_empty() && p.contains(NEVER_SLEEPS), "{p}");

    // all that can happen, while nothing else does
    assert_eq!(notes.ask("POST", "/notes/first").await.unwrap().0, 201);
    let first = BTreeSet::from(["first".to_owned()]);
    notes.happened("change", &first, 20).await;
    notes.happened("message", &first, 20).await;
    notes.happened("file", &BTreeSet::from(["first.txt".to_owned()]), 60).await;
    every_minute(&notes).await;

    // a version whose `work` runs, and whose `web` doesn't: the one before goes on with everything
    let writer = Writer::start(&notes, "broken");
    let e = notes.version("broken").up().await.unwrap_err();
    assert!(e.contains("this version is broken") && e.contains("The version before it runs again"), "{e}");
    assert_eq!(notes.about().await["version"], "1");
    let mut written = writer.stop().await;
    notes.happened("change", &written, 30).await;
    notes.happened("message", &written, 30).await;
    every_minute(&notes).await;
    // what only the broken one had a handler for waits for nobody
    assert_eq!(sql("notes-test-here", "select count(*) from feeds where feeds::text like '%audited%'"), "0");
    assert_eq!(sql("notes-test-here", "select count(*) from changes"), "0");
    assert!(!notes.preview().contains("wasn't finished"));

    // and a version that works
    let writer = Writer::start(&notes, "second");
    notes.version("2").up_killed().await;
    assert!(notes.version("2").preview().contains("wasn't finished"));
    notes.version("2").up().await.unwrap();
    assert!(!notes.version("2").preview().contains("wasn't finished"));
    tokio::time::sleep(Duration::from_secs(5)).await;
    written.extend(writer.stop().await);
    notes.happened("change", &written, 30).await;
    notes.happened("message", &written, 30).await;
    assert_eq!(notes.about().await["version"], "2");
    // Knative lets the old pods go on for half a minute, and they may still take work in that time
    only_the_newest("notes-test-here").await;
    assert_eq!(notes.ask("POST", "/notes/last").await.unwrap().0, 201);
    notes.happened("change", &BTreeSet::from(["last".to_owned()]), 20).await;
    assert_eq!(notes.events("change").await["last"], "2");
    every_minute(&notes).await;

    let other = App::new("other");
    other.rondine(&["secret", "set", "test", "PASSWORD"], "of the other").unwrap();
    other.up().await.unwrap();
    assert_eq!((other.about().await["app"].clone(), other.about().await["secret"].clone()), ("other".into(), "of the other".into()));
    assert!(other.events("change").await.is_empty());
    apart("other-test-here", "notes-test-here").await;
    apart("notes-test-here", "other-test-here").await;

    // without the app, its data stays
    notes.version("2").rondine(&["down", "test", "--yes"], "").unwrap();
    k(&["-n", "notes-test-here", "wait", "--for=delete", "pod", "--all", "--timeout=120s"]);
    assert_eq!(notes.ask("GET", "/about").await.unwrap().0, 404);
    notes.version("2").up().await.unwrap();
    assert!(notes.events("change").await.contains_key("last"));
    assert_eq!(notes.about().await["secret"], "of notes");

    // and now with it
    notes.version("2").rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
    assert!(try_k(&["get", "namespace", "notes-test-here"]).is_err());
    assert_eq!(k(&["get", "database,databaserole,secret,clusterdomainclaim", "-A", "-o", "name"]).lines().filter(|l| l.contains("notes-test-here")).count(), 0);
    assert_eq!(sql("postgres", "select (select count(*) from pg_database where datname like 'notes%') + (select count(*) from pg_roles where rolname like 'notes%')"), "0");
    let all = k(&["-n", SYSTEM, "exec", "files-0", "--", "sh", "-c", "printf 's3.user.list\\ns3.policy -list\\ns3.bucket.list\\n' | weed shell -master=localhost:9333"]);
    assert!(!all.contains("notes-test") && all.contains("other-test"), "{all}");
    assert_eq!(other.ask("POST", "/notes/alone").await.unwrap().0, 201);
    other.happened("file", &BTreeSet::from(["alone.txt".to_owned()]), 60).await;
    no_more_apps();
}

/// What a preview says about the schedule that runs every minute.
const NEVER_SLEEPS: &str = "runs so often that the app never sleeps";

/// The lines of a preview that say that something changes, or that something needs attention.
fn changes(preview: &str) -> Vec<&str> {
    preview.lines().filter(|l| !l.contains(NEVER_SLEEPS) && ["  + ", "  ~ ", "  - ", "  ! "].iter().any(|m| l.starts_with(m))).collect()
}

fn services(base: &str) -> (Value, Value) {
    let of = |name: &str| serde_json::from_str::<Value>(&k(&["-n", base, "get", "ksvc", name, "-o", "json"])).unwrap()["spec"].clone();
    (of("web"), of("work"))
}

/// Every option of an app is in the preview, gets into the cluster, and goes away again. Patches can't take what Rondine relies on.
#[tokio::test(flavor = "multi_thread")]
async fn settings_of_an_app() {
    if context().is_none() {
        return;
    }
    cluster().await;
    no_more_apps();
    let plain = App::new("set");
    plain.rondine(&["secret", "set", "test", "PASSWORD"], "x").unwrap();
    plain.up().await.unwrap();
    let before = services("set-test-here");

    let all = plain.with("all");
    let p = all.preview();
    let words = |part: &str, kind: &str| p.lines().find(|l| l.contains(kind) && l.contains(&format!(" {part} "))).unwrap_or_else(|| panic!("no {kind} of {part}: {p}")).to_owned();
    for w in ["memory 128 MB", "CPU 0.05", "CPU limit 1.5", "maximum instances 7", "requests per instance 33", "scale to zero after 420 s", "scale down delay 20 s", "nodes with kubernetes.io/os=linux", "tolerates for", "always on 1"] {
        assert!(words("web", "options").contains(w), "{w}: {p}");
    }
    for w in ["memory 160 MB", "CPU 0.06", "CPU limit 1.5", "maximum instances 5", "requests per instance 4", "scale to zero after 480 s", "tolerates for"] {
        assert!(words("work", "options").contains(w), "{w}: {p}");
    }
    assert!(words("web", "patch").contains("metadata.annotations.example.com/team") && words("work", "patch").contains("timeoutSeconds"), "{p}");
    all.up().await.unwrap();
    assert!(changes(&all.preview()).is_empty());
    assert_eq!(all.about().await["app"], "set");
    let (web, work) = services("set-test-here");
    let of = |s: &Value| {
        let (t, c) = (&s["template"], &s["template"]["spec"]["containers"][0]["resources"]);
        let scale = |k: &str| t["metadata"]["annotations"][format!("autoscaling.knative.dev/{k}")].as_str().unwrap_or_default().to_owned();
        let limits = ["requests", "limits"].map(|k| format!("{} {}", c[k]["cpu"].as_str().unwrap(), c[k]["memory"].as_str().unwrap())).join(", ");
        format!("{limits}, {} {} {} {}, {} {} {}", scale("min-scale"), scale("max-scale"), scale("scale-to-zero-pod-retention-period"), scale("scale-down-delay"), t["spec"]["containerConcurrency"], t["spec"]["nodeSelector"], t["spec"]["tolerations"][0]["value"])
    };
    assert_eq!(of(&web), r#"50m 128Mi, 1500m 128Mi, 1 7 420s 20s, 33 {"kubernetes.io/os":"linux"} "apps""#);
    assert_eq!(of(&work), r#"60m 160Mi, 1500m 160Mi,  5 480s 20s, 4 {"kubernetes.io/os":"linux"} "apps""#);
    assert_eq!(work["template"]["spec"]["timeoutSeconds"], 600);
    assert!(web["template"]["spec"]["containers"][0]["env"].to_string().contains("EXTRA"));

    // without them, everything is as it was
    assert!(!changes(&plain.preview()).is_empty());
    plain.up().await.unwrap();
    assert_eq!(services("set-test-here"), before);
    assert_eq!(k(&["-n", "set-test-here", "get", "ksvc", "web", "-o", r"jsonpath={.metadata.annotations.example\.com/team}"]), "");
    assert!(changes(&plain.preview()).is_empty());

    let refused = |a: &App| a.rondine(&["preview", "test"], "").unwrap_err();
    let e = refused(&plain.with("another image"));
    assert!(e.contains("the patch of `web` can't change `spec.template.spec.containers.0.image`"), "{e}");
    let e = refused(&plain.with("a feature"));
    assert!(e.contains("kubernetes.podspec-hostnetwork"), "{e}");
    let e = refused(&plain.with("dedicated"));
    assert!(e.contains("Rondine doesn't move them"), "{e}");
    plain.rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
}

/// An app with a PostgreSQL of its own, and one whose documents and files are where somebody else looks after them.
#[tokio::test(flavor = "multi_thread")]
async fn data_of_its_own() {
    if context().is_none() {
        return;
    }
    cluster().await;
    no_more_apps();
    let app = App::new("alone");
    let production = |options: &str| App { more: vec![("NOTES_PRODUCTION", "1".into()), ("NOTES_OPTIONS", options.into())], ..app.clone() };
    let e = production("one instance").rondine(&["preview", "test"], "").unwrap_err();
    assert!(e.contains("PostgreSQL has one instance") && e.contains(".accept_data_loss()"), "{e}");
    let p = production("one instance is fine").preview();
    assert!(changes(&p).iter().any(|l| l.contains("PostgreSQL has one instance")), "{p}");

    let own = app.with("dedicated");
    own.rondine(&["secret", "set", "test", "PASSWORD"], "x").unwrap();
    let p = own.preview();
    assert!(p.contains("memory 300 MB, disk 1 GB, work_mem = 5MB"), "{p}");
    own.up().await.unwrap();
    assert!(changes(&own.preview()).is_empty());
    let first = BTreeSet::from(["first".to_owned()]);
    assert_eq!(own.ask("POST", "/notes/first").await.unwrap().0, 201);
    own.happened("change", &first, 20).await;
    own.happened("message", &first, 20).await;
    assert_eq!(sql("postgres", "select count(*) from pg_database where datname like 'alone%'"), "0", "nothing of it is in the shared one");
    let names = k(&["-n", SYSTEM, "get", "cluster", "-l", "rondine/app=alone", "-o", "jsonpath={.items[*].metadata.name}"]);
    assert_eq!(k(&["-n", SYSTEM, "get", "cluster", &names, "-o", "jsonpath={.status.readyInstances} {.spec.postgresql.parameters.work_mem}"]), "3 5MB");
    let m = own.rondine(&["metrics", "test"], "").unwrap();
    assert!(m.contains("waiting"), "{m}");
    let e = app.rondine(&["preview", "test"], "").unwrap_err();
    assert!(e.contains("are in the PostgreSQL `dedicated`"), "{e}");
    own.rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
    assert_eq!(k(&["-n", SYSTEM, "get", "cluster,pooler,database,databaserole,secret,pvc,pod", "-o", "name"]).lines().filter(|l| l.contains("alone")).count(), 0);

    // somebody else's: here a database and a storage that Rondine didn't make for this app
    let there = app.with("elsewhere");
    run(Command::new("kubectl").arg("--context").arg(context().unwrap()).args(["apply", "-f", "-"]), &format!("apiVersion: v1\nkind: Service\nmetadata: {{ name: files-test, namespace: {SYSTEM} }}\nspec: {{ type: NodePort, selector: {{ app: files }}, ports: [{{ port: 8333, nodePort: 31333 }}] }}\n")).unwrap();
    while tokio::net::TcpStream::connect(format!("{}:31333", node())).await.is_err() {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let key = |k8s: &str| k(&["-n", SYSTEM, "get", "secret", "files", "-o", &format!(r#"go-template={{{{index .data "{k8s}" | base64decode}}}}"#)]);
    let there = App { more: [there.more, vec![("NOTES_STORAGE", format!("http://{}:31333", node())), ("RONDINE_STORAGE_ACCESS_KEY", key("access-key")), ("RONDINE_STORAGE_SECRET_KEY", key("secret-key"))]].concat(), ..app.clone() };
    k(&["-n", SYSTEM, "delete", "secret", "elsewhere", "--ignore-not-found"]);
    let e = there.rondine(&["preview", "test"], "").unwrap_err();
    assert!(e.contains("there is no secret `elsewhere`"), "{e}");
    sql("postgres", "drop database if exists elsewhere with (force)");
    sql("postgres", "drop role if exists elsewhere");
    sql("postgres", "create role elsewhere login password 'theirs'");
    sql("postgres", "create database elsewhere owner elsewhere template template0 lc_collate 'C' lc_ctype 'C'");
    let ca = k(&["-n", SYSTEM, "get", "secret", "postgres-ca", "-o", r#"go-template={{index .data "ca.crt" | base64decode}}"#]);
    k(&["-n", SYSTEM, "create", "secret", "generic", "elsewhere", &format!("--from-literal=url=postgres://elsewhere:theirs@postgres-rw.{SYSTEM}.svc:5432/elsewhere"), &format!("--from-literal=ca.crt={ca}")]);
    there.rondine(&["secret", "set", "test", "PASSWORD"], "x").unwrap();
    there.up().await.unwrap();
    assert!(!there.preview().lines().any(|l| l.starts_with("  ~ ") || l.starts_with("  + ")));
    assert_eq!(there.ask("POST", "/notes/first").await.unwrap().0, 201);
    there.happened("change", &first, 20).await;
    there.happened("file", &BTreeSet::from(["first.txt".to_owned()]), 60).await;
    assert_ne!(sql("elsewhere", "select count(*) from docs"), "0");
    let second = App { name: "other", ..there.clone() };
    let e = second.rondine(&["preview", "test"], "").unwrap_err();
    assert!(e.contains("every app needs one of its own"), "{e}");
    there.rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
    assert_ne!(sql("elsewhere", "select count(*) from docs"), "0", "Rondine didn't make it, so it doesn't delete it");
    assert!(!k(&["-n", SYSTEM, "exec", "files-0", "--", "sh", "-c", "printf 's3.bucket.list\\n' | weed shell -master=localhost:9333"]).contains("alone"));
    sql("postgres", "drop database elsewhere with (force)");
    sql("postgres", "drop role elsewhere");
    k(&["-n", SYSTEM, "delete", "secret", "elsewhere"]);
    no_more_apps();
}

/// Nobody gets at the data of `b` with what `a` has.
async fn apart(a: &str, b: &str) {
    let of = |k: &str| given(a, k);
    let database = of("database");
    let own = database.rsplit_once('/').unwrap().0;
    let primary = k(&["-n", SYSTEM, "get", "cluster", "postgres", "-o", "jsonpath={.status.currentPrimary}"]);
    let ask = |database: &str| try_k(&["-n", SYSTEM, "exec", &primary, "-c", "postgres", "--", "psql", &format!("{own}/{database}?sslmode=require"), "-Atc", "select count(*) from docs"]);
    ask(a).unwrap();
    for database in [b, "postgres", "rondine"] {
        let e = ask(database).unwrap_err();
        assert!(e.contains("permission denied"), "{a} in {database}: {e}");
    }

    run(Command::new("kubectl").arg("--context").arg(context().unwrap()).args(["apply", "-f", "-"]), &format!("apiVersion: v1\nkind: Service\nmetadata: {{ name: files-test, namespace: {SYSTEM} }}\nspec: {{ type: NodePort, selector: {{ app: files }}, ports: [{{ port: 8333, nodePort: 31333 }}] }}\n")).unwrap();
    while tokio::net::TcpStream::connect(format!("{}:31333", node())).await.is_err() {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let storage = Storage::new(format!("http://{}:31333", node()), of("files-region"), of("files-access-key"), of("files-secret-key"));
    let bucket = |base: &str| -> String {
        let all = k(&["get", "namespace", base, "-o", r"jsonpath={.metadata.annotations.rondine/buckets}"]);
        serde_json::from_str::<HashMap<String, String>>(&all).unwrap()["papers"].clone()
    };
    let names = HashMap::from([("own".to_owned(), bucket(a)), ("theirs".to_owned(), bucket(b))]);
    let store = S3BlobStore::new(storage.client(), Arc::new(names));
    store.put("own", "mine", "x".into(), None).await.unwrap();
    store.delete("own", "mine").await.unwrap();
    for e in [store.put("theirs", "x", "x".into(), None).await.err(), store.get("theirs", "first.txt").await.err(), store.delete("theirs", "first.txt").await.err()] {
        let e = e.unwrap_or_else(|| panic!("{a} reached the files of {b}")).to_string();
        assert!(e.contains("AccessDenied") || e.contains("403"), "{e}");
    }

    let who = format!("--as=system:serviceaccount:{a}:app");
    for what in [["get", "secrets", "-n", b], ["get", "secrets", "-n", SYSTEM], ["get", "secrets", "-n", a]] {
        let can = try_k(&[&["auth", "can-i", &who], &what[..]].concat());
        assert!(can.as_ref().is_err_and(|e| e.trim() == "no"), "{what:?}: {can:?}");
    }
    eprintln!("{a} can't reach the data of {b}");
}

/// A registry with a password, which the nodes know under the name that it has on this computer.
#[tokio::test(flavor = "multi_thread")]
async fn images_from_a_registry() {
    let Some(context) = context() else { return };
    cluster().await;
    no_more_apps();
    let _ = run(Command::new("docker").args(["rm", "-f", "rondine-registry"]), "");
    docker(&[
        "run", "-d", "--name", "rondine-registry", "--network", "kind", "-p", "127.0.0.1:5001:5000", "-e", "REGISTRY_AUTH=htpasswd", "-e", "REGISTRY_AUTH_HTPASSWD_REALM=rondine", "-e", "REGISTRY_AUTH_HTPASSWD_PATH=/users",
        "-e", &format!("USERS={REGISTRY_USERS}"), "--entrypoint", "sh", "registry:2", "-c", "printf '%s' \"$USERS\" > /users && exec registry serve /etc/docker/registry/config.yml",
    ]);
    for node in docker(&["ps", "--filter", &format!("label=io.x-k8s.kind.cluster={}", context.trim_start_matches("kind-")), "--format", "{{.Names}}"]).lines() {
        docker(&["exec", node, "sh", "-c", "mkdir -p '/etc/containerd/certs.d/localhost:5001' && printf '[host.\"http://rondine-registry:5000\"]\\n' > '/etc/containerd/certs.d/localhost:5001/hosts.toml'"]);
    }
    let config = std::env::temp_dir().join("rondine-docker-config");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(config.join("config.json"), "{}").unwrap();
    let app = App { more: vec![("NOTES_REGISTRY", "localhost:5001/acme".into()), ("DOCKER_CONFIG", config.display().to_string())], ..App::new("pulled") };
    k(&["-n", SYSTEM, "delete", "secret", "pull", "--ignore-not-found"]);
    let e = app.up().await.unwrap_err();
    assert!(e.contains("there is no secret `pull`"), "{e}");

    let secret = |password: &str| {
        let made = k(&["-n", SYSTEM, "create", "secret", "docker-registry", "pull", "--docker-server=localhost:5001", "--docker-username=rondine", &format!("--docker-password={password}"), "--dry-run=client", "-o", "yaml"]);
        run(Command::new("kubectl").arg("--context").arg(&context).args(["apply", "-f", "-"]), &made).unwrap();
    };
    secret("wrong");
    let e = app.up().await.unwrap_err();
    assert!(e.contains("docker login localhost:5001"), "{e}");
    // as `docker login` writes it
    std::fs::write(config.join("config.json"), r#"{"auths":{"localhost:5001":{"auth":"cm9uZGluZTpyb25kaW5lLXNlY3JldA=="}}}"#).unwrap();
    let e = app.up().await.unwrap_err();
    assert!(e.contains("doesn't start") && e.contains("401"), "{e}");
    secret("rondine-secret");
    app.up().await.unwrap();
    assert_eq!(app.about().await["app"], "pulled");
    let image = k(&["-n", "pulled-test-here", "get", "ksvc", "web", "-o", "jsonpath={.spec.template.spec.containers[0].image}"]);
    assert!(image.starts_with("localhost:5001/acme/pulled-test-here@sha256:"), "{image}");

    // and so does the image of a job with a base
    let tool = app.with("small jobs").built_with("NOTES_TOOL");
    tool.rondine(&["secret", "set", "test", "PASSWORD"], "x").unwrap();
    tool.up().await.unwrap();
    let p = tool.preview();
    assert!(changes(&p).is_empty(), "{p}");
    assert_eq!(tool.ask("POST", "/tools/one").await.unwrap().0, 200);
    let started = Instant::now();
    let done = loop {
        let i = tool.ask("GET", "/tools/one").await.unwrap().1;
        if !i["finished"].is_null() {
            break i;
        }
        assert!(started.elapsed().as_secs() < 180, "{i} {}", k(&["-n", &tool.base(), "get", "jobs,pods", "-o", "wide"]));
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    assert!(done["output"].as_str().is_some_and(|o| o.starts_with("on tool-")), "{done}");
    let image = job_pods(&tool.base())[0]["spec"]["containers"][0]["image"].as_str().unwrap().to_owned();
    assert!(image.starts_with("localhost:5001/acme/pulled-test-here-"), "{image}");

    // the dispatcher comes from there too
    std::env::set_var("DOCKER_CONFIG", &config);
    cluster_with(Some("localhost:5001/acme")).await;
    // (pods of the one before count as running until they have ended)
    let started = Instant::now();
    loop {
        let images = k(&["-n", SYSTEM, "get", "pods", "-l", "app=dispatcher", "--field-selector=status.phase=Running", "-o", "jsonpath={.items[*].spec.containers[0].image}"]);
        let mut all = images.split_whitespace().peekable();
        if all.peek().is_some() && all.all(|i| i.starts_with("localhost:5001/acme/dispatcher@sha256:")) {
            break;
        }
        assert!(started.elapsed().as_secs() < 90, "{images}");
        std::thread::sleep(Duration::from_secs(1));
    }
    assert_eq!(app.ask("POST", "/notes/one").await.unwrap().0, 201);
    app.happened("change", &BTreeSet::from(["one".to_owned()]), 60).await;
    std::env::remove_var("DOCKER_CONFIG");
    cluster().await;
    app.rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
    k(&["-n", SYSTEM, "delete", "secret", "pull"]);
    docker(&["rm", "-f", "rondine-registry"]);
}

fn pods(base: &str) -> usize {
    k(&["-n", base, "get", "pods", "-o", "name"]).lines().count()
}

/// Waits until an app has no pod at all.
async fn asleep(base: &str) {
    let started = Instant::now();
    while pods(base) > 0 {
        assert!(started.elapsed().as_secs() < 170, "{}", k(&["-n", base, "get", "pods", "-o", "wide"]));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    eprintln!("asleep after {} s", started.elapsed().as_secs());
}

fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

/// When this happened to one message or to the schedule, read where it doesn't wake the app.
fn times(base: &str, kind: &str, id: &str) -> Vec<i64> {
    let all = sql(base, &format!("select body from docs where tbl = 'events' and body::jsonb->>'kind' = '{kind}' order by updated_at"));
    let what = all.lines().map(|l| serde_json::from_str::<Value>(l).unwrap()["what"].as_str().unwrap().to_owned());
    what.filter_map(|w| w.strip_prefix(&format!("{id} ")).map(|t| t.parse().unwrap())).collect()
}

/// Waits for that.
async fn done(base: &str, kind: &str, id: &str, seconds: u64) -> i64 {
    let started = Instant::now();
    loop {
        if let [one, ..] = times(base, kind, id)[..] {
            return one;
        }
        assert!(started.elapsed().as_secs() < seconds, "no {kind} of {id}: {}", k(&["-n", SYSTEM, "logs", "-l", "app=dispatcher", "--tail=30"]));
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn kill_dispatcher() {
    k(&["-n", SYSTEM, "delete", "pod", "-l", "app=dispatcher", "--grace-period=0", "--force"]);
}

fn dispatchers(n: usize) {
    k(&["-n", SYSTEM, "scale", "deployment", "dispatcher", &format!("--replicas={n}")]);
    if n == 0 {
        k(&["-n", SYSTEM, "wait", "--for=delete", "pod", "-l", "app=dispatcher", "--timeout=60s"]);
    }
}

/// An app without a pod wakes for a request, a delayed message and a schedule, and no work is lost when the dispatcher dies.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_sleeps_and_wakes() {
    if context().is_none() {
        return;
    }
    let spec = cluster().await;
    no_more_apps();
    let plan = Cluster::connect(spec.clone()).await.unwrap().plan().await.unwrap();
    assert!(!plan.has_changes(), "{plan:?}");
    let zones: BTreeSet<String> = k(&["-n", SYSTEM, "get", "pods", "-l", "app=dispatcher", "--field-selector=status.phase=Running", "-o", "jsonpath={.items[*].spec.nodeName}"])
        .split(' ')
        .map(|n| k(&["get", "node", n, "-o", r"jsonpath={.metadata.labels.topology\.kubernetes\.io/zone}"]))
        .collect();
    assert!(zones.len() >= 2, "{zones:?}");

    let mut app = App::new("sleeper").with("sleepy");
    app.more.push(("NOTES_SLEEPS", "1".into()));
    let base = app.base();
    app.rondine(&["secret", "set", "test", "PASSWORD"], "x").unwrap();
    app.up().await.unwrap();
    let p = app.preview();
    assert!(changes(&p).is_empty() && !p.contains(NEVER_SLEEPS), "{p}");
    let later = |id: &'static str, after: u64, takes: u64| {
        let app = app.clone();
        async move {
            let (status, at) = app.send("POST", &format!("/later/{id}"), Some(serde_json::json!({ "after": after, "takes": takes }))).await.unwrap();
            assert_eq!(status, 200, "{at}");
            at.as_i64().unwrap()
        }
    };

    // a request
    asleep(&base).await;
    let started = Instant::now();
    assert_eq!(app.about().await["app"], "sleeper");
    eprintln!("a request woke it in {} ms", started.elapsed().as_millis());

    // a delayed message
    let due = later("delayed", 80, 0).await;
    asleep(&base).await;
    assert!(times(&base, "begin", "delayed").is_empty());
    let late = done(&base, "begin", "delayed", 120).await - due;
    eprintln!("a delayed message began {late} ms after it was due");
    assert!((0..30_000).contains(&late), "{late}");

    // what is due while there is no dispatcher waits for the next one
    let due = later("waiting", 40, 0).await;
    dispatchers(0);
    asleep(&base).await;
    while now() < due + 10_000 {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(times(&base, "begin", "waiting").is_empty() && pods(&base) == 0);
    dispatchers(2);
    done(&base, "end", "waiting", 60).await;

    // the dispatcher dies while it waits for a handler, which goes on, and nobody else begins with it
    later("interrupted", 1, 25).await;
    done(&base, "begin", "interrupted", 40).await;
    kill_dispatcher();
    done(&base, "end", "interrupted", 60).await;
    // and with many at once
    for n in 0..30 {
        assert_eq!(app.ask("POST", &format!("/notes/many-{n}")).await.unwrap().0, 201);
        if n == 15 {
            kill_dispatcher();
        }
    }
    let many: BTreeSet<String> = (0..30).map(|n| format!("many-{n}")).collect();
    app.happened("change", &many, 60).await;
    app.happened("message", &many, 60).await;
    app.happened("file", &many.iter().map(|m| format!("{m}.txt")).collect(), 120).await;
    assert_eq!((times(&base, "begin", "interrupted").len(), times(&base, "end", "interrupted").len()), (1, 1));

    // a schedule: nobody asks the app for anything any more
    asleep(&base).await;
    let ran = || sql(&base, "select count(*) from docs where tbl = 'events' and body::jsonb->>'kind' = 'schedule'").parse::<usize>().unwrap();
    let (before, started) = (ran(), Instant::now());
    while ran() == before {
        assert!(started.elapsed().as_secs() < 230, "the schedule didn't run");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    eprintln!("the schedule woke it {} ms after the minute began", now() % 60_000);
    let all: Vec<i64> = app.events("schedule").await.keys().map(|t| rondine::Timestamp::parse_rfc3339(t).unwrap().as_millis() / 180_000).collect();
    assert_eq!(all, (all[0]..=*all.last().unwrap()).collect::<Vec<_>>(), "a run is missing");

    // `down` with the data goes through although the dispatcher asks that database
    app.rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
    assert_eq!(k(&["-n", SYSTEM, "get", "secret", "dispatcher-apps", "-o", "jsonpath={.data.sleeper-test-here}"]), "");
    assert_eq!(sql("postgres", "select count(*) from pg_database where datname like 'sleeper%'"), "0");

    // the dispatcher goes with the cluster
    no_more_apps();
    Cluster::connect(spec).await.unwrap().down(true, |l| eprintln!("    {l}")).await.unwrap();
    assert_eq!(k(&["get", "clusterrole,clusterrolebinding,namespace", "-o", "name"]).lines().filter(|l| l.contains("rondine") || l.contains("dispatcher")).count(), 0);
}

/// A private app answers the app that declares a call to it, also when it has to wake up for that, and nobody else.
#[tokio::test(flavor = "multi_thread")]
async fn a_private_app_is_called() {
    if context().is_none() {
        return;
    }
    cluster().await;
    no_more_apps();
    let bills = App::new("bills").with("sleepy").built_with("NOTES_SLEEPS").built_with("NOTES_PRIVATE");
    let shop = App::new("shop").built_with("NOTES_CALLS");
    let other = App::new("other");
    for a in [&bills, &shop, &other] {
        a.rondine(&["secret", "set", "test", "PASSWORD"], "x").unwrap();
    }
    // the other one has to be there first
    assert!(shop.preview().contains("`bills` isn't deployed in this cluster"));
    let e = shop.up().await.unwrap_err();
    assert!(e.contains("deploy it first") && services_of("shop-test-here") == 0, "{e}");

    bills.up().await.unwrap();
    assert!(shop.preview().contains("+ call      bills"));
    shop.up().await.unwrap();
    other.up().await.unwrap();
    for a in [&shop, &bills] {
        let p = a.preview();
        assert!(changes(&p).is_empty(), "{p}");
    }
    let get = |app: &App, path: String| {
        let app = app.clone();
        async move {
            let (status, v) = app.ask("GET", &path).await.unwrap();
            assert_eq!(status, 200, "{v}");
            (v["status"].as_u64().unwrap(), v["body"].as_str().unwrap().to_owned())
        }
    };
    let (status, about) = get(&shop, "/call?path=/about".into()).await;
    assert!(status == 200 && about.contains(r#""app":"bills""#), "{status} {about}");
    // an answer that isn't a success comes back too, and a query string is part of what is signed
    assert_eq!(get(&shop, "/call?path=/nothing%3Fa=b%26c=%2525".into()).await.0, 404);

    // those who only know the address, which is the same for everybody: another app, and this one without its key
    for a in [&other, &shop] {
        let (status, why) = get(a, "/reach?path=/about".into()).await;
        assert!(status == 403 && why.contains("this app is private"), "{status} {why}");
        assert_eq!(get(a, "/reach?path=/_rondine/settle".into()).await.0, 404);
    }
    assert_eq!(bills.ask("GET", "/about").await.unwrap().0, 404, "it has no public name");

    // a call later, which wakes it
    asleep("bills-test-here").await;
    let started = Instant::now();
    assert_eq!(get(&shop, "/call?path=/about".into()).await.0, 200);
    eprintln!("a call woke it in {} ms", started.elapsed().as_millis());
    asleep("bills-test-here").await;
    assert_eq!(shop.ask("POST", "/call/later").await.unwrap().0, 200);
    while !get(&shop, "/call?path=/events/change".into()).await.1.contains("later") {
        assert!(started.elapsed().as_secs() < 300);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    // with its data its key is gone too, so the caller gets the new one
    bills.rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
    bills.up().await.unwrap();
    assert!(shop.preview().contains("~ call      bills"));
    assert_eq!(get(&shop, "/call?path=/about".into()).await.0, 403);
    shop.up().await.unwrap();
    assert_eq!(get(&shop, "/call?path=/about".into()).await.0, 200);
    no_more_apps();
}

fn services_of(base: &str) -> usize {
    k(&["-n", base, "get", "ksvc", "-o", "name"]).lines().count()
}

/// The pods of an app's jobs.
fn job_pods(base: &str) -> Vec<Value> {
    serde_json::from_str::<Value>(&k(&["-n", base, "get", "pods", "-l", "batch.kubernetes.io/job-name", "-o", "json"])).unwrap()["items"].as_array().unwrap().clone()
}

/// A long job goes on while its app gets another version, and uses the one it began with. One that is killed goes on from its checkpoint.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_survives_a_deploy() {
    if context().is_none() {
        return;
    }
    cluster().await;
    no_more_apps();
    let app = App::new("scanner").with("small jobs").built_with("NOTES_JOBS");
    let base = app.base();
    app.rondine(&["secret", "set", "test", "PASSWORD"], "of the job").unwrap();
    let p = app.preview();
    assert!(p.contains("+ jobs      small") && p.contains("+ patch     jobs"), "{p}");
    app.up().await.unwrap();
    let p = app.preview();
    assert!(changes(&p).is_empty(), "{p}");

    // what runs here gets hold of no node, and only `work` may start jobs
    let pod = |spec: Value| run(Command::new("kubectl").args(["--context", &context().unwrap(), "-n", &base, "create", "--dry-run=server", "-f", "-"]), &serde_json::json!({ "apiVersion": "v1", "kind": "Pod", "metadata": { "name": "x" }, "spec": spec }).to_string());
    let e = pod(serde_json::json!({ "containers": [{ "name": "x", "image": "x" }], "volumes": [{ "name": "x", "hostPath": { "path": "/" } }] })).unwrap_err();
    assert!(e.contains("violates PodSecurity"), "{e}");
    let may = |what: &[&str]| try_k(&[&["auth", "can-i", "-n", &base, "--as", &format!("system:serviceaccount:{base}:app")], what].concat()).is_ok();
    assert!(may(&["create", "jobs"]) && may(&["list", "pods"]) && !may(&["get", "secrets"]) && !may(&["create", "pods"]));
    let token = |service: &str| k(&["-n", &base, "get", "pods", "-l", &format!("serving.knative.dev/service={service}"), "-o", "json"]).contains("serviceAccountToken");
    assert!(!token("web") && token("work"));

    let scan = |id: &'static str| {
        let app = app.clone();
        async move { app.ask("GET", &format!("/scans/{id}")).await.unwrap().1 }
    };
    let until = |id: &'static str, state: &'static str, attempt: u64, seconds: u64| async move {
        let started = Instant::now();
        loop {
            let i = scan(id).await;
            if i["state"] == state && i["attempt"] == attempt {
                eprintln!("{id}: {state} after {} ms", started.elapsed().as_millis());
                return i;
            }
            assert!(started.elapsed().as_secs() < seconds, "{id} is not {state}: {i}\n{}", k(&["-n", "scanner-test-here", "get", "jobs,pods", "-o", "wide"]));
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    for id in ["long", "killed", "cancelled"] {
        assert_eq!(app.ask("POST", &format!("/scans/{id}")).await.unwrap().0, 200);
    }
    for id in ["long", "killed", "cancelled"] {
        until(id, "running", 1, 120).await;
    }
    // once it has copied its file, the checkpoint is there
    let started = Instant::now();
    while sql(&base, "select count(*) from docs where tbl = 'job-runs' and body::jsonb->>'part' = 'checkpoint'") != "3" {
        assert!(started.elapsed().as_secs() < 90, "no checkpoints: {}", sql(&base, "select body from docs where tbl = 'job-runs'"));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let of = |pods: &[Value]| pods.iter().map(|p| (p["metadata"]["uid"].as_str().unwrap().to_owned(), p["status"]["phase"].as_str().unwrap().to_owned())).collect::<BTreeMap<_, _>>();
    let before = of(&job_pods(&base));
    assert!(before.len() == 3 && before.values().all(|p| p == "Running"), "{before:?}");

    app.version("2").up().await.unwrap();
    assert_eq!(app.about().await["version"], "2");
    only_the_newest(&base).await;
    assert_eq!(of(&job_pods(&base)), before);

    // the new version looks after them
    let finish = |id: &'static str| {
        let app = app.clone();
        async move {
            let started = Instant::now();
            loop {
                match app.ask("POST", &format!("/scans/{id}/finish")).await.unwrap() {
                    (200, v) => return v,
                    (503, _) if started.elapsed().as_secs() < 180 => {}
                    e => panic!("{id}: {e:?}"),
                }
            }
        }
    };
    assert_eq!(finish("long").await, "1");
    let i = until("long", "completed", 1, 120).await;
    assert_eq!(i["output"], serde_json::json!({ "version": "1", "bytes": 100_000, "secret": "of the job", "began": 1 }));
    app.happened("job", &BTreeSet::from(["long 1".to_owned()]), 60).await;

    // one dies, and its next attempt is of the new version
    let name = |id: &str| sql(&base, &format!("select body::jsonb->'body'->'run'->>'handle' from docs where tbl = 'job-runs' and body::jsonb->>'part' = 'run' and body::jsonb->>'run' = 'scan/{id}'"));
    let pods = job_pods(&base);
    let job = name("killed");
    let p = pods.iter().find(|p| p["metadata"]["labels"]["batch.kubernetes.io/job-name"] == job.as_str()).unwrap();
    let id = p["status"]["containerStatuses"][0]["containerID"].as_str().unwrap().trim_start_matches("containerd://").to_owned();
    // at once: one that is only asked to stop could still complete
    docker(&["exec", p["spec"]["nodeName"].as_str().unwrap(), "crictl", "stop", "--timeout", "0", &id]);
    let i = until("killed", "interrupted", 1, 180).await;
    assert!(i["error"]["message"].as_str().unwrap().contains("it was killed"), "{i}");
    app.version("2").rondine(&["jobs", "again", "test", "scan", "killed"], "").unwrap();
    assert_eq!(finish("killed").await, "2");
    let i = until("killed", "completed", 2, 120).await;
    assert_eq!((&i["output"]["version"], &i["output"]["began"]), (&"2".into(), &1.into()), "{i}");

    let job = name("cancelled");
    app.version("2").rondine(&["jobs", "cancel", "test", "scan", "cancelled", "--yes"], "").unwrap();
    until("cancelled", "cancelled", 1, 180).await;
    assert!(try_k(&["-n", &base, "get", "job", &job]).is_err(), "its Job is gone");

    let log = app.version("2").rondine(&["logs", "test", "--since", "1h"], "").unwrap();
    assert!(log.contains("scanning with version 1") && log.contains("scanning with version 2"), "{log}");

    // `down` ends what runs
    assert_eq!(app.ask("POST", "/scans/last").await.unwrap().0, 200);
    until("last", "running", 1, 120).await;
    app.version("2").rondine(&["down", "test", "--yes"], "").unwrap();
    k(&["-n", &base, "wait", "--for=delete", "pod", "--all", "--timeout=120s"]);
    app.version("2").rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
    no_more_apps();
}

/// Something outside the cluster that is there for the tests, with a certificate from an authority that only they have.
struct Beside {
    name: &'static str,
    host: &'static str,
    ip: String,
}

struct Authority {
    cert: rcgen::Certificate,
    issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
}

impl Authority {
    fn new() -> Authority {
        let mut of = rcgen::CertificateParams::default();
        of.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        of.distinguished_name.push(rcgen::DnType::CommonName, "Acme");
        let key = rcgen::KeyPair::generate().unwrap();
        Authority { cert: of.self_signed(&key).unwrap(), issuer: rcgen::Issuer::new(of, key) }
    }
    /// Writes a certificate and its key into a directory.
    fn issue(&self, names: &[&str], at: &std::path::Path) {
        let mut of = rcgen::CertificateParams::new(names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>()).unwrap();
        of.serial_number = Some((now() as u64).into());
        of.use_authority_key_identifier_extension = true;
        let key = rcgen::KeyPair::generate().unwrap();
        let _ = std::fs::remove_dir_all(at);
        std::fs::create_dir_all(at).unwrap();
        std::fs::write(at.join("cert.pem"), of.signed_by(&key, &self.issuer).unwrap().pem()).unwrap();
        std::fs::write(at.join("key.pem"), key.serialize_pem()).unwrap();
    }
}

impl Beside {
    /// A container that waits for its certificate, because that has its address.
    fn start(a: &Authority, name: &'static str, host: &'static str, image: &str, options: &[&str], command: &str) -> Beside {
        let _ = run(Command::new("docker").args(["rm", "-f", name]), "");
        let wait = format!("until [ -f /tls/ready ]; do sleep 0.2; done; {command}");
        let mut args = vec!["run", "-d", "--name", name, "--network", "kind", "--network-alias", host, "--user", "0", "--entrypoint", "sh"];
        args.extend(options);
        args.extend([image, "-c", &wait]);
        docker(&args);
        let ip = docker(&["inspect", "-f", "{{.NetworkSettings.Networks.kind.IPAddress}}", name]);
        let dir = std::env::temp_dir().join(name);
        a.issue(&[host, &ip], &dir);
        std::fs::write(dir.join("ready"), "").unwrap();
        docker(&["cp", &dir.display().to_string(), &format!("{name}:/tls")]);
        Beside { name, host, ip }
    }
    fn at(&self, port: u16) -> (&str, std::net::SocketAddr) {
        (self.host, std::net::SocketAddr::new(self.ip.parse().unwrap(), port))
    }
}

impl Drop for Beside {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}:\n{}", self.name, run(Command::new("docker").args(["logs", "--tail", "40", self.name]), "").unwrap_or_else(|e| e));
        }
        let _ = run(Command::new("docker").args(["rm", "-f", self.name]), "");
    }
}

/// From now on, neither the nodes nor the pods reach anything but each other and what is beside them.
fn cut_off(nodes: &[String]) {
    let around = docker(&["network", "inspect", "kind", "-f", "{{range .IPAM.Config}}{{.Subnet}} {{end}}"]);
    for node in nodes {
        for (tool, near) in [("iptables", "127.0.0.0/8 10.0.0.0/8 224.0.0.0/4"), ("ip6tables", "::1 fe80::/10 fd00::/8 ff00::/8")] {
            let nets = around.split_whitespace().filter(|n| n.contains(':') == (tool == "ip6tables")).chain(near.split(' '));
            let mut all = format!("set -e; {tool} -N APART; ");
            nets.for_each(|n| all += &format!("{tool} -A APART -d {n} -j RETURN; "));
            all += &format!("{tool} -A APART -j REJECT; {tool} -I OUTPUT 1 -j APART; {tool} -I FORWARD 1 -j APART");
            docker(&["exec", node, "sh", "-c", &format!("{tool} -nL APART >/dev/null 2>&1 || {{ {all}; }}")]);
        }
    }
}

/// Sign-in, a model, emails, files and telemetry, with nothing but what somebody runs on their own.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_without_the_internet() {
    let Some(context) = context() else { return };
    let name = context.trim_start_matches("kind-").to_owned();
    let nodes: Vec<String> = docker(&["ps", "--filter", &format!("label=io.x-k8s.kind.cluster={name}"), "--format", "{{.Names}}"]).lines().map(str::to_owned).collect();
    let a = Authority::new();
    let registry = Beside::start(
        &a, "rondine-apart-registry", "registry.acme.test", "registry:2",
        &["-e", "REGISTRY_AUTH=htpasswd", "-e", "REGISTRY_AUTH_HTPASSWD_REALM=rondine", "-e", "REGISTRY_AUTH_HTPASSWD_PATH=/users", "-e", "REGISTRY_HTTP_TLS_CERTIFICATE=/tls/cert.pem", "-e", "REGISTRY_HTTP_TLS_KEY=/tls/key.pem", "-e", &format!("USERS={REGISTRY_USERS}")],
        "printf '%s' \"$USERS\" > /users; exec registry serve /etc/docker/registry/config.yml",
    );
    let sign_in = Beside::start(
        &a, "rondine-apart-sign-in", "sign-in.acme.test", "keycloak/keycloak:26.4", &["-e", "KC_BOOTSTRAP_ADMIN_USERNAME=admin", "-e", "KC_BOOTSTRAP_ADMIN_PASSWORD=admin"],
        "exec /opt/keycloak/bin/kc.sh start-dev --https-certificate-file=/tls/cert.pem --https-certificate-key-file=/tls/key.pem --hostname=https://sign-in.acme.test:8443",
    );
    let mail = Beside::start(
        &a, "rondine-apart-mail", "mail.acme.test", "axllent/mailpit:v1.30", &[],
        "echo shop:of-the-mailer > /users; exec /mailpit --smtp-auth-file /users --smtp-tls-cert /tls/cert.pem --smtp-tls-key /tls/key.pem --smtp-require-starttls",
    );
    let models = Beside::start(&a, "rondine-apart-models", "models.acme.test", "python:3.13-alpine", &["-e", concat!("SERVER=", include_str!("outside.py"))], "exec python -c \"$SERVER\"");

    let dir = std::env::temp_dir().join("rondine-apart");
    std::fs::create_dir_all(&dir).unwrap();
    let file = |n: &str, content: &str| {
        std::fs::write(dir.join(n), content).unwrap();
        dir.join(n).display().to_string()
    };
    let ca = file("ca.pem", &a.cert.pem());
    let at = format!("{}:5000", registry.ip);
    file("config.json", &format!(r#"{{"auths":{{"{at}":{{"auth":"cm9uZGluZTpyb25kaW5lLXNlY3JldA=="}}}}}}"#));
    // what whoever runs the cluster does: its nodes trust the authority too
    for node in &nodes {
        docker(&["exec", node, "mkdir", "-p", &format!("/etc/containerd/certs.d/{at}")]);
        docker(&["cp", &ca, &format!("{node}:/etc/containerd/certs.d/{at}/ca.crt")]);
        let hosts = file("hosts.toml", &format!("server = \"https://{at}\"\n[host.\"https://{at}\"]\nca = \"/etc/containerd/certs.d/{at}/ca.crt\"\n"));
        docker(&["cp", &hosts, &format!("{node}:/etc/containerd/certs.d/{at}/hosts.toml")]);
    }
    cut_off(&nodes);
    let e = run(Command::new("docker").args(["exec", &nodes[0], "crictl", "pull", "docker.io/library/busybox:latest"]), "").unwrap_err();
    eprintln!("cut off: {e}");

    let apart = App { more: vec![("NOTES_REGISTRY", at.clone()), ("NOTES_AUTHORITY", ca.clone()), ("NOTES_RECEIPTS", "1".into()), ("DOCKER_CONFIG", dir.display().to_string())], ..App::new("apart") };
    let _ = try_k(&["-n", SYSTEM, "delete", "secret", "apps-tls"]);
    let e = apart.rondine(&["cluster", "up", "--yes"], "").unwrap_err();
    assert!(e.contains("there is no secret `apps-tls`"), "{e}");
    let make = |args: &[&str]| {
        let mut all = vec!["-n", SYSTEM, "create", "secret"];
        all.extend(args);
        all.extend(["--dry-run=client", "-o", "yaml"]);
        run(Command::new("kubectl").arg("--context").arg(&context).args(["apply", "-f", "-"]), &k(&all)).unwrap();
    };
    let _ = try_k(&["create", "namespace", SYSTEM]);
    make(&["docker-registry", "pull", &format!("--docker-server={at}"), "--docker-username=rondine", "--docker-password=rondine-secret"]);
    let wildcard = dir.join("wildcard");
    let certificate = || {
        a.issue(&["*.apps.example.com"], &wildcard);
        make(&["tls", "apps-tls", &format!("--cert={}", wildcard.join("cert.pem").display()), &format!("--key={}", wildcard.join("key.pem").display())]);
        std::fs::read_to_string(wildcard.join("cert.pem")).unwrap()
    };
    certificate();

    let p = apart.rondine(&["cluster", "preview"], "").unwrap();
    assert!(p.contains(&format!("{at}/mirror/gcr.io/knative-releases/")) && !p.contains("without encryption") && !p.contains("BEGIN CERTIFICATE"), "{p}");
    apart.rondine(&["cluster", "up", "--yes"], "").unwrap();
    let p = apart.rondine(&["cluster", "preview"], "").unwrap();
    assert!(!p.contains("/mirror/") && !p.lines().any(|l| l.trim_start().starts_with(['+', '~', '-'])), "{p}");

    // pods can't get out either, and do get to what is beside the cluster
    let reach = |to: &str, port: u16| {
        let try_it = format!("timeout 5 bash -c '</dev/tcp/{to}/{port}'");
        try_k(&["-n", SYSTEM, "exec", "postgres-1", "-c", "postgres", "--", "bash", "-c", &try_it]).is_ok()
    };
    assert!(reach(&mail.ip, 1025) && !reach("1.1.1.1", 443) && !reach("140.82.121.4", 443));

    for (secret, value) in [("PASSWORD", "x"), ("MODEL_KEY", "of the model"), ("EMAIL_KEY", "of-the-mailer")] {
        apart.rondine(&["secret", "set", "test", secret], value).unwrap();
    }
    apart.up().await.unwrap();
    let p = apart.preview();
    assert!(!p.lines().any(|l| l.trim_start().starts_with(['+', '~', '-'])) && p.contains(&format!("https://{}.{DOMAIN}", apart.base())), "{p}");
    let strange = k(&["get", "pods", "-A", "-o", r#"jsonpath={range .items[*]}{.metadata.namespace}{range .spec.containers[*]}{" "}{.image}{end}{"\n"}{end}"#]);
    let strange: Vec<&str> = strange.lines().filter(|l| !l.starts_with("kube-system ") && !l.starts_with("local-path-storage ")).filter(|l| l.split(' ').skip(1).any(|i| !i.starts_with(&at))).collect();
    assert!(strange.is_empty(), "{strange:#?}");

    // as a browser of somebody who has the authority
    let node: std::net::IpAddr = node().parse().unwrap();
    let (host, files) = (format!("{}.{DOMAIN}", apart.base()), format!("files.{DOMAIN}"));
    let browser = || {
        let trust = reqwest::Certificate::from_pem(a.cert.pem().as_bytes()).unwrap();
        let c = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(30)).redirect(reqwest::redirect::Policy::none()).tls_info(true).add_root_certificate(trust);
        let c = [&host, &files].into_iter().fold(c, |c, h| c.resolve(h, (node, 31443).into()));
        [sign_in.at(8443), mail.at(8025)].into_iter().fold(c, |c, (h, to)| c.resolve(h, to)).build().unwrap()
    };
    let http = browser();
    let about: Value = http.get(format!("https://{host}/about")).send().await.unwrap().json().await.unwrap();
    assert_eq!(about["app"], "apart");
    for h in [&host, &files] {
        let res = http.get(format!("http://{node}:31080/about?a=b")).header("host", h).send().await.unwrap();
        let to = res.headers().get("location").map(|l| l.to_str().unwrap().to_owned());
        assert_eq!((res.status().as_u16(), to), (301, Some(format!("https://{h}/about?a=b"))));
    }

    // somebody signs in
    let started = Instant::now();
    while http.get("https://sign-in.acme.test:8443/realms/master").send().await.is_ok_and(|r| r.status().is_success()) == false {
        assert!(started.elapsed().as_secs() < 180, "Keycloak doesn't start");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let token = async |realm: &str, client: &str, user: &str| {
        let form = [("grant_type", "password"), ("client_id", client), ("username", user), ("password", user), ("scope", "openid")];
        let res = http.post(format!("https://sign-in.acme.test:8443/realms/{realm}/protocol/openid-connect/token")).header("content-type", "application/x-www-form-urlencoded").body(form.map(|(k, v)| format!("{k}={v}")).join("&")).send().await.unwrap();
        let all: Value = res.json().await.unwrap();
        all["access_token"].as_str().unwrap_or_else(|| panic!("{all}")).to_owned()
    };
    let realm = serde_json::json!({
        "realm": "acme", "enabled": true,
        "clients": [{ "clientId": "web", "publicClient": true, "directAccessGrantsEnabled": true, "protocolMappers": [{ "name": "to-notes", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": { "included.custom.audience": "notes", "access.token.claim": "true" } }] }],
        "users": [{ "username": "ada", "enabled": true, "email": "ada@acme.test", "emailVerified": true, "firstName": "Ada", "lastName": "L", "credentials": [{ "type": "password", "value": "ada", "temporary": false }] }],
    });
    let admin = token("master", "admin-cli", "admin").await;
    assert_eq!(http.post("https://sign-in.acme.test:8443/admin/realms").bearer_auth(admin).json(&realm).send().await.unwrap().status(), 201);
    let ada = token("acme", "web", "ada").await;
    let receipts = |id: &str| http.post(format!("https://{host}/receipts/{id}"));
    assert_eq!(receipts("none").send().await.unwrap().status(), 401);
    let res = receipts("seven").bearer_auth(&ada).send().await.unwrap();
    let (status, got) = (res.status().as_u16(), res.text().await.unwrap());
    assert_eq!(status, 200, "{got}\n{}", k(&["-n", &apart.base(), "logs", "-l", "serving.knative.dev/service=web", "-c", "user-container", "--tail=30"]));
    let got: Value = serde_json::from_str(&got).unwrap();
    let text = "tiny says thank you for seven";
    assert_eq!((&got["user"], &got["text"]), (&"ada".into(), &text.into()));

    // the file, by a link for the browser
    let link = got["link"].as_str().unwrap();
    assert!(link.starts_with(&format!("https://{files}/")), "{link}");
    assert_eq!(http.get(link).send().await.unwrap().text().await.unwrap(), text);
    // the email, with the file
    let all: Value = http.get("http://mail.acme.test:8025/api/v1/messages").send().await.unwrap().json().await.unwrap();
    let m = &all["messages"][0];
    assert_eq!((&all["total"], &m["Subject"], &m["To"][0]["Address"], &m["From"]["Name"], &m["Attachments"]), (&1.into(), &"Receipt seven".into(), &"ada@acme.test".into(), &"Acme".into(), &1.into()), "{all}");
    let one: Value = http.get(format!("http://mail.acme.test:8025/api/v1/message/{}", m["ID"].as_str().unwrap())).send().await.unwrap().json().await.unwrap();
    assert_eq!((one["Text"].as_str().unwrap().trim(), &one["Attachments"][0]["FileName"]), (text, &"receipt.txt".into()));
    // all else that can happen, and where it is reported
    assert_eq!(http.post(format!("https://{host}/notes/one")).send().await.unwrap().status(), 201);
    let started = Instant::now();
    let (mut events, mut told) = (String::new(), String::new());
    while !["one.txt", "seven.receipt"].iter().all(|f| events.contains(f)) || !["logs", "traces"].iter().all(|w| told.contains(&format!("answered /v1/{w} 200"))) {
        assert!(started.elapsed().as_secs() < 120, "{events}\n{told}");
        tokio::time::sleep(Duration::from_secs(1)).await;
        events = http.get(format!("https://{host}/events/file")).send().await.unwrap().text().await.unwrap();
        told = docker(&["logs", models.name]);
    }

    // a new certificate. The gateway would read it some time, and does with `up`
    let fresh = certificate();
    let p = apart.rondine(&["cluster", "preview"], "").unwrap();
    let change: Vec<&str> = p.lines().filter(|l| l.trim_start().starts_with(['+', '~', '-'])).collect();
    assert!(matches!(change[..], [one] if one.contains("rondine/certificate")), "{p}");
    apart.rondine(&["cluster", "up", "--yes"], "").unwrap();
    let fresh = reqwest::Certificate::from_pem(fresh.as_bytes()).map(|_| der_of(&fresh)).unwrap();
    let started = Instant::now();
    loop {
        let res = browser().get(format!("https://{host}/about")).send().await.unwrap();
        let shown = res.extensions().get::<reqwest::tls::TlsInfo>().and_then(|t| t.peer_certificate().map(<[u8]>::to_vec)).unwrap();
        if shown == fresh {
            break;
        }
        assert!(started.elapsed().as_secs() < 60, "the gateway still has the certificate from before");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    eprintln!("new certificate after {} ms", started.elapsed().as_millis());

    apart.rondine(&["down", "test", "--delete-data", "--yes"], "").unwrap();
    k(&["delete", "domainmapping,ksvc,clusterdomainclaim", "--all", "-A"]);
    apart.rondine(&["cluster", "down", "--delete-data", "--yes"], "").unwrap();
}

/// The bytes of a certificate.
fn der_of(pem: &str) -> Vec<u8> {
    use base64::Engine;
    let text: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
    base64::engine::general_purpose::STANDARD.decode(text).unwrap()
}
