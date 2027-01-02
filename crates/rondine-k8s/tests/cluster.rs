//! Installs into a real cluster, made with kind: `RONDINE_TEST_CLUSTER` is its context, and tests/kind.yaml describes it. Zones are
//! labels of its nodes. The tests take it in turns, and each leaves it as empty as it was.
#![cfg(feature = "provision")]

use rondine::blob::{BlobStore, PresignMethod};
use rondine_k8s::provision::{Change, Cluster, ClusterSpec, Durability, Plan, StorageSpec};
use rondine_postgres::Db;
use rondine_s3::{buckets, S3BlobStore, Storage};
use std::collections::{BTreeMap, BTreeSet};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SYSTEM: &str = "rondine-system";
const DEPLOYMENTS: [(&str, &str); 8] = [
    ("knative-serving", "activator"),
    ("knative-serving", "autoscaler"),
    ("knative-serving", "controller"),
    ("knative-serving", "webhook"),
    ("knative-serving", "net-kourier-controller"),
    ("kourier-system", "3scale-kourier-gateway"),
    ("cnpg-system", "cnpg-controller-manager"),
    (SYSTEM, "pool"),
];
fn context() -> Option<String> {
    let c = std::env::var("RONDINE_TEST_CLUSTER").ok();
    if c.is_none() {
        eprintln!("skipped: set RONDINE_TEST_CLUSTER to run");
    }
    c
}

fn log(line: String) {
    eprintln!("    {line}");
}

/// `kubectl`, with what it prints.
fn k(args: &[&str]) -> String {
    try_k(args).unwrap_or_else(|e| panic!("kubectl {args:?}: {e}"))
}

fn try_k(args: &[&str]) -> Result<String, String> {
    let out = Command::new("kubectl").arg("--context").arg(std::env::var("RONDINE_TEST_CLUSTER").unwrap()).args(args).stdin(Stdio::null()).output().unwrap();
    let text = |b: &[u8]| String::from_utf8_lossy(b).trim().to_owned();
    if out.status.success() { Ok(text(&out.stdout)) } else { Err(text(&out.stderr)) }
}

fn apply(yaml: &str) {
    use std::io::Write;
    let mut c = Command::new("kubectl").arg("--context").arg(std::env::var("RONDINE_TEST_CLUSTER").unwrap()).args(["apply", "-f", "-"]).stdin(Stdio::piped()).spawn().unwrap();
    c.stdin.take().unwrap().write_all(yaml.as_bytes()).unwrap();
    assert!(c.wait().unwrap().success());
}

fn spec(zones: &[&str]) -> ClusterSpec {
    ClusterSpec {
        name: "test".into(),
        context: std::env::var("RONDINE_TEST_CLUSTER").ok(),
        zones: (!zones.is_empty()).then(|| zones.iter().map(|z| (*z).to_owned()).collect()),
        domain: Some("apps.example.com".into()),
        postgres: rondine_k8s::provision::PostgresSpec { disk_gb: Some(1), ..Default::default() },
        // kind has no load balancers
        local: true,
        ..Default::default()
    }
}

async fn plan(spec: &ClusterSpec) -> Result<Plan, String> {
    Cluster::connect(spec.clone()).await?.plan().await
}

async fn up(spec: &ClusterSpec) {
    eprintln!("up: zones {:?}", spec.zones);
    Cluster::connect(spec.clone()).await.unwrap().apply(false, log).await.unwrap();
}

async fn nothing_to_do(spec: &ClusterSpec) {
    let p = plan(spec).await.unwrap();
    assert!(!p.has_changes(), "{:#?}", p.steps);
}

/// Name → zone, and the nodes that have pods with these labels.
fn zones() -> BTreeMap<String, String> {
    let all = k(&["get", "nodes", "-o", r#"jsonpath={range .items[*]}{.metadata.name}={.metadata.labels.topology\.kubernetes\.io/zone}{"\n"}{end}"#]);
    all.lines().filter_map(|l| l.split_once('=')).map(|(n, z)| (n.to_owned(), z.to_owned())).collect()
}

fn nodes_of(namespace: &str, selector: &str) -> Vec<String> {
    let template = r#"go-template={{range .items}}{{if not .metadata.deletionTimestamp}}{{.spec.nodeName}}{{"\n"}}{{end}}{{end}}"#;
    let all = k(&["-n", namespace, "get", "pods", "-l", selector, "--field-selector=status.phase=Running", "-o", template]);
    all.lines().map(str::to_owned).collect()
}

/// Every shared part has these copies, no two of them in the same place, and all of them in these zones.
fn copies(others: usize, postgres: usize, by_zone: bool, allowed: &[&str]) {
    let zones = zones();
    let check = |what: &str, wanted: usize, nodes: Vec<String>| {
        assert_eq!(nodes.len(), wanted, "{what}: {nodes:?}");
        let places: BTreeSet<&str> = nodes.iter().map(|n| if by_zone { zones[n].as_str() } else { n.as_str() }).collect();
        assert_eq!(places.len(), wanted, "{what} is in {places:?}");
        assert!(nodes.iter().all(|n| allowed.contains(&zones[n].as_str())), "{what}: {nodes:?}");
    };
    for (ns, d) in DEPLOYMENTS {
        let selector = k(&["-n", ns, "get", "deploy", d, "-o", r#"go-template={{range $k, $v := .spec.selector.matchLabels}}{{$k}}={{$v}},{{end}}"#]);
        // pods of the version before may still be finishing requests: the activator has up to 15 minutes for that
        check(d, others, nodes_of(ns, selector.trim_end_matches(',')));
    }
    check("postgres", postgres, nodes_of(SYSTEM, "cnpg.io/cluster=postgres,cnpg.io/podRole=instance"));
}

fn primary() -> String {
    k(&["-n", SYSTEM, "get", "cluster", "postgres", "-o", "jsonpath={.status.currentPrimary}"])
}

fn sql(text: &str) -> String {
    k(&["-n", SYSTEM, "exec", &primary(), "-c", "postgres", "--", "psql", "rondine", "-Atc", text])
}

/// Writes one row after the other as an app would, through PgBouncer with TLS, and prints the ones that were confirmed.
fn start_writer() {
    let image = k(&["-n", SYSTEM, "get", "cluster", "postgres", "-o", "jsonpath={.spec.imageName}"]);
    sql("CREATE TABLE written (n INT PRIMARY KEY); ALTER TABLE written OWNER TO rondine");
    apply(&format!(
        r#"
apiVersion: v1
kind: Pod
metadata: {{ name: writer, namespace: {SYSTEM} }}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: writer
    image: {image}
    command: [bash, -c]
    args:
    - |
      n=0
      while true; do
        n=$((n+1))
        timeout 5 psql "host=pool.{SYSTEM}.svc user=rondine dbname=rondine sslmode=verify-full sslrootcert=/ca/ca.crt connect_timeout=3" \
          -qc "INSERT INTO written VALUES ($n)" 2>/dev/null && echo "$n" || echo "failed $n"
        sleep 0.05
      done
    env: [{{ name: PGPASSWORD, valueFrom: {{ secretKeyRef: {{ name: postgres-app, key: password }} }} }}]
    volumeMounts: [{{ name: ca, mountPath: /ca }}]
  volumes: [{{ name: ca, secret: {{ secretName: postgres-ca, items: [{{ key: ca.crt, path: ca.crt }}] }} }}]
"#
    ));
    k(&["-n", SYSTEM, "wait", "pod/writer", "--for=condition=Ready", "--timeout=120s"]);
}

/// Every row that was confirmed is there. Returns how many, and how many writes failed.
fn stop_writer() -> (usize, usize) {
    let out = k(&["-n", SYSTEM, "logs", "writer", "--tail=-1"]);
    k(&["-n", SYSTEM, "delete", "pod", "writer"]);
    let there: BTreeSet<i32> = sql("SELECT n FROM written").lines().map(|n| n.parse().unwrap()).collect();
    let confirmed: Vec<i32> = out.lines().filter_map(|l| l.parse().ok()).collect();
    let lost: Vec<&i32> = confirmed.iter().filter(|n| !there.contains(n)).collect();
    assert!(lost.is_empty(), "lost: {lost:?}");
    (confirmed.len(), out.lines().filter(|l| l.starts_with("failed")).count())
}

/// An app answers through the gateway, under the domain.
fn an_app_answers() {
    apply(&include_str!("hello.yaml").replace("localhost", "apps.example.com"));
    k(&["wait", "ksvc/hello", "--for=condition=Ready", "--timeout=120s"]);
    k(&["wait", "domainmapping/hello.apps.example.com", "--for=condition=Ready", "--timeout=60s"]);
    let node = k(&["get", "nodes", "-l", "topology.kubernetes.io/zone", "-o", "jsonpath={.items[0].status.addresses[0].address}"]);
    let port = k(&["-n", "kourier-system", "get", "svc", "kourier", "-o", "jsonpath={.spec.ports[0].nodePort}"]);
    let out = Command::new("curl").args(["-sS", "-m", "20", "--noproxy", "*", "-H", "host: hello.apps.example.com", &format!("http://{node}:{port}/")]).output().unwrap();
    assert!(String::from_utf8_lossy(&out.stdout).contains("Directory listing"), "{}", String::from_utf8_lossy(&out.stderr));
}

/// Our own driver connects as an app would: with the authority of the cluster, and not without.
async fn the_adapter_connects() {
    let secret = |name: &str, key: &str| k(&["-n", SYSTEM, "get", "secret", name, "-o", &format!("go-template={{{{index .data \"{key}\" | base64decode}}}}")]);
    let (password, ca) = (secret("postgres-app", "password"), secret("postgres-ca", "ca.crt"));
    let mut forward = Command::new("kubectl").arg("--context").arg(context().unwrap()).args(["-n", SYSTEM, "port-forward", "svc/pool", "15432:5432"]).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap();
    let url = |host: &str| format!("postgres://rondine:{password}@{host}:15432/rondine?hostaddr=127.0.0.1");
    let good = Db::with_ca(&url("pool.rondine-system.svc"), 2, &ca).unwrap();
    let mut done = good.migrate().await;
    for _ in 0..20 {
        if done.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        done = good.migrate().await;
    }
    let plain = Db::new(&url("pool.rondine-system.svc"), 2).unwrap().migrate().await;
    let other_name = Db::with_ca(&url("example.com"), 2, &ca).unwrap().migrate().await;
    let other_ca = Db::with_ca(&url("pool.rondine-system.svc"), 2, &secret("cnpg-other", "ca.crt")).unwrap().migrate().await;
    forward.kill().unwrap();
    forward.wait().unwrap();
    done.unwrap();
    for (what, r) in [("without TLS", plain), ("another name", other_name), ("another authority", other_ca)] {
        assert!(r.is_err(), "connected {what}");
    }
}

/// Takes away what a test that failed has left.
async fn clean() {
    for (i, (node, _)) in zones().iter().filter(|(_, z)| !z.is_empty()).enumerate() {
        k(&["label", "node", node, &format!("topology.kubernetes.io/zone=az-{}", i + 1), "--overwrite"]);
    }
    k(&["delete", "namespace", "shop", "--ignore-not-found"]);
    k(&["-n", SYSTEM, "delete", "pod", "writer", "--ignore-not-found"]);
    k(&["-n", SYSTEM, "delete", "service", "files-test", "--ignore-not-found"]);
    if try_k(&["get", "crd", "services.serving.knative.dev"]).is_ok() {
        k(&["delete", "domainmapping,ksvc,clusterdomainclaim", "--all", "--wait"]);
    }
    if try_k(&["get", "crd", "databases.postgresql.cnpg.io"]).is_ok() {
        k(&["delete", "database", "-A", "-l", "!rondine/part"]);
    }
    Cluster::connect(spec(&[])).await.unwrap().down(true, log).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_from_one_node_to_three_zones() {
    let Some(context) = context() else { return };
    clean().await;

    // ---- one node: one copy of each
    let one = spec(&["az-1"]);
    assert!(plan(&spec(&["az-1", "az-9"])).await.unwrap_err().contains("no node is in zone az-9; the nodes are in az-1, az-2, az-3, az-4"));
    let p = plan(&one).await.unwrap();
    assert!(p.steps.iter().all(|s| matches!(s.change, Change::Create | Change::Attention(_))), "{:#?}", p.steps);
    assert!(p.survives.contains("Survives nothing"), "{}", p.survives);
    up(&one).await;
    copies(1, 1, false, &["az-1"]);
    nothing_to_do(&one).await;
    up(&one).await;
    nothing_to_do(&one).await;
    an_app_answers();
    // an authority that didn't sign the certificate of this PostgreSQL
    let other = k(&["-n", "cnpg-system", "get", "secret", "cnpg-ca-secret", "-o", "jsonpath={.data.ca\\.crt}"]);
    apply(&format!("apiVersion: v1\nkind: Secret\nmetadata: {{ name: cnpg-other, namespace: {SYSTEM} }}\ndata: {{ ca.crt: {other} }}\n"));
    the_adapter_connects().await;
    assert!(plan(&ClusterSpec { name: "another".into(), ..one.clone() }).await.unwrap_err().contains("leads to the cluster `test`"));

    // ---- a change by somebody else comes back, and the preview says who it was
    k(&["-n", "knative-serving", "patch", "cm", "config-defaults", "--type=merge", "--field-manager=somebody", "-p", r#"{"data":{"max-revision-timeout-seconds":"700"}}"#]);
    let p = plan(&one).await.unwrap();
    let text = p.steps.iter().map(|s| s.change.to_string()).collect::<Vec<_>>().join("\n");
    assert!(text.contains("max-revision-timeout-seconds: 700 → 900; `somebody` has set it"), "{text}");

    // ---- also with a webhook that is gone, without which nothing in the settings of Knative can change
    k(&["-n", "knative-serving", "delete", "deploy", "webhook"]);
    k(&["-n", "knative-serving", "wait", "pod", "-l", "app=webhook", "--for=delete", "--timeout=120s"]);
    up(&one).await;
    nothing_to_do(&one).await;

    // ---- three nodes in one zone: the same PostgreSQL gets two more instances
    start_writer();
    let node = |zone: &str| zones().into_iter().find(|(_, z)| z == zone).unwrap().0;
    let (second, third) = (node("az-2"), node("az-3"));
    let label = |node: &str, zone: &str| k(&["label", "node", node, &format!("topology.kubernetes.io/zone={zone}"), "--overwrite"]);
    label(&second, "az-1");
    label(&third, "az-1");
    let p = plan(&one).await.unwrap();
    assert!(p.survives.contains("Survives the loss of one node, but not of a zone. No confirmed write is lost."), "{}", p.survives);
    up(&one).await;
    copies(2, 3, false, &["az-1"]);
    nothing_to_do(&one).await;
    assert_eq!(k(&["-n", SYSTEM, "get", "cluster", "postgres", "-o", "jsonpath={.spec.postgresql.synchronous.dataDurability}"]), "required");

    // ---- three zones
    label(&second, "az-2");
    label(&third, "az-3");
    let three = spec(&["az-1", "az-2", "az-3"]);
    let p = plan(&three).await.unwrap();
    assert!(p.survives.contains("Survives the loss of one zone. No confirmed write is lost."), "{}", p.survives);
    up(&three).await;
    copies(2, 3, true, &["az-1", "az-2", "az-3"]);
    nothing_to_do(&three).await;

    // ---- the zone of the primary is taken away
    let gone = zones()[&nodes_of(SYSTEM, "cnpg.io/cluster=postgres,cnpg.io/instanceRole=primary")[0]].clone();
    let others: Vec<&str> = ["az-1", "az-2", "az-3", "az-4"].into_iter().filter(|z| *z != gone).collect();
    let moved = spec(&others);
    let p = plan(&moved).await.unwrap();
    assert!(p.steps.iter().any(|s| s.change.to_string().contains(&format!("moves, out of zone {gone}"))), "{:#?}", p.steps);
    up(&moved).await;
    copies(2, 3, true, &others);
    nothing_to_do(&moved).await;
    let (confirmed, failed) = stop_writer();
    eprintln!("{confirmed} writes confirmed, {failed} failed");
    assert!(confirmed > 200);

    // ---- copies don't go away because nodes do
    let missing = node(others[0]);
    k(&["taint", "node", &missing, "test=away:NoSchedule"]);
    let e = plan(&ClusterSpec { zones: None, ..moved.clone() }).await;
    k(&["taint", "node", &missing, "test-"]);
    assert!(e.unwrap_err().contains(&format!("zone {} had nodes and has none now", others[0])));
    assert!(plan(&spec(&[others[0]])).await.unwrap_err().contains("going back to one instance isn't supported"));

    // ---- down: not while somebody uses it, and then nothing is left
    let cluster = Cluster::connect(moved).await.unwrap();
    assert!(cluster.plan_down(false).await.unwrap_err().contains("default/hello"));
    k(&["delete", "domainmapping,ksvc,clusterdomainclaim", "--all", "--wait"]);
    k(&["create", "namespace", "shop"]);
    k(&["label", "namespace", "shop", "rondine/app=shop"]);
    assert!(cluster.plan_down(false).await.unwrap_err().contains("still has apps, in the namespaces shop"));
    k(&["delete", "namespace", "shop"]);
    apply(&format!("apiVersion: postgresql.cnpg.io/v1\nkind: Database\nmetadata: {{ name: shop, namespace: {SYSTEM} }}\nspec: {{ name: shop, owner: rondine, cluster: {{ name: postgres }} }}\n"));
    assert!(cluster.plan_down(false).await.unwrap_err().contains("shop"));
    k(&["-n", SYSTEM, "delete", "database", "shop"]);
    // a service deleted only now still has an ingress, which its controller has to end
    an_app_answers();
    k(&["delete", "domainmapping,ksvc,clusterdomainclaim", "--all", "--wait"]);
    cluster.down(false, log).await.unwrap();
    nothing_left(&context);
}

fn nothing_left(context: &str) {
    for kind in ["crd", "clusterrole", "clusterrolebinding", "validatingwebhookconfiguration", "mutatingwebhookconfiguration", "pv"] {
        let all = k(&["get", kind, "-o", "name"]);
        let left: Vec<&str> = all.lines().filter(|l| ["knative", "kourier", "cnpg", "rondine"].iter().any(|w| l.contains(w)) || kind == "pv").collect();
        // the disks go a moment after their claims
        assert!(left.is_empty() || kind == "pv", "{context}: {left:?}");
    }
    let namespaces = k(&["get", "namespaces", "-o", "name"]);
    assert!(!["knative", "kourier", "cnpg", "rondine"].iter().any(|w| namespaces.contains(w)), "{namespaces}");
}

/// A cluster that has Knative from its own release, and somebody's service on it.
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_that_has_knative() {
    if context().is_none() {
        return;
    }
    clean().await;
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/manifests");
    for f in ["knative-crds", "knative", "kourier"] {
        k(&["apply", "--server-side", "-f", &format!("{dir}/{f}.yaml")]);
        k(&["wait", "--for=condition=Established", "crd", "--all", "--timeout=60s"]);
    }
    k(&["wait", "--for=condition=Available", "deploy", "--all", "-n", "knative-serving", "--timeout=180s"]);
    k(&["wait", "--for=condition=Available", "deploy", "--all", "-n", "kourier-system", "--timeout=180s"]);
    k(&["-n", "knative-serving", "patch", "cm", "config-network", "--type=merge", "-p", r#"{"data":{"ingress-class":"kourier.ingress.networking.knative.dev"}}"#]);
    let generations = || k(&["get", "deploy", "-n", "knative-serving", "-o", r#"jsonpath={range .items[*]}{.metadata.name}={.metadata.generation}{"\n"}{end}"#]);
    let before = generations();

    let mut spec = spec(&["az-1", "az-2", "az-3"]);
    let cluster = Cluster::connect(spec.clone()).await.unwrap();
    let p = cluster.plan().await.unwrap();
    assert_eq!(p.foreign.len(), 5, "{:#?}", p.foreign);
    assert!(p.steps.iter().any(|s| matches!(&s.change, Change::Attention(a) if a.contains("one copy of"))), "{:#?}", p.steps);
    assert!(cluster.apply(false, log).await.err().unwrap().contains("settings of the Knative"));
    assert_eq!(generations(), before);
    assert!(try_k(&["get", "namespace", SYSTEM]).is_err());

    // also PostgreSQL with three instances from the start
    cluster.apply(true, log).await.unwrap();
    nothing_to_do(&spec).await;
    let changed: Vec<String> = generations().lines().filter(|l| !before.lines().any(|b| b == *l)).map(str::to_owned).collect();
    assert_eq!(changed, ["activator=2"]);
    assert_eq!(nodes_of(SYSTEM, "cnpg.io/cluster=postgres,cnpg.io/podRole=instance").len(), 3);
    an_app_answers();
    apply(&include_str!("hello.yaml").replace("hello", "theirs").replace("localhost", "example.com"));
    k(&["wait", "ksvc/theirs", "--for=condition=Ready", "--timeout=120s"]);
    spec.domain = None;
    up_foreign(&spec).await;

    Cluster::connect(spec).await.unwrap().down(true, log).await.unwrap();
    k(&["wait", "ksvc/theirs", "--for=condition=Ready", "--timeout=60s"]);
    assert!(try_k(&["get", "namespace", SYSTEM]).is_err() && try_k(&["get", "namespace", "cnpg-system"]).is_err());
    k(&["delete", "domainmapping,ksvc,clusterdomainclaim", "--all", "--wait"]);
    // the controllers have to end what belonged to them
    k(&["wait", "--for=delete", "ingresses.networking.internal.knative.dev", "--all", "--timeout=60s"]);
    for f in ["kourier", "knative", "knative-crds"] {
        k(&["delete", "--ignore-not-found", "-f", &format!("{dir}/{f}.yaml")]);
    }
}

async fn up_foreign(spec: &ClusterSpec) {
    Cluster::connect(spec.clone()).await.unwrap().apply(true, log).await.unwrap();
}

// ---- settings

/// Every option of the cluster is in the preview, gets into it, and goes away again. Patches can't take what Rondine relies on.
#[tokio::test(flavor = "multi_thread")]
async fn settings_of_a_cluster() {
    if context().is_none() {
        return;
    }
    clean().await;
    let plain = spec(&["az-1", "az-2", "az-3"]);
    up(&plain).await;
    let now = || {
        let of = |what: &[&str]| serde_json::from_str::<serde_json::Value>(&k(&[what, &["-o", "json"]].concat())).unwrap();
        let mut all = vec![of(&["-n", SYSTEM, "get", "cluster", "postgres"])["spec"].clone(), of(&["-n", SYSTEM, "get", "pooler", "pool"])["spec"].clone()];
        all.extend(["activator", "controller"].map(|d| of(&["-n", "knative-serving", "get", "deploy", d])["spec"].clone()));
        // its autoscaler takes some minutes to have fewer
        all[2].as_object_mut().unwrap().remove("replicas");
        all.push(of(&["-n", "knative-serving", "get", "hpa", "activator"])["spec"].clone());
        all.push(of(&["-n", "knative-serving", "get", "cm", "config-features"])["data"].clone());
        all.push(of(&["-n", SYSTEM, "get", "cm", "cluster"])["data"].clone());
        all
    };
    let before = now();

    let mut set = plain.clone();
    set.replicas = Some(3);
    set.connections_per_app = Some(30);
    set.postgres.memory_mb = Some(400);
    set.postgres.cpu = Some(0.05);
    set.postgres.durability = Durability::Preferred;
    set.postgres.parameters.insert("work_mem".into(), "6MB".into());
    set.patches = vec![
        ("ConfigMap".into(), "config-features".into(), serde_json::json!({ "data": { "kubernetes.podspec-hostnetwork": "enabled" } })),
        ("Deployment".into(), "activator".into(), serde_json::json!({ "spec": { "template": { "metadata": { "annotations": { "example.com/team": "platform" } } } } })),
    ];
    let p = plan(&set).await.unwrap();
    let line = |kind: &str, logical: &str| p.steps.iter().find(|s| s.kind == kind && s.logical == logical).unwrap_or_else(|| panic!("no {kind} {logical}: {:#?}", p.steps));
    for (kind, logical, words) in [
        ("options", "postgres", "memory 400 MB, CPU 0.05, disk 1 GB, durability preferred, work_mem = 6MB, 30 connections for each app"),
        ("options", "replicas", "3 of everything"),
        ("patch", "config-features", "data.kubernetes.podspec-hostnetwork"),
        ("patch", "activator", "spec.template.metadata.annotations.example.com/team"),
    ] {
        let s = line(kind, logical);
        assert!(s.physical.contains(words) && matches!(s.change, Change::Update(_)), "{s:?}");
    }
    assert!(p.survives.contains("last confirmed writes"), "{}", p.survives);
    up(&set).await;
    nothing_to_do(&set).await;
    assert_eq!(k(&["-n", SYSTEM, "get", "cluster", "postgres", "-o", "jsonpath={.spec.resources.limits.memory} {.spec.postgresql.synchronous.dataDurability} {.status.readyInstances}"]), "400Mi preferred 3");
    assert_eq!(k(&["-n", SYSTEM, "get", "pooler", "pool", "-o", "jsonpath={.spec.instances} {.spec.pgbouncer.parameters.default_pool_size}"]), "3 10");
    assert_eq!(sql("show work_mem"), "6MB");
    assert_eq!(k(&["-n", "knative-serving", "get", "deploy", "activator", "-o", "jsonpath={.status.readyReplicas}"]), "3");
    an_app_answers();

    // what somebody else sets stays, and the same field is named
    k(&["-n", "knative-serving", "annotate", "deploy", "activator", "example.com/other=1"]);
    nothing_to_do(&set).await;
    k(&["-n", SYSTEM, "patch", "pooler", "pool", "--type=merge", "--field-manager=somebody", "-p", r#"{"spec":{"instances":4}}"#]);
    let p = plan(&set).await.unwrap();
    assert!(p.steps.iter().any(|s| matches!(&s.change, Change::Update(u) if u.contains("spec.instances: 4 → 3") && u.contains("`somebody`"))), "{:#?}", p.steps);

    for (kind, name, fields, why) in [
        ("Cluster", "postgres", serde_json::json!({ "spec": { "instances": 1 } }), "can't change `spec.instances`"),
        ("Deployment", "activator", serde_json::json!({ "metadata": { "labels": { "rondine/part": "x" } } }), "begin with `rondine/`"),
        ("Deployment", "nothing", serde_json::json!({}), "installs no such object"),
    ] {
        let mut wrong = plain.clone();
        wrong.patches = vec![(kind.into(), name.into(), fields)];
        let e = plan(&wrong).await.err().unwrap();
        assert!(e.contains(why), "{e}");
    }

    up(&plain).await;
    nothing_to_do(&plain).await;
    for (a, b) in now().iter().zip(&before) {
        assert_eq!(a, b);
    }
}

// ---- files in the cluster

fn secret_of(name: &str, key: &str) -> String {
    k(&["-n", SYSTEM, "get", "secret", name, "-o", &format!("go-template={{{{index .data \"{key}\" | base64decode}}}}")])
}

/// The address of a node that the tests never stop.
fn safe_node() -> String {
    k(&["get", "nodes", "-l", "node-role.kubernetes.io/control-plane", "-o", "jsonpath={.items[0].status.addresses[0].address}"])
}

/// Says which version of which file it is. Most are small, and some have half a megabyte.
fn content(key: &str, version: u32) -> Vec<u8> {
    let line = format!("{key}:{version}\n");
    line.repeat(1 + (version as usize * 7919) % if version % 50 == 0 { 40_000 } else { 2_000 }).into_bytes()
}

/// Writes files as several apps would, some of them again and again, and remembers what was confirmed.
struct Files {
    store: Arc<S3BlobStore>,
    confirmed: Arc<Mutex<BTreeMap<String, u32>>>,
    failed: Arc<Mutex<u32>>,
    stop: Arc<AtomicBool>,
    writers: Vec<tokio::task::JoinHandle<()>>,
}

const BUCKET: &str = "shop-photos";

impl Files {
    async fn start() -> Files {
        apply(&format!("apiVersion: v1\nkind: Service\nmetadata: {{ name: files-test, namespace: {SYSTEM} }}\nspec: {{ type: NodePort, selector: {{ app: files }}, ports: [{{ port: 8333, nodePort: 31333 }}] }}\n"));
        let storage = Storage::new(format!("http://{}:31333", safe_node()), secret_of("files", "region"), secret_of("files", "access-key"), secret_of("files", "secret-key"));
        let client = storage.client();
        for n in 0.. {
            match buckets::claim(&client, BUCKET).await {
                Ok(true) => break,
                e => assert!(n < 30, "{e:?}"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let names = BTreeMap::from([(BUCKET.to_owned(), BUCKET.to_owned())]).into_iter().collect::<std::collections::HashMap<_, _>>();
        let store = S3BlobStore::new(client, Arc::new(names)).with_links_at(&secret_of("files", "public-endpoint"));
        Files { store: Arc::new(store), confirmed: Arc::default(), failed: Arc::default(), stop: Arc::default(), writers: Vec::new() }
    }

    fn write(&mut self) {
        for w in 0..6 {
            let (store, confirmed, failed, stop) = (self.store.clone(), self.confirmed.clone(), self.failed.clone(), self.stop.clone());
            self.writers.push(tokio::spawn(async move {
                // also the numbers of another round
                let first = confirmed.lock().unwrap().len() as u32;
                for n in first.. {
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    let key = if n % 3 == 0 { format!("{w}/again {}", n % 10) } else { format!("{w}/{n}") };
                    let put = store.put(BUCKET, &key, content(&key, n).into(), Some("text/plain".into()));
                    // one that fails may still be there
                    match tokio::time::timeout(Duration::from_secs(20), put).await {
                        Ok(Ok(_)) => drop(confirmed.lock().unwrap().insert(key, n)),
                        _ => *failed.lock().unwrap() += 1,
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }));
        }
    }

    async fn stop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for w in std::mem::take(&mut self.writers) {
            w.await.unwrap();
        }
        self.stop.store(false, Ordering::Relaxed);
    }

    /// Every confirmed file is there and whole, in the confirmed version or a later one.
    async fn verify(&self, when: &str) {
        let all = self.confirmed.lock().unwrap().clone();
        let mut wrong = Vec::new();
        for (key, version) in &all {
            let mut last = String::new();
            for _ in 0..10 {
                let get = tokio::time::timeout(Duration::from_secs(20), self.store.get(BUCKET, key)).await;
                last = match get {
                    Ok(Ok(Some(b))) => {
                        let text = String::from_utf8_lossy(&b.bytes);
                        let found = text.lines().next().and_then(|l| l.strip_prefix(&format!("{key}:"))?.parse::<u32>().ok());
                        match found {
                            Some(v) if v >= *version && b.bytes == content(key, v) => {
                                last = String::new();
                                break;
                            }
                            v => format!("version {v:?} instead of {version}, {} bytes", b.bytes.len()),
                        }
                    }
                    Ok(Ok(None)) => "gone".to_owned(),
                    Ok(Err(e)) => e.to_string(),
                    Err(_) => "no answer".to_owned(),
                };
                // what is gone stays gone, but a node that is down can take a moment to notice
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
            if !last.is_empty() {
                wrong.push(format!("{key}: {last}"));
            }
        }
        eprintln!("{when}: {} files fine, {} wrong, {} writes failed", all.len() - wrong.len(), wrong.len(), self.failed.lock().unwrap());
        assert!(wrong.is_empty(), "{when}: {wrong:#?}");
        assert!(all.len() > 100, "{when}: only {} files", all.len());
    }
}

fn curl(link: &rondine::blob::PresignedRequest, more: &[&str]) -> String {
    // the gateway is at a port of the node here, and the name has no DNS entry
    let (host, path) = link.url.strip_prefix("http://").unwrap().split_once('/').unwrap();
    let url = format!("http://{}:31080/{path}", safe_node());
    let out = Command::new("curl").args(["-sS", "-m", "30", "--noproxy", "*", "-X", &link.method, "-H", &format!("host: {host}"), "-w", " %{http_code}"]).args(more).arg(&url).output().unwrap();
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn docker(args: &[&str]) {
    assert!(Command::new("docker").args(args).stdout(Stdio::null()).status().unwrap().success(), "docker {args:?}");
}

/// Asks past S3, in the way of SeaweedFS itself.
const ASK: &str = "echo s3.bucket.list | timeout 20 weed shell -master=files-0.files-pods.rondine-system.svc.cluster.local:9333 2>&1; for p in 9333/dir/assign 8888/buckets/; do timeout 5 wget -qO- http://files-0.files-pods.rondine-system.svc.cluster.local:$p; done; true";

#[tokio::test(flavor = "multi_thread")]
async fn files_survive_a_node() {
    if context().is_none() {
        return;
    }
    clean().await;
    let with_files = |zones: &[&str]| ClusterSpec { storage: Some(StorageSpec::InCluster { disk_gb: Some(1), storage_class: None }), ..spec(zones) };

    // ---- one node
    let one = with_files(&["az-1"]);
    up(&one).await;
    nothing_to_do(&one).await;
    let secrets = || k(&["-n", SYSTEM, "get", "secret", "files", "-o", "jsonpath={.data}"]);
    let before = secrets();
    let mut files = Files::start().await;
    // more buckets than a disk has room for if each of them took several pieces of it
    let many: Vec<String> = (0..12).map(|n| format!("many-{n}")).collect();
    let names = many.iter().map(|b| (b.clone(), b.clone())).collect::<std::collections::HashMap<_, _>>();
    let client = Storage::new(format!("http://{}:31333", safe_node()), secret_of("files", "region"), secret_of("files", "access-key"), secret_of("files", "secret-key")).client();
    let others = S3BlobStore::new(client.clone(), Arc::new(names));
    for b in &many {
        buckets::create(&client, b).await.unwrap();
        others.put(b, "x", b.clone().into_bytes().into(), None).await.unwrap();
    }

    // ---- links work from outside, through the gateway, and only as they are
    let minute = Duration::from_secs(60);
    let put = files.store.presign(BUCKET, "from outside/ü+1.txt", PresignMethod::Put, minute).await.unwrap();
    assert!(put.url.starts_with("http://files.apps.example.com/"), "{}", put.url);
    assert_eq!(curl(&put, &["--data-binary", "hello"]), " 200");
    let get = files.store.presign(BUCKET, "from outside/ü+1.txt", PresignMethod::Get, minute).await.unwrap();
    assert_eq!(curl(&get, &[]), "hello 200");
    let mut other = get.clone();
    other.url = other.url.replace("1.txt", "2.txt");
    assert!(curl(&other, &[]).ends_with(" 403"));

    // ---- a pod without the certificate gets nothing
    let image = k(&["-n", SYSTEM, "get", "sts", "files", "-o", "jsonpath={.spec.template.spec.containers[0].image}"]);
    assert!(k(&["-n", SYSTEM, "exec", "files-0", "--", "sh", "-c", ASK]).contains(BUCKET));
    k(&["run", "stranger", &format!("--image={image}"), "--restart=Never", "--command", "--", "sh", "-c", ASK]);
    k(&["wait", "pod/stranger", "--for=jsonpath={.status.phase}=Succeeded", "--timeout=120s"]);
    let got = k(&["logs", "stranger"]);
    k(&["delete", "pod", "stranger"]);
    assert!(!got.contains(BUCKET) && !got.contains("\"fid\""), "{got}");

    // ---- three zones, while files are written
    files.write();
    let three = with_files(&["az-1", "az-2", "az-3"]);
    up(&three).await;
    nothing_to_do(&three).await;
    assert_eq!(secrets(), before, "keys and passwords are made once");
    let zones_of = |nodes: Vec<String>| nodes.iter().map(|n| zones()[n].clone()).collect::<BTreeSet<_>>();
    assert_eq!(zones_of(nodes_of(SYSTEM, "app=files")).len(), 3);

    // ---- the node with the primary of PostgreSQL dies
    let dead = nodes_of(SYSTEM, "cnpg.io/cluster=postgres,cnpg.io/instanceRole=primary")[0].clone();
    eprintln!("{dead} dies");
    docker(&["kill", &dead]);
    tokio::time::sleep(Duration::from_secs(100)).await;
    files.stop().await;
    files.verify("without a node").await;
    docker(&["start", &dead]);
    k(&["wait", "node", &dead, "--for=condition=Ready", "--timeout=180s"]);
    k(&["-n", SYSTEM, "rollout", "status", "sts/files", "--timeout=180s"]);

    // ---- a zone is taken away: the files that were there get a second copy somewhere else
    files.write();
    let moved = with_files(&["az-2", "az-3", "az-4"]);
    let p = plan(&moved).await.unwrap();
    assert!(p.steps.iter().any(|s| s.kind == "files" && s.change.to_string().contains("moves, out of zone az-1")), "{:#?}", p.steps);
    up(&moved).await;
    nothing_to_do(&moved).await;
    files.stop().await;
    assert_eq!(zones_of(nodes_of(SYSTEM, "app=files")), ["az-2", "az-3", "az-4"].map(str::to_owned).into());
    files.verify("in other zones").await;
    for b in &many {
        assert_eq!(others.get(b, "x").await.unwrap().unwrap().bytes, b.as_bytes());
    }

    // ---- nothing with files in it goes by mistake
    let none = ClusterSpec { storage: None, ..moved.clone() };
    assert!(plan(&none).await.unwrap_err().contains(BUCKET));
    let cluster = Cluster::connect(moved).await.unwrap();
    assert!(cluster.plan_down(false).await.unwrap_err().contains(BUCKET));
    for b in many.iter().map(String::as_str).chain([BUCKET]) {
        buckets::delete(&client, b).await.unwrap();
    }
    k(&["-n", SYSTEM, "delete", "service", "files-test"]);
    up(&none).await;
    nothing_to_do(&none).await;
    assert!(try_k(&["-n", SYSTEM, "get", "sts", "files"]).is_err() && k(&["-n", SYSTEM, "get", "pvc", "-l", "app=files", "-o", "name"]).is_empty());

    // ---- a storage that was there before
    let _ = Command::new("docker").args(["rm", "-f", "rondine-test-s3"]).output();
    docker(&["run", "-d", "--name", "rondine-test-s3", "--network", "kind", "-e", "AWS_ACCESS_KEY_ID=theirs", "-e", "AWS_SECRET_ACCESS_KEY=their-secret", &image, "server", "-s3", "-dir=/data", "-volume.max=100", "-master.volumeSizeLimitMB=64"]);
    let ip = Command::new("docker").args(["inspect", "-f", "{{.NetworkSettings.Networks.kind.IPAddress}}", "rondine-test-s3"]).output().unwrap();
    let endpoint = format!("http://{}:8333", String::from_utf8_lossy(&ip.stdout).trim());
    let outside = ClusterSpec { storage: Some(StorageSpec::S3 { endpoint: endpoint.clone(), region: "us-east-1".into() }), ..none.clone() };
    assert!(plan(&outside).await.unwrap_err().contains("set RONDINE_STORAGE_ACCESS_KEY and RONDINE_STORAGE_SECRET_KEY"));
    std::env::set_var("RONDINE_STORAGE_ACCESS_KEY", "theirs");
    std::env::set_var("RONDINE_STORAGE_SECRET_KEY", "wrong");
    assert!(plan(&outside).await.unwrap_err().contains(&endpoint));
    std::env::set_var("RONDINE_STORAGE_SECRET_KEY", "their-secret");
    for n in 0.. {
        match plan(&outside).await {
            Ok(p) => {
                assert!(p.steps.iter().any(|s| s.kind == "files" && s.physical == endpoint), "{:#?}", p.steps);
                break;
            }
            Err(e) => assert!(n < 30, "{e}"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    up(&outside).await;
    // from now on the cluster has the key
    std::env::remove_var("RONDINE_STORAGE_ACCESS_KEY");
    std::env::remove_var("RONDINE_STORAGE_SECRET_KEY");
    nothing_to_do(&outside).await;
    assert_eq!((secret_of("files", "endpoint"), secret_of("files", "secret-key")), (endpoint, "their-secret".to_owned()));
    docker(&["rm", "-f", "rondine-test-s3"]);
    cluster.down(false, log).await.unwrap();
}
