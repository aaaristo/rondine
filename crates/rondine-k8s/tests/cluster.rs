//! Installs into a real cluster, made with kind: `RONDINE_TEST_CLUSTER` is its context, and tests/kind.yaml describes it. Zones are
//! labels of its nodes. The tests take it in turns, and each leaves it as empty as it was.
#![cfg(feature = "provision")]

use rondine_k8s::provision::{Change, Cluster, ClusterSpec, Plan};
use rondine_postgres::Db;
use std::collections::{BTreeMap, BTreeSet};
use std::process::{Command, Stdio};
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
        context: std::env::var("RONDINE_TEST_CLUSTER").unwrap(),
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
    apply(include_str!("hello.yaml"));
    k(&["wait", "ksvc/hello", "--for=condition=Ready", "--timeout=120s"]);
    assert_eq!(k(&["get", "ksvc", "hello", "-o", "jsonpath={.status.url}"]), "http://hello.default.apps.example.com");
    let node = k(&["get", "nodes", "-l", "topology.kubernetes.io/zone", "-o", "jsonpath={.items[0].status.addresses[0].address}"]);
    let port = k(&["-n", "kourier-system", "get", "svc", "kourier", "-o", "jsonpath={.spec.ports[0].nodePort}"]);
    let out = Command::new("curl").args(["-sS", "-m", "20", "--noproxy", "*", "-H", "host: hello.default.apps.example.com", &format!("http://{node}:{port}/")]).output().unwrap();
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
    if try_k(&["get", "crd", "services.serving.knative.dev"]).is_ok() {
        k(&["delete", "ksvc", "--all", "--wait"]);
    }
    if try_k(&["get", "crd", "databases.postgresql.cnpg.io"]).is_ok() {
        k(&["delete", "database", "-A", "--all"]);
    }
    Cluster::connect(spec(&[])).await.unwrap().down(log).await.unwrap();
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
    assert!(cluster.plan_down().await.unwrap_err().contains("default/hello"));
    k(&["delete", "ksvc", "hello"]);
    k(&["create", "namespace", "shop"]);
    k(&["label", "namespace", "shop", "rondine/app=shop"]);
    assert!(cluster.plan_down().await.unwrap_err().contains("still has apps, in the namespaces shop"));
    k(&["delete", "namespace", "shop"]);
    apply(&format!("apiVersion: postgresql.cnpg.io/v1\nkind: Database\nmetadata: {{ name: shop, namespace: {SYSTEM} }}\nspec: {{ name: shop, owner: rondine, cluster: {{ name: postgres }} }}\n"));
    assert!(cluster.plan_down().await.unwrap_err().contains("shop"));
    k(&["-n", SYSTEM, "delete", "database", "shop"]);
    // a service deleted only now still has an ingress, which its controller has to end
    an_app_answers();
    k(&["delete", "ksvc", "hello"]);
    cluster.down(log).await.unwrap();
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
    k(&["-n", "knative-serving", "patch", "cm", "config-domain", "--type=merge", "-p", r#"{"data":{"theirs.example.com":""}}"#]);
    let generations = || k(&["get", "deploy", "-n", "knative-serving", "-o", r#"jsonpath={range .items[*]}{.metadata.name}={.metadata.generation}{"\n"}{end}"#]);
    let before = generations();

    let mut spec = spec(&["az-1", "az-2", "az-3"]);
    let cluster = Cluster::connect(spec.clone()).await.unwrap();
    let p = cluster.plan().await.unwrap();
    assert_eq!(p.foreign.len(), 6, "{:#?}", p.foreign);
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
    apply(&include_str!("hello.yaml").replace("name: hello", "name: theirs").replace(r#"rondine/public: "true""#, ""));
    k(&["wait", "ksvc/theirs", "--for=condition=Ready", "--timeout=120s"]);
    assert_eq!(k(&["get", "ksvc", "theirs", "-o", "jsonpath={.status.url}"]), "http://theirs.default.theirs.example.com");

    // a domain that is no longer wanted goes, theirs stays
    spec.domain = None;
    up_foreign(&spec).await;
    let domains = k(&["-n", "knative-serving", "get", "cm", "config-domain", "-o", "jsonpath={.data}"]);
    assert!(domains.contains("theirs.example.com") && !domains.contains("apps.example.com"), "{domains}");

    Cluster::connect(spec).await.unwrap().down(log).await.unwrap();
    k(&["wait", "ksvc/theirs", "--for=condition=Ready", "--timeout=60s"]);
    assert!(try_k(&["get", "namespace", SYSTEM]).is_err() && try_k(&["get", "namespace", "cnpg-system"]).is_err());
    k(&["delete", "ksvc", "--all", "--wait"]);
    // the controllers have to end what belonged to them
    k(&["wait", "--for=delete", "ingresses.networking.internal.knative.dev", "--all", "--timeout=60s"]);
    for f in ["kourier", "knative", "knative-crds"] {
        k(&["delete", "--ignore-not-found", "-f", &format!("{dir}/{f}.yaml")]);
    }
}

async fn up_foreign(spec: &ClusterSpec) {
    Cluster::connect(spec.clone()).await.unwrap().apply(true, log).await.unwrap();
}
