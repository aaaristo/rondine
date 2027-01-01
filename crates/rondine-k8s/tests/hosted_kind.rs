//! Creates clusters at the fake APIs, whose clusters are a real one: `RONDINE_TEST_CLUSTER`, as in tests/cluster.rs. What a provider
//! does in its clusters is done here: nodes come and go, services get load balancers, and deleted ones are given back.
#![cfg(feature = "provision")]

#[allow(dead_code)]
mod fake;

use fake::{Fake, Machines, TOKEN};
use rondine_k8s::provision::{Change, Cluster, ClusterSpec, Hosted, On, Plan, PostgresSpec};
use std::process::Command;
use std::sync::Arc;

const POOL: &str = "test/pool";
/// Nodes with this aren't ordered yet, so Rondine must not count them. It does count a node that is only cordoned.
const FREE: &str = "test/free";

fn log(line: String) {
    eprintln!("    {line}");
}

fn try_k(args: &[&str]) -> Result<String, String> {
    let out = Command::new("kubectl").arg("--context").arg(std::env::var("RONDINE_TEST_CLUSTER").unwrap()).args(args).output().unwrap();
    let text = |b: &[u8]| String::from_utf8_lossy(b).trim().to_owned();
    if out.status.success() { Ok(text(&out.stdout)) } else { Err(text(&out.stderr)) }
}

fn k(args: &[&str]) -> String {
    try_k(args).unwrap_or_else(|e| panic!("kubectl {args:?}: {e}"))
}

fn lines(args: &[&str]) -> Vec<String> {
    k(args).lines().filter(|l| !l.is_empty()).map(str::to_owned).collect()
}

/// The workers of the cluster are the machines that the provider can give. Until then, and afterwards, nothing runs on them.
struct Kind;

impl Kind {
    fn take_back(node: &str) {
        k(&["taint", "node", node, &format!("{FREE}=:NoSchedule"), "--overwrite"]);
        k(&["label", "node", node, &format!("{POOL}-")]);
        let pods = lines(&["get", "pods", "-A", "--field-selector", &format!("spec.nodeName={node}"), "-o", r#"go-template={{range .items}}{{$own := false}}{{range .metadata.ownerReferences}}{{if eq .kind "DaemonSet"}}{{$own = true}}{{end}}{{end}}{{if not $own}}{{.metadata.namespace}} {{.metadata.name}}{{"\n"}}{{end}}{{end}}"#]);
        for (ns, pod) in pods.iter().filter_map(|p| p.split_once(' ')) {
            assert_ne!(pod.split('-').next(), Some("postgres"), "the provider takes a node with PostgreSQL on it");
            k(&["-n", ns, "delete", "pod", pod, "--force", "--grace-period=0", "--ignore-not-found"]);
        }
    }
}

impl Machines for Kind {
    fn kubeconfig(&self) -> String {
        k(&["config", "view", "--raw", "--minify", "--flatten"])
    }

    fn set(&self, pool: &str, zone: Option<&str>, count: u64) {
        eprintln!("    provider: {count} nodes for {pool}");
        let have = lines(&["get", "nodes", "-l", &format!("{POOL}={pool}"), "-o", "name"]);
        let place = zone.map(|z| format!(",topology.kubernetes.io/zone={z}")).unwrap_or_default();
        let free = lines(&["get", "nodes", "-l", &format!("!{POOL},!node-role.kubernetes.io/control-plane{place}"), "-o", "name"]);
        let count = count as usize;
        assert!(free.len() + have.len() >= count, "the test cluster has too few nodes");
        for n in free.iter().take(count.saturating_sub(have.len())) {
            let n = n.trim_start_matches("node/");
            k(&["label", "node", n, &format!("{POOL}={pool}")]);
            k(&["taint", "node", n, &format!("{FREE}-")]);
        }
        have.iter().skip(count).for_each(|n| Self::take_back(n.trim_start_matches("node/")));
    }

    fn disks(&self) -> Vec<String> {
        lines(&["get", "pv", "-o", r#"jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}"#])
    }

    fn balancers(&self) -> Vec<String> {
        lines(&["get", "svc", "-A", "-o", r#"go-template={{range .items}}{{if eq .spec.type "LoadBalancer"}}{{.metadata.namespace}}/{{.metadata.name}}{{"\n"}}{{end}}{{end}}"#])
    }
}

/// Gives load balancers and takes them back, as the controller of a provider does, which runs as long as the cluster.
fn controller() {
    const FINALIZER: &str = "service.kubernetes.io/load-balancer-cleanup";
    let template = r#"go-template={{range .items}}{{if eq .spec.type "LoadBalancer"}}{{.metadata.namespace}} {{.metadata.name}} {{if .metadata.deletionTimestamp}}gone{{else if .status.loadBalancer.ingress}}done{{else}}new{{end}}{{"\n"}}{{end}}{{end}}"#;
    std::thread::spawn(move || loop {
        // a service may go between the two commands
        for l in try_k(&["get", "svc", "-A", "-o", template]).unwrap_or_default().lines() {
            let [ns, name, state] = l.split(' ').collect::<Vec<_>>()[..] else { continue };
            let patch = |more: &[&str], p: String| try_k(&[&["-n", ns, "patch", "svc", name, "--type=merge", "-p", &p], more].concat());
            let _ = match state {
                "new" => patch(&[], format!(r#"{{"metadata":{{"finalizers":["{FINALIZER}"]}}}}"#)).and_then(|_| patch(&["--subresource=status"], r#"{"status":{"loadBalancer":{"ingress":[{"ip":"203.0.113.7"}]}}}"#.into())),
                "gone" => patch(&[], r#"{"metadata":{"finalizers":null}}"#.into()),
                _ => continue,
            };
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    });
}

async fn start() -> Option<Fake> {
    if std::env::var("RONDINE_TEST_CLUSTER").is_err() {
        eprintln!("skipped: set RONDINE_TEST_CLUSTER to run");
        return None;
    }
    controller();
    // what a test that was interrupted has left
    let left = ClusterSpec { name: "own".into(), context: std::env::var("RONDINE_TEST_CLUSTER").ok(), ..Default::default() };
    Cluster::connect(left).await.unwrap().down(true, log).await.unwrap();
    for (i, n) in lines(&["get", "nodes", "-l", "!node-role.kubernetes.io/control-plane", "-o", r#"jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}"#]).iter().enumerate() {
        k(&["label", "node", n, &format!("topology.kubernetes.io/zone=az-{}", i + 1), "--overwrite"]);
        Kind::take_back(n);
    }
    Some(Fake::start(Some(Arc::new(Kind))).await)
}

async fn hosted(fake: &Fake, spec: &ClusterSpec) -> Hosted {
    Hosted::connect(spec.clone(), Some(TOKEN), fake.endpoints()).await.unwrap()
}

async fn plan(fake: &Fake, spec: &ClusterSpec) -> Plan {
    hosted(fake, spec).await.plan().await.unwrap()
}

async fn up(fake: &Fake, spec: &ClusterSpec) {
    hosted(fake, spec).await.apply(false, log).await.unwrap();
    let p = plan(fake, spec).await;
    assert!(!p.has_changes(), "{:#?}", p.steps);
}

fn bill(fake: &Fake, start: &str) -> Vec<String> {
    let mut all: Vec<String> = fake.bill().into_iter().filter(|b| b.starts_with(start)).collect();
    all.sort();
    all
}

fn secret(key: &str) -> String {
    k(&["-n", "rondine-system", "get", "secret", "storage", "-o", &format!("go-template={{{{index .data \"{key}\" | base64decode}}}}")])
}

fn bucket_in(plan: &Plan) -> String {
    plan.steps.iter().find(|s| s.kind == "storage").unwrap().physical.split(' ').nth(1).unwrap().to_owned()
}

fn postgres() -> PostgresSpec {
    PostgresSpec { disk_gb: Some(1), ..Default::default() }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_in_three_zones() {
    let Some(fake) = start().await else { return };
    let on = On { provider: "infomaniak".into(), region: "dc4-a".into(), project: Some("Shop".into()), ..Default::default() };
    let of = |zones: [&str; 3]| ClusterSpec { name: "own".into(), on: Some(on.clone()), zones: Some(zones.map(str::to_owned).to_vec()), postgres: postgres(), ..Default::default() };
    let (first, moved) = (of(["az-1", "az-2", "az-3"]), of(["az-2", "az-3", "az-4"]));

    // somebody else has the name of the bucket
    let taken = bucket_in(&plan(&fake, &first).await);
    fake.state.lock().unwrap().taken.insert(taken.clone());

    up(&fake, &first).await;
    assert_eq!(bill(&fake, "nodes"), ["nodes rondine-az-1", "nodes rondine-az-2", "nodes rondine-az-3"]);
    assert_eq!((bill(&fake, "disk").len(), bill(&fake, "load balancer")), (3, vec!["load balancer kourier-system/kourier".to_owned()]));
    assert!(plan(&fake, &first).await.survives.contains("zone"));
    let bucket = secret("bucket");
    assert!(taken.starts_with("rondine-own-") && taken.ends_with("-gva1") && bucket == format!("{taken}-2"), "{bucket}");
    {
        let s = fake.state.lock().unwrap();
        assert!(s.buckets.contains_key(&bucket) && s.users.len() == 1 && s.keys.len() == 1);
        assert_eq!(s.keys[0]["secret"], *secret("secret-key"));
    }

    // another zone: its nodes come first, and the old ones go last
    fake.writes();
    let p = plan(&fake, &moved).await;
    let change = |zone: &str| p.steps.iter().find(|s| s.kind == "nodes" && s.logical.ends_with(zone)).unwrap().change.clone();
    assert_eq!((change("az-4"), change("az-1"), change("az-2")), (Change::Create, Change::Delete, Change::Keep));
    up(&fake, &moved).await;
    assert_eq!(bill(&fake, "nodes"), ["nodes rondine-az-2", "nodes rondine-az-3", "nodes rondine-az-4"]);
    assert_eq!(fake.writes().iter().map(|w| w.split(' ').next().unwrap()).collect::<Vec<_>>(), ["POST", "DELETE"]);

    // what somebody else ordered would be lost, or go on costing money
    k(&["create", "service", "loadbalancer", "theirs", "--tcp=80:80"]);
    let h = hosted(&fake, &moved).await;
    for e in [h.plan_down(false).await.err(), h.down(false, log).await.err()] {
        assert!(e.as_deref().unwrap_or_default().contains("default/theirs"), "{e:?}");
    }
    assert_eq!(bill(&fake, "disk").len(), 3);
    k(&["delete", "service", "theirs"]);

    h.down(false, log).await.unwrap();
    assert_eq!(fake.bill(), [format!("bucket {bucket}")]);
    assert!(fake.state.lock().unwrap().keys.is_empty(), "nobody needs a key any more");
    h.down(true, log).await.unwrap();
    assert!(fake.bill().is_empty() && fake.state.lock().unwrap().users.is_empty() && fake.state.lock().unwrap().keys.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_without_zones_and_its_storage() {
    let Some(fake) = start().await else { return };
    k(&["label", "nodes", "--all", "topology.kubernetes.io/zone-"]);
    let on = On { provider: "digitalocean".into(), region: "fra1".into(), nodes: Some((1, 1)), ..Default::default() };
    let spec = ClusterSpec { name: "own".into(), on: Some(on), postgres: postgres(), ..Default::default() };
    // an `up` was interrupted right before it created the bucket
    let wanted = bucket_in(&plan(&fake, &spec).await);
    let key = |name: &str, grants| serde_json::json!({ "name": name, "access_key": format!("left-{name}"), "secret_key": "x", "grants": grants });
    let all = serde_json::json!([{ "bucket": "", "permission": "fullaccess" }]);
    fake.state.lock().unwrap().keys = vec![key(&wanted, serde_json::json!([])), key(&format!("setup-{wanted}"), all)];

    up(&fake, &spec).await;
    let bucket = secret("bucket");
    assert_eq!(bucket, wanted);
    let keys = || fake.state.lock().unwrap().keys.clone();
    // the one that could do everything is gone
    assert_eq!(keys().iter().map(|k| k["grants"].clone()).collect::<Vec<_>>(), [serde_json::json!([{ "bucket": bucket, "permission": "readwrite" }])]);
    assert_eq!(keys()[0]["secret_key"], *secret("secret-key"));

    // the key in the cluster is no longer the one at the provider
    k(&["-n", "rondine-system", "delete", "secret", "storage"]);
    let before = keys()[0]["access_key"].clone();
    let p = plan(&fake, &spec).await;
    assert!(p.steps.iter().any(|s| s.kind == "storage" && matches!(s.change, Change::Update(_))), "{:#?}", p.steps);
    up(&fake, &spec).await;
    assert!(keys().len() == 1 && keys()[0]["access_key"] != before);
    let more: Vec<(String, String)> = (0..3).map(|n| (format!("base/{n}"), String::new())).collect();
    fake.state.lock().unwrap().buckets.get_mut(&bucket).unwrap().extend(more);

    // the data stays, and a new cluster finds it
    hosted(&fake, &spec).await.down(false, log).await.unwrap();
    assert_eq!(fake.bill(), [format!("bucket {bucket}")]);
    assert!(keys().len() == 1 && keys()[0]["grants"] == serde_json::json!([]), "{:?}", keys());
    up(&fake, &spec).await;
    assert_eq!(secret("bucket"), bucket);
    assert_eq!(fake.state.lock().unwrap().buckets[&bucket].len(), 3);

    hosted(&fake, &spec).await.down(true, log).await.unwrap();
    assert!(fake.bill().is_empty() && keys().is_empty(), "{:?} {:?}", fake.bill(), keys());
}
