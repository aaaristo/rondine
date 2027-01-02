//! The objects that a cluster gets: the releases of Knative, Kourier and CloudNativePG, changed for the number of copies, and the
//! PostgreSQL that the apps share.

use super::placement::{Placement, Spread};
use super::{ClusterSpec, Durability, PostgresSpec, Result, NAMESPACE, PART};
use serde_json::{json, Map, Value};

pub(super) const KNATIVE: &str = "knative";
pub(super) const KOURIER: &str = "kourier";
pub(super) const OPERATOR: &str = "cloudnative-pg";
pub(super) const POSTGRES: &str = "postgres";
/// Also the name of the storage for files, and of its address below the domain.
pub(super) const FILES: &str = "files";
/// The gateway that Rondine installs, as Knative calls it.
pub(super) const GATEWAY: &str = "kourier.ingress.networking.knative.dev";

const KNATIVE_CRDS: &str = include_str!("../../manifests/knative-crds.yaml");
const KNATIVE_CORE: &str = include_str!("../../manifests/knative.yaml");
const KOURIER_ALL: &str = include_str!("../../manifests/kourier.yaml");
const OPERATOR_ALL: &str = include_str!("../../manifests/cloudnative-pg.yaml");

const POSTGRES_IMAGE: &str = "ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie";
pub(super) const DISK_GB: u32 = 20;
/// Connections of PostgreSQL. Each app gets up to [`APP_CONNECTIONS`] of them, and gives them back after a minute without work.
const CONNECTIONS: u32 = 300;
const APP_CONNECTIONS: u32 = 20;
/// For an app with a PostgreSQL of its own.
const OWN_CONNECTIONS: u32 = 100;
/// Streams and scheduled runs have up to 14 minutes.
pub(super) const TIMEOUT_SECONDS: u32 = 900;
/// The features of Knative that Rondine's options need, and that are off in its release.
pub(super) const FEATURES: [&str; 3] = ["kubernetes.podspec-nodeselector", "kubernetes.podspec-tolerations", "kubernetes.podspec-topologyspreadconstraints"];
/// The port of the node where the gateway of a cluster on this computer listens.
pub(super) const LOCAL_NODE_PORT: u16 = 31080;

/// The version in a manifest: what it puts into the label that everybody uses for it, or the one of its image.
pub(super) fn version(part: &str) -> &'static str {
    let (text, before) = match part {
        KNATIVE => (KNATIVE_CORE, "app.kubernetes.io/version: \""),
        KOURIER => (KOURIER_ALL, "app.kubernetes.io/version: \""),
        FILES => (super::files::IMAGE, ":"),
        _ => (OPERATOR_ALL, "image: ghcr.io/cloudnative-pg/cloudnative-pg:"),
    };
    text.split_once(before).and_then(|(_, rest)| rest.split(['"', '\n']).next()).unwrap_or_default()
}

fn parse(yaml: &str) -> Result<Vec<Value>> {
    let all: Vec<Value> = serde_saphyr::from_multiple(yaml).map_err(|e| format!("a manifest: {e}"))?;
    Ok(all.into_iter().filter(Value::is_object).collect())
}

/// A webhook that has no server yet would refuse what comes after it, so those go last.
fn rank(o: &Value) -> u8 {
    match o["kind"].as_str().unwrap_or_default() {
        "CustomResourceDefinition" => 0,
        "Namespace" => 1,
        "ServiceAccount" | "ClusterRole" | "Role" => 2,
        "ClusterRoleBinding" | "RoleBinding" | "ConfigMap" | "Secret" => 3,
        "ValidatingWebhookConfiguration" | "MutatingWebhookConfiguration" => 5,
        _ => 4,
    }
}

/// What a part consists of, in the order to apply it.
pub(super) fn objects(part: &'static str, spec: &ClusterSpec, p: &Placement) -> Result<Vec<Value>> {
    let mut all = match part {
        KNATIVE => [parse(KNATIVE_CRDS)?, parse(KNATIVE_CORE)?].concat(),
        KOURIER => parse(KOURIER_ALL)?,
        OPERATOR => parse(OPERATOR_ALL)?,
        _ => database(&Postgres::shared(spec), p),
    };
    // the release has its CRDs in both files of Knative
    let mut seen = std::collections::BTreeSet::new();
    all.retain(|o| seen.insert(super::api::Ref::of(o)));
    if part != POSTGRES {
        adapt(&mut all, spec, p);
        all.extend(budgets(&all, p));
    }
    own(&mut all, part);
    all.sort_by_key(rank);
    Ok(all)
}

/// What `.patch(..)` on the cluster changes in these objects.
pub(super) fn patch_all(all: &mut [Value], spec: &ClusterSpec) -> Result<()> {
    for (kind, n, patch) in &spec.patches {
        for o in all.iter_mut().filter(|o| o["kind"] == kind.as_str() && name(o) == n) {
            super::patch::apply(&format!("the {kind} {n}"), o, patch, if kind == "Cluster" { OWN_OF_POSTGRES } else { &["spec/selector"] })?;
        }
    }
    Ok(())
}

/// Marks objects as installed by Rondine.
pub(super) fn own(all: &mut [Value], part: &str) {
    all.iter_mut().for_each(|o| o["metadata"]["labels"][PART] = json!(part));
}

fn name(o: &Value) -> &str {
    o["metadata"]["name"].as_str().unwrap_or_default()
}

fn adapt(all: &mut [Value], spec: &ClusterSpec, p: &Placement) {
    // the HorizontalPodAutoscaler of a Deployment decides its copies; two that set them would fight
    let scaled: Vec<String> = all.iter().filter(|o| o["kind"] == "HorizontalPodAutoscaler").map(|o| o["spec"]["scaleTargetRef"]["name"].as_str().unwrap_or_default().to_owned()).collect();
    for o in all.iter_mut() {
        match (o["kind"].as_str().unwrap_or_default(), name(o).to_owned().as_str()) {
            ("Deployment", deployment) => {
                if !scaled.iter().any(|s| s == deployment) {
                    o["spec"]["replicas"] = json!(p.copies());
                }
                let selector = o["spec"]["selector"].clone();
                let pod = &mut o["spec"]["template"]["spec"];
                spread(pod, &selector, p);
                if deployment == "activator" {
                    pod["terminationGracePeriodSeconds"] = json!(TIMEOUT_SECONDS);
                }
                if let Some(secret) = spec.certificate.as_ref().filter(|_| deployment == "net-kourier-controller") {
                    for e in pod["containers"][0]["env"].as_array_mut().into_iter().flatten() {
                        match e["name"].as_str() {
                            Some("CERTS_SECRET_NAMESPACE") => e["value"] = json!(NAMESPACE),
                            Some("CERTS_SECRET_NAME") => e["value"] = json!(secret),
                            _ => {}
                        }
                    }
                }
            }
            ("HorizontalPodAutoscaler", _) => o["spec"]["minReplicas"] = json!(p.copies()),
            ("PodDisruptionBudget", _) => {
                // the releases have `minAvailable: 80%`, which with one or two copies means that no node can ever be emptied
                let selector = o["spec"]["selector"].clone();
                o["spec"] = json!({ "selector": selector, "maxUnavailable": 1 });
            }
            ("ConfigMap", "config-defaults") => o["data"]["max-revision-timeout-seconds"] = json!(TIMEOUT_SECONDS.to_string()),
            ("ConfigMap", "config-features") => FEATURES.iter().for_each(|f| o["data"][*f] = json!("enabled")),
            ("ConfigMap", "config-network") => o["data"]["ingress-class"] = json!(GATEWAY),
            // the webhook of Knative writes its own rules
            ("ValidatingWebhookConfiguration" | "MutatingWebhookConfiguration", n) if n.ends_with("knative.dev") => {
                for w in o["webhooks"].as_array_mut().into_iter().flatten() {
                    w.as_object_mut().map(|w| w.remove("rules"));
                }
            }
            ("Service", "kourier") if spec.local => {
                o["spec"]["type"] = json!("NodePort");
                for port in o["spec"]["ports"].as_array_mut().into_iter().flatten().filter(|p| p["port"] == 80) {
                    port["nodePort"] = json!(LOCAL_NODE_PORT);
                }
            }
            _ => {}
        }
    }
}

/// Puts the copies into different zones or on different nodes, and replaces them soon when a node is gone.
pub(super) fn spread(pod: &mut Value, selector: &Value, p: &Placement) {
    if p.spread != Spread::None {
        pod["topologySpreadConstraints"] = json!([{
            "maxSkew": 1,
            "topologyKey": p.topology(),
            "whenUnsatisfiable": "DoNotSchedule",
            // otherwise the nodes of a dead zone still count, and a new pod waits for them
            "nodeTaintsPolicy": "Honor",
            "labelSelector": selector,
            // during an update, old and new pods are counted apart
            "matchLabelKeys": ["pod-template-hash"],
        }]);
        let gone = |key: &str| json!({ "key": key, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 30 });
        let mut tolerations = pod["tolerations"].as_array().cloned().unwrap_or_default();
        tolerations.extend([gone("node.kubernetes.io/not-ready"), gone("node.kubernetes.io/unreachable")]);
        pod["tolerations"] = json!(tolerations);
    }
    if let Some(nodes) = nodes(p) {
        pod["affinity"]["nodeAffinity"] = nodes;
    }
}

/// Keeps pods in the zones that the cluster lists.
fn nodes(p: &Placement) -> Option<Value> {
    p.pinned.then(|| {
        let zones = json!({ "key": "topology.kubernetes.io/zone", "operator": "In", "values": p.zones });
        json!({ "requiredDuringSchedulingIgnoredDuringExecution": { "nodeSelectorTerms": [{ "matchExpressions": [zones] }] } })
    })
}

/// So that emptying nodes one after the other leaves a copy, also of what has no such rule in its release.
fn budgets(all: &[Value], p: &Placement) -> Vec<Value> {
    let covered: Vec<&Value> = all.iter().filter(|o| o["kind"] == "PodDisruptionBudget").map(|o| &o["spec"]["selector"]["matchLabels"]["app"]).collect();
    let bare = |o: &&Value| o["kind"] == "Deployment" && !covered.contains(&&o["spec"]["selector"]["matchLabels"]["app"]);
    all.iter().filter(|_| p.spread != Spread::None).filter(bare).map(|o| budget(&format!("{}-pdb", name(o)), o["metadata"]["namespace"].as_str().unwrap_or_default(), &o["spec"]["selector"])).collect()
}

pub(super) fn budget(name: &str, namespace: &str, selector: &Value) -> Value {
    json!({
        "apiVersion": "policy/v1", "kind": "PodDisruptionBudget", "metadata": { "name": name, "namespace": namespace },
        "spec": { "selector": selector, "maxUnavailable": 1 },
    })
}

/// The name of the PostgreSQL that all apps share, and of the PgBouncer in front of it.
pub(super) const CLUSTER: &str = "postgres";
pub(super) const POOL: &str = "pool";

/// Says for which placement the operator has made the pods of PgBouncer, because it takes a moment to make new ones.
pub(super) const PLACEMENT: &str = "rondine/placement";

pub(super) fn placement(p: &Placement) -> String {
    let zones = if p.pinned { p.zones.join(",") } else { "any".to_owned() };
    format!("{} in {zones}", p.topology())
}

/// There are options for these, which also take care of the data.
const OWN_OF_POSTGRES: &[&str] = &["spec/instances", "spec/bootstrap", "spec/certificates", "spec/storage", "spec/postgresql/synchronous", "spec/affinity"];

/// A PostgreSQL with a PgBouncer in front of it: the one that the apps share, or one for a single app.
pub(super) struct Postgres<'a> {
    pub(super) name: &'a str,
    pub(super) pool: &'a str,
    /// Connections for each app.
    pub(super) connections: u32,
    /// Without the option.
    pub(super) disk_gb: u32,
    pub(super) options: &'a PostgresSpec,
}

impl Postgres<'_> {
    fn shared(spec: &ClusterSpec) -> Postgres<'_> {
        Postgres { name: CLUSTER, pool: POOL, connections: spec.connections_per_app.unwrap_or(APP_CONNECTIONS), disk_gb: disk_gb(spec), options: &spec.postgres }
    }

    pub(super) fn dedicated<'a>(name: &'a str, pool: &'a str, options: &'a PostgresSpec) -> Postgres<'a> {
        Postgres { name, pool, connections: OWN_CONNECTIONS, disk_gb: options.disk_gb.unwrap_or(DISK_GB), options }
    }
}

pub(super) fn database(of: &Postgres<'_>, p: &Placement) -> Vec<Value> {
    let many = p.instances() > 1;
    let (cluster_name, pool_name, options) = (of.name, of.pool, of.options);
    let hosts: Vec<String> = ["", ".{}", ".{}.svc", ".{}.svc.cluster.local"].iter().map(|s| format!("{pool_name}{}", s.replace("{}", NAMESPACE))).collect();
    let mut cluster = json!({
        "apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "metadata": { "name": cluster_name, "namespace": NAMESPACE },
        "spec": {
            "instances": p.instances(),
            "imageName": POSTGRES_IMAGE,
            // not `app`, which could be the name of an app
            "bootstrap": { "initdb": { "database": "rondine", "owner": "rondine", "localeCollate": "C", "localeCType": "C" } },
            // apps check the name of the server, and they connect to the pool
            "certificates": { "serverAltDNSNames": hosts },
            "storage": { "size": format!("{}Gi", of.disk_gb) },
            "resources": { "requests": { "cpu": cpu(options.cpu.unwrap_or(0.1)), "memory": format!("{}Mi", options.memory_mb.unwrap_or(512)) } },
            "postgresql": { "parameters": { "max_connections": CONNECTIONS.to_string() } },
            "affinity": { "enablePodAntiAffinity": true, "podAntiAffinityType": "required", "topologyKey": p.topology() },
            // with one instance it would keep its node from being emptied for ever
            "enablePDB": many,
        },
    });
    let s = &mut cluster["spec"];
    if let Some(mb) = options.memory_mb {
        // it may use what is free only as long as nobody has said how much it has
        s["resources"]["limits"]["memory"] = json!(format!("{mb}Mi"));
    }
    for (k, v) in &options.parameters {
        s["postgresql"]["parameters"][k] = json!(v);
    }
    if let Some(class) = &options.storage_class {
        s["storage"]["storageClass"] = json!(class);
    }
    if many {
        // when PostgreSQL has to restart, another instance takes over, which is shorter
        s["primaryUpdateMethod"] = json!("switchover");
        // a commit waits for one of the two others, and only one that has it can take over
        s["postgresql"]["synchronous"] = json!({ "method": "any", "number": 1, "dataDurability": "required", "failoverQuorum": true });
        if options.durability == Durability::Preferred {
            s["postgresql"]["synchronous"] = json!({ "method": "any", "number": 1, "dataDurability": "preferred" });
        }
    }
    if let Some(nodes) = nodes(p) {
        s["affinity"]["nodeAffinity"] = nodes;
    }
    let selector = json!({ "matchLabels": { "cnpg.io/poolerName": pool_name } });
    let mut pod = json!({ "containers": [] });
    spread(&mut pod, &selector, p);
    let pool = json!({
        "apiVersion": "postgresql.cnpg.io/v1", "kind": "Pooler", "metadata": { "name": pool_name, "namespace": NAMESPACE },
        "spec": {
            "cluster": { "name": cluster_name }, "type": "rw", "instances": p.copies(),
            "pgbouncer": {
                "poolMode": "transaction",
                "parameters": {
                    "client_tls_sslmode": "require",
                    // for each app, and in each copy of PgBouncer
                    "default_pool_size": (of.connections / p.copies()).max(1).to_string(),
                    "max_client_conn": "5000",
                    "max_prepared_statements": "0",
                    "server_idle_timeout": "60",
                },
            },
            "template": { "metadata": { "annotations": { PLACEMENT: placement(p) } }, "spec": pod },
        },
    });
    let mut all = vec![cluster, pool];
    if many {
        all.push(budget(&format!("{pool_name}-pdb"), NAMESPACE, &selector));
    }
    all
}

pub(super) fn disk_gb(spec: &ClusterSpec) -> u32 {
    spec.postgres.disk_gb.unwrap_or(if spec.local { 2 } else { DISK_GB })
}

/// As Kubernetes writes it.
pub(super) fn cpu(cores: f64) -> String {
    format!("{}m", (cores * 1000.0).round().max(1.0) as u64)
}

/// The namespace, which comes first.
pub(super) fn namespace() -> Value {
    json!({ "apiVersion": "v1", "kind": "Namespace", "metadata": { "name": NAMESPACE, "labels": { PART: "cluster" } } })
}

/// What the apps' `up` reads, and the next `cluster up`.
pub(super) fn settings(spec: &ClusterSpec, p: &Placement, versions: &[(&str, &str)]) -> Value {
    let mut data = Map::new();
    let mut set = |k: &str, v: String| drop(data.insert(k.to_owned(), Value::String(v)));
    set("name", spec.name.clone());
    set("zones", p.zones.join(","));
    set("spread", serde_json::to_value(p.spread).ok().and_then(|v| v.as_str().map(str::to_owned)).unwrap_or_default());
    if let Some(r) = &spec.region {
        set("region", r.clone());
    }
    if let Some(d) = &spec.domain {
        set("domain", d.clone());
    }
    if spec.local {
        set("port", super::local::PORT.to_string());
    }
    if spec.certificate.is_some() {
        set("https", "1".into());
    }
    if let Some(a) = &spec.authority {
        set("authority", format!("{}\n", a.trim()));
    }
    if let Some(m) = &spec.images_from {
        // the pods of apps have a container of Knative too
        set("images", m.clone());
        spec.pull_secret.iter().for_each(|p| set("pull", p.clone()));
    }
    if p.pinned {
        set("pinned", "1".into());
    }
    // what apps in production have to know
    set("instances", p.instances().to_string());
    if spec.postgres.durability == Durability::Preferred {
        set("durability", "preferred".into());
    }
    versions.iter().for_each(|(part, v)| set(part, (*v).to_owned()));
    json!({ "apiVersion": "v1", "kind": "ConfigMap", "metadata": { "name": "cluster", "namespace": NAMESPACE, "labels": { PART: "cluster" } }, "data": data })
}

#[cfg(test)]
mod tests {
    use super::super::placement::Node;
    use super::*;

    fn place(zones: &[&str], pinned: bool) -> Placement {
        let nodes: Vec<Node> = zones.iter().enumerate().map(|(i, z)| Node { name: format!("n{i}"), zone: Some((*z).to_owned()) }).collect();
        let listed: Vec<String> = zones.iter().map(|z| (*z).to_owned()).collect();
        Placement::new(&nodes, pinned.then_some(&listed[..])).unwrap()
    }

    fn of<'a>(all: &'a [Value], kind: &str, wanted: &str) -> &'a Value {
        all.iter().find(|o| o["kind"] == kind && name(o) == wanted).unwrap_or_else(|| panic!("no {kind} {wanted}"))
    }

    #[test]
    fn every_document_of_the_releases_is_read() {
        let spec = ClusterSpec::default();
        for (part, texts) in [(KNATIVE, vec![KNATIVE_CRDS, KNATIVE_CORE]), (KOURIER, vec![KOURIER_ALL]), (OPERATOR, vec![OPERATOR_ALL])] {
            let all = objects(part, &spec, &place(&["a"], false)).unwrap();
            let mut names: Vec<(String, String)> = Vec::new();
            for doc in texts.join("\n---\n").split("\n---") {
                let line = |k: &str| doc.lines().find_map(|l| l.strip_prefix(k)).map(|v| v.trim().trim_matches('"').to_owned());
                if let (Some(kind), Some(name)) = (line("kind: "), line("  name: ")) {
                    names.push((kind, name));
                }
            }
            names.sort();
            names.dedup();
            let mut got: Vec<(String, String)> = all.iter().map(|o| (o["kind"].as_str().unwrap().to_owned(), name(o).to_owned())).collect();
            got.sort();
            got.dedup();
            assert_eq!(got, names, "{part}");
            assert!(all.iter().all(|o| o["metadata"]["labels"][PART] == part));
            assert!(version(part).split('.').count() == 3, "{part}: {}", version(part));
            assert!(all.windows(2).all(|w| rank(&w[0]) <= rank(&w[1])));
        }
    }

    /// A release that gets an image from yet another registry is noticed here.
    #[test]
    fn no_image_is_left_out_of_the_mirror() {
        fn images(v: &Value, out: &mut Vec<String>) {
            match v {
                Value::Object(o) => o.iter().for_each(|(k, v)| match v.as_str().filter(|_| ["image", "imageName", "queue-sidecar-image"].contains(&k.as_str())) {
                    Some(i) => out.push(i.to_owned()),
                    None => images(v, out),
                }),
                Value::Array(a) => a.iter().for_each(|v| images(v, out)),
                _ => {}
            }
        }
        let spec = ClusterSpec { certificate: Some("apps-tls".into()), ..Default::default() };
        let mut all: Vec<Value> = [KNATIVE, KOURIER, OPERATOR, POSTGRES].iter().flat_map(|part| objects(part, &spec, &place(&["a"], false)).unwrap()).collect();
        let moved = crate::provision::mirror::use_mirror(&mut all, Some("reg.acme.com"), Some("pull"));
        let mut found = Vec::new();
        all.iter().filter(|o| o["kind"] != "CustomResourceDefinition").for_each(|o| images(o, &mut found));
        assert!(found.len() >= 10 && found.iter().all(|i| i.starts_with("reg.acme.com/")), "{found:#?}");
        assert_eq!(moved.len(), 10);
        let env = &of(&all, "Deployment", "net-kourier-controller")["spec"]["template"]["spec"]["containers"][0]["env"];
        assert_eq!(env.as_array().unwrap().iter().filter(|e| e["value"] == "apps-tls" || e["value"] == NAMESPACE).count(), 2);
    }

    #[test]
    fn two_copies_apart_from_each_other() {
        let spec = ClusterSpec { domain: Some("apps.example.com".into()), ..Default::default() };
        for (p, key) in [(place(&["a", "b", "c"], true), "topology.kubernetes.io/zone"), (place(&["a", "a", "a"], false), "kubernetes.io/hostname")] {
            let all: Vec<Value> = [KNATIVE, KOURIER, OPERATOR].iter().flat_map(|part| objects(part, &spec, &p).unwrap()).collect();
            let scaled: Vec<&str> = all.iter().filter(|o| o["kind"] == "HorizontalPodAutoscaler").map(|o| o["spec"]["scaleTargetRef"]["name"].as_str().unwrap()).collect();
            let budgets: Vec<&Value> = all.iter().filter(|o| o["kind"] == "PodDisruptionBudget").collect();
            let deployments: Vec<&Value> = all.iter().filter(|o| o["kind"] == "Deployment").collect();
            assert_eq!(deployments.len(), 7);
            for d in deployments {
                let pod = &d["spec"]["template"]["spec"];
                assert_eq!(pod["topologySpreadConstraints"][0]["topologyKey"], key);
                assert_eq!(pod["topologySpreadConstraints"][0]["labelSelector"], d["spec"]["selector"]);
                assert_eq!(pod["affinity"]["nodeAffinity"].is_object(), p.pinned);
                assert_eq!(budgets.iter().filter(|b| b["spec"]["selector"] == d["spec"]["selector"] || b["spec"]["selector"]["matchLabels"]["app"].as_str().is_some_and(|a| d["spec"]["selector"]["matchLabels"]["app"] == a)).count(), 1, "{}", name(d));
                match scaled.contains(&name(d)) {
                    true => assert!(d["spec"]["replicas"].is_null()),
                    false => assert_eq!(d["spec"]["replicas"], 2),
                }
            }
            assert!(all.iter().filter(|o| o["kind"] == "HorizontalPodAutoscaler").all(|o| o["spec"]["minReplicas"] == 2));
            assert!(budgets.iter().all(|b| b["spec"]["maxUnavailable"] == 1 && b["spec"]["minAvailable"].is_null()));
            assert_eq!(of(&all, "ConfigMap", "config-defaults")["data"]["max-revision-timeout-seconds"], "900");
            assert_eq!(of(&all, "Deployment", "activator")["spec"]["template"]["spec"]["terminationGracePeriodSeconds"], 900);
        }
    }

    #[test]
    fn postgres_has_three_instances_or_one() {
        let spec = ClusterSpec { postgres: super::super::PostgresSpec { disk_gb: Some(50), storage_class: Some("fast".into()), ..Default::default() }, ..Default::default() };
        let all = objects(POSTGRES, &spec, &place(&["a", "b", "c"], false)).unwrap();
        let (pg, pool) = (&of(&all, "Cluster", CLUSTER)["spec"], &of(&all, "Pooler", POOL)["spec"]);
        assert_eq!(pg["instances"], 3);
        assert_eq!(pg["storage"], json!({ "size": "50Gi", "storageClass": "fast" }));
        assert_eq!(pg["postgresql"]["synchronous"]["dataDurability"], "required");
        assert_eq!(pg["affinity"]["topologyKey"], "topology.kubernetes.io/zone");
        assert_eq!((&pool["instances"], &pool["pgbouncer"]["parameters"]["default_pool_size"]), (&json!(2), &json!("10")));
        let all = objects(POSTGRES, &spec, &place(&["a"], false)).unwrap();
        let (pg, pool) = (&of(&all, "Cluster", CLUSTER)["spec"], &of(&all, "Pooler", POOL)["spec"]);
        assert_eq!((&pg["instances"], &pg["enablePDB"]), (&json!(1), &json!(false)));
        assert!(pg["postgresql"]["synchronous"].is_null());
        assert_eq!((&pool["instances"], &pool["pgbouncer"]["parameters"]["default_pool_size"]), (&json!(1), &json!("20")));
        assert_eq!(all.len(), 2);
    }
}
