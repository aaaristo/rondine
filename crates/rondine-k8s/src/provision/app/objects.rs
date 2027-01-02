//! The objects of an app.

use super::{AppPostgres, ManifestSpec, Pods, TargetSpec};
use crate::platform::{own, BUCKETS_VAR, LEADER_VAR, OWN_DIR, REGION_VAR, ROLE_VAR, SECRETS_DIR, SERVICE_URL_VAR, TARGET_VAR, TELL_VAR};
use crate::provision::api::Ref;
use crate::provision::files::random;
use crate::provision::parts::{cpu, database, Postgres, CLUSTER, POOL, TIMEOUT_SECONDS};
use crate::provision::placement::{Placement, Spread};
use crate::provision::{dispatcher, patch, Result, APP, NAMESPACE};
use crate::dispatcher::{Entry, ROLE};
use crate::sign::waking;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(super) const WEB: &str = "web";
pub(super) const WORK: &str = "work";
/// The Secrets in the app's namespace: what Rondine keeps, and what `rondine secret set` stores.
const OWN: &str = "own";
pub(super) const SECRETS: &str = "secrets";
const PULL: &str = "registry";
/// Annotations of the app's namespace.
pub(super) const OWNER: &str = "rondine/deployment";
pub(super) const LOCK: &str = "rondine/data-lock";
pub(super) const BUCKETS: &str = "rondine/buckets";
/// Where the documents are: `shared`, `dedicated`, or `existing/` and the name of the secret.
pub(super) const POSTGRES: &str = "rondine/postgres";
/// On a namespace from when `up` begins to change the app until the version that stays has taken over all of its work.
pub(super) const UNFINISHED: &str = "rondine/unfinished";
/// Of a pod template. A new password or key needs new pods, because they read them when they start.
const SETTINGS: &str = "rondine/settings";
pub(super) const SERVING: &str = "serving.knative.dev/v1";
pub(super) const MAPPING: &str = "serving.knative.dev/v1beta1";
pub(super) const CLAIM: &str = "networking.internal.knative.dev/v1alpha1";
/// The label that Knative gives to the pods of a service.
pub(super) const POD_OF: &str = "serving.knative.dev/service";

const MEMORY_MB: u32 = 512;
const MAX_INSTANCES: u32 = 100;
const REQUESTS: u32 = 80;
/// Handlers of one pod that were started by a request. They take longer and need more than an endpoint.
const WORK_REQUESTS: u32 = 10;
/// How many pieces of work the dispatcher starts at the same time, however many pods there may be.
const AT_ONCE: u32 = 200;
/// How long the last pod stays when there is nothing to do, in seconds.
const AWAKE: u32 = 300;
/// What of a Knative Service follows from the code, or keeps the app apart from the others.
const OWN_FIELDS: [&str; 6] = [
    "metadata/labels/networking.knative.dev~visibility",
    "spec/traffic",
    "spec/template/metadata/name",
    "spec/template/spec/serviceAccountName",
    "spec/template/spec/automountServiceAccountToken",
    "spec/template/spec/containers/0/image",
];

fn hash6(s: &str) -> String {
    Sha256::digest(s.as_bytes()).iter().take(3).map(|b| format!("{b:02x}")).collect()
}

/// Shortens `name` to `max` characters, keeping it unique with a hash at its end.
fn fit(name: &str, max: usize) -> String {
    if name.len() <= max {
        return name.to_owned();
    }
    format!("{}-{}", name.chars().take(max - 7).collect::<String>().trim_end_matches('-'), hash6(name))
}

/// Names that follow from the app, the environment and the target.
pub struct Names {
    /// Of the namespace, the database, its user, and the address below the cluster's domain. It always has two `-`, so it is never
    /// one of Rondine's own.
    pub base: String,
}

impl Names {
    pub fn new(t: &TargetSpec) -> Names {
        Names { base: fit(&format!("{}-{}-{}", t.app, t.env, t.target), 63) }
    }

    /// Of a PostgreSQL that only this app has, and of its PgBouncer. CloudNativePG allows 50 characters, and adds to them for the names
    /// of its own objects. With the hash, none of these is the secret of another app.
    pub(super) fn postgres(&self) -> (String, String) {
        let name = format!("{}-{}", fit(&self.base, 36), hash6(&format!("postgres/{}", self.base)));
        (name.clone(), format!("{name}-pool"))
    }

    /// At most storages a bucket's name has to be unique among those of all customers.
    fn bucket(&self, logical: &str, endpoint: &str) -> String {
        format!("{}-{}", fit(&format!("{}-{logical}", self.base), 56), hash6(&format!("{endpoint}/{}/{logical}", self.base)))
    }
}

pub(super) fn owner(t: &TargetSpec) -> String {
    format!("{}/{}/{}", t.app, t.env, t.target)
}

pub(super) fn selector(t: &TargetSpec) -> String {
    format!("{APP}={}", t.app)
}

pub(super) fn namespace_ref(n: &Names) -> Ref {
    Ref::new("v1", "Namespace", None, &n.base)
}

pub(super) fn service_ref(n: &Names, name: &str) -> Ref {
    Ref::new(SERVING, "Service", Some(&n.base), name)
}

pub(super) fn revision_ref(n: &Names, name: &str) -> Ref {
    Ref::new(SERVING, "Revision", Some(&n.base), name)
}

/// The image of a Knative Service.
pub(super) fn image(service: &Value) -> Option<&str> {
    service["spec"]["template"]["spec"]["containers"][0]["image"].as_str()
}

/// The address of a host at the gateway.
pub(super) fn url(host: &str, shared: &BTreeMap<String, String>) -> String {
    format!("http://{host}{}", shared.get("port").map(|p| format!(":{p}")).unwrap_or_default())
}

pub(super) fn encoded(data: &BTreeMap<String, String>) -> Map<String, Value> {
    data.iter().map(|(k, v)| (k.clone(), json!(STANDARD.encode(v)))).collect()
}

fn meta(t: &TargetSpec, namespace: Option<&str>, name: &str) -> Value {
    let mut m = json!({ "name": name, "labels": { APP: t.app } });
    if let Some(ns) = namespace {
        m["namespace"] = json!(ns);
    }
    m
}

pub(super) fn secret(t: &TargetSpec, namespace: &str, name: &str, data: &BTreeMap<String, String>) -> Value {
    json!({ "apiVersion": "v1", "kind": "Secret", "metadata": meta(t, Some(namespace), name), "data": encoded(data) })
}

pub(super) fn namespace(t: &TargetSpec, buckets: &BTreeMap<String, String>, locked: bool) -> Value {
    let mut o = json!({ "apiVersion": "v1", "kind": "Namespace", "metadata": meta(t, None, &Names::new(t).base) });
    let a = &mut o["metadata"]["annotations"];
    *a = json!({ OWNER: owner(t) });
    if !buckets.is_empty() {
        a[BUCKETS] = json!(json!(buckets).to_string());
    }
    if locked {
        a[LOCK] = json!("on");
    }
    a[POSTGRES] = json!(t.options.postgres.mark());
    o
}

pub(super) struct Inputs<'a> {
    pub(super) t: &'a TargetSpec,
    pub(super) m: &'a ManifestSpec,
    /// What `rondine cluster up` wrote down.
    pub(super) shared: &'a BTreeMap<String, String>,
    pub(super) live_buckets: BTreeMap<String, String>,
    pub(super) locked: bool,
    pub(super) own: &'a BTreeMap<String, String>,
    /// Of the PostgreSQL that the app uses.
    pub(super) ca: &'a str,
    /// The password of the dispatcher for the databases.
    pub(super) dispatcher: &'a str,
    /// The address of a database that somebody else looks after.
    pub(super) url: Option<&'a str>,
    /// The secret of the storage for files, if there is one.
    pub(super) files: Option<&'a BTreeMap<String, String>>,
    pub(super) image: &'a str,
    pub(super) pull: Option<&'a Value>,
}

#[derive(Default)]
pub(super) struct Objects {
    pub(super) namespace: Value,
    /// A PostgreSQL for this app alone.
    pub(super) postgres: Vec<Value>,
    /// The secret with what is made up, the user of the database, and the database.
    pub(super) database: Vec<Value>,
    /// What the pods need to start.
    pub(super) settings: Vec<Value>,
    pub(super) services: Vec<Value>,
    /// The right to a name, and then the name.
    pub(super) address: Vec<Value>,
    pub(super) url: Option<String>,
    /// The buckets that the app declares, and their names in the storage.
    pub(super) buckets: BTreeMap<String, String>,
    pub(super) own: BTreeMap<String, String>,
    /// What the dispatcher gets to know.
    pub(super) entry: Option<Entry>,
}

/// Whether the storage is the one in the cluster, where Rondine can make a user for each app.
pub(super) fn in_cluster(files: &BTreeMap<String, String>) -> bool {
    files.contains_key("jwt-write")
}

pub(super) fn wanted(i: &Inputs<'_>) -> Result<Objects> {
    let (t, n) = (i.t, Names::new(i.t));
    let base = n.base.as_str();
    let mut made = i.own.clone();
    if let Some(s) = &t.options.storage {
        let files = i.files.ok_or("there is no key for the storage")?;
        made.extend([("storage-endpoint".to_owned(), s.endpoint.clone()), ("storage-region".to_owned(), s.region.clone())]);
        made.extend(["access-key", "secret-key"].iter().filter_map(|k| Some((format!("storage-{k}"), files.get(*k)?.clone()))));
    }
    made.insert("username".into(), base.into());
    for k in ["password", own::KEY, own::FILES_ACCESS_KEY, own::FILES_SECRET_KEY] {
        if !made.contains_key(k) {
            made.insert(k.into(), random()?);
        }
    }

    let (mut cluster, mut pool, mut postgres) = (CLUSTER.to_owned(), POOL.to_owned(), Vec::new());
    if let AppPostgres::Dedicated(options) = &t.options.postgres {
        (cluster, pool) = n.postgres();
        postgres = database(&Postgres::dedicated(&cluster, &pool, options), &placement(i.shared, options.instances));
        postgres.iter_mut().for_each(|o| o["metadata"]["labels"][APP] = json!(t.app));
    }
    let address = i.url.map_or_else(|| format!("postgres://{base}:{}@{pool}.{NAMESPACE}.svc:5432/{base}", made["password"]), str::to_owned);
    let mut given = BTreeMap::from([
        (own::DATABASE.to_owned(), address),
        (own::DATABASE_CA.to_owned(), i.ca.to_owned()),
        (own::KEY.to_owned(), made[own::KEY].clone()),
    ]);
    let mut buckets = BTreeMap::new();
    if let Some(files) = i.files.filter(|_| !i.m.buckets.is_empty()) {
        let of = |k: &str| files.get(k).cloned().ok_or_else(|| format!("the secret of the storage for files has no `{k}`; run `rondine cluster up` again"));
        let endpoint = of("endpoint")?;
        buckets = i.m.buckets.iter().map(|b| (b.name.clone(), i.live_buckets.get(&b.name).cloned().unwrap_or_else(|| n.bucket(&b.name, &endpoint)))).collect();
        let (access, secret) = if in_cluster(files) { (made[own::FILES_ACCESS_KEY].clone(), made[own::FILES_SECRET_KEY].clone()) } else { (of("access-key")?, of("secret-key")?) };
        given.extend([(own::FILES_ENDPOINT.to_owned(), endpoint), (own::FILES_REGION.to_owned(), of("region")?), (own::FILES_ACCESS_KEY.to_owned(), access), (own::FILES_SECRET_KEY.to_owned(), secret)]);
        given.extend(files.get("public-endpoint").map(|e| (own::FILES_LINKS.to_owned(), e.clone())));
    }

    let of_cnpg = |kind: &str, mut spec: Value| {
        spec["name"] = json!(base);
        spec["cluster"] = json!({ "name": cluster });
        json!({ "apiVersion": "postgresql.cnpg.io/v1", "kind": kind, "metadata": meta(t, Some(NAMESPACE), base), "spec": spec })
    };
    let mut database = vec![
        secret(t, NAMESPACE, base, &made),
        of_cnpg("DatabaseRole", json!({ "login": true, "passwordSecret": { "name": base }, "databaseRoleReclaimPolicy": "delete" })),
        // keys sort by their bytes, as on the other targets
        of_cnpg("Database", json!({ "owner": base, "template": "template0", "localeCollate": "C", "localeCType": "C", "databaseReclaimPolicy": "delete" })),
    ];
    if cluster != CLUSTER {
        let mut role = dispatcher::role(&format!("{cluster}-{}", dispatcher::NAME), &cluster);
        role["metadata"]["labels"] = json!({ APP: t.app });
        database.insert(1, role);
    }
    if i.url.is_some() {
        // the user and the database are there
        database.truncate(1);
    }

    let work = pods(t, true);
    let limit = work.max_instances.unwrap_or(MAX_INSTANCES).saturating_mul(work.requests_per_instance.unwrap_or(WORK_REQUESTS)).min(AT_ONCE);
    let entry = Entry {
        // not through PgBouncer, which would keep a connection for each app. In a database of somebody else, it has to be the app's user
        database: i.url.map_or_else(|| format!("postgres://{ROLE}:{}@{cluster}-rw.{NAMESPACE}.svc:5432/{base}", i.dispatcher), str::to_owned),
        ca: Some(i.ca.to_owned()),
        key: waking(made[own::KEY].as_bytes()),
        work: format!("http://{WORK}.{base}.svc.cluster.local"),
        limit,
    };

    let mut account = json!({ "apiVersion": "v1", "kind": "ServiceAccount", "metadata": meta(t, Some(base), "app"), "automountServiceAccountToken": false });
    let mut settings = vec![secret(t, base, OWN, &given)];
    if let Some(pull) = i.pull {
        settings.push(json!({ "apiVersion": "v1", "kind": "Secret", "metadata": meta(t, Some(base), PULL), "type": pull["type"], "data": pull["data"] }));
        account["imagePullSecrets"] = json!([{ "name": PULL }]);
    }
    settings.push(account);

    let mark = hash6(&json!(given).to_string());
    let env = env(i, &buckets, base);
    let mut services = vec![service(i, base, WORK, &env, &mark), service(i, base, WEB, &env, &mark)];
    for (part, patch) in &t.options.patches {
        let service = services.iter_mut().find(|s| s["metadata"]["name"] == part.as_str()).ok_or_else(|| format!("an app has no part `{part}` to patch"))?;
        patched(part, service, patch)?;
    }
    let host = i.shared.get("domain").filter(|_| !t.private).map(|d| format!("{base}.{d}"));
    let address = host.iter().flat_map(|h| {
        [
            json!({ "apiVersion": CLAIM, "kind": "ClusterDomainClaim", "metadata": meta(t, None, h), "spec": { "namespace": base } }),
            json!({ "apiVersion": MAPPING, "kind": "DomainMapping", "metadata": meta(t, Some(base), h), "spec": { "ref": { "apiVersion": SERVING, "kind": "Service", "name": WEB } } }),
        ]
    });
    let mut all_buckets = i.live_buckets.clone();
    all_buckets.extend(buckets.clone());
    Ok(Objects {
        postgres,
        namespace: namespace(t, &all_buckets, t.lock_data.unwrap_or(i.locked)),
        database,
        settings,
        services,
        address: address.collect(),
        url: host.map(|h| url(&h, i.shared)),
        buckets,
        own: made,
        entry: Some(entry),
    })
}

fn env(i: &Inputs<'_>, buckets: &BTreeMap<String, String>, base: &str) -> BTreeMap<String, String> {
    let t = i.t;
    let mut env = BTreeMap::from([
        // also who wrote a document, when environments replicate
        (REGION_VAR.to_owned(), t.target.clone()),
        (TARGET_VAR.to_owned(), t.target.clone()),
        (SERVICE_URL_VAR.to_owned(), format!("http://{WEB}.{base}.svc.cluster.local")),
        (TELL_VAR.to_owned(), dispatcher::tell(base)),
    ]);
    let mut set = |k: &str, v: String| drop(env.insert(k.to_owned(), v));
    if t.leader {
        set(LEADER_VAR, "1".into());
    }
    if !buckets.is_empty() {
        set(BUCKETS_VAR, json!(buckets).to_string());
    }
    for v in &i.m.vars {
        if let Some(value) = t.vars.get(&v.name).or(v.default.as_ref()) {
            set(&v.name, value.clone());
        }
    }
    for name in rondine::log::SETTINGS {
        if let Some(value) = t.vars.get(name) {
            set(name, value.clone());
        }
    }
    if t.private {
        set(rondine::calls::PRIVATE_VAR, "1".into());
    }
    if let Some(a) = &t.assets {
        set(rondine::assets::ASSETS_VAR, a.id.clone());
    }
    if !t.allowed_origins.is_empty() {
        set(rondine::cors::ALLOWED_ORIGINS_VAR, t.allowed_origins.join(" "));
    }
    env
}

/// The options of `web`, or of `work`, which has those of `web` unless it has its own.
pub(super) fn pods(t: &TargetSpec, work: bool) -> Pods {
    let (c, all, own) = (&t.compute, t.options.pods.clone(), if work { t.options.work.clone() } else { Pods::default() });
    Pods {
        memory_mb: own.memory_mb.or(c.memory_mb),
        max_instances: own.max_instances.or(c.max_instances),
        requests_per_instance: own.requests_per_instance.or(c.requests_per_instance.filter(|_| !work)),
        cpu: own.cpu.or(all.cpu),
        cpu_limit: own.cpu_limit.or(all.cpu_limit),
        scale_to_zero_after: own.scale_to_zero_after.or(all.scale_to_zero_after),
        scale_down_delay: own.scale_down_delay.or(all.scale_down_delay),
        node_selector: if own.node_selector.is_empty() { all.node_selector } else { own.node_selector },
        tolerations: if own.tolerations.is_empty() { all.tolerations } else { own.tolerations },
    }
}

/// Where `rondine cluster up` has put the shared parts, for a PostgreSQL of this many instances.
pub(super) fn placement(shared: &BTreeMap<String, String>, instances: Option<u32>) -> Placement {
    let spread = match shared.get("spread").map(String::as_str) {
        Some("zones") => Spread::Zones,
        Some("nodes") => Spread::Nodes,
        _ => Spread::None,
    };
    let zones = shared.get("zones").map(|z| z.split(',').filter(|z| !z.is_empty()).map(str::to_owned).collect()).unwrap_or_default();
    Placement { spread, zones, pinned: shared.contains_key("pinned"), replicas: None, postgres: instances }
}

/// Patches a service. The variables and volumes that Rondine gives to the program stay.
fn patched(part: &str, service: &mut Value, fields: &Value) -> Result<()> {
    let owned = |s: &Value| {
        let (pod, container) = (&s["spec"]["template"]["spec"], &s["spec"]["template"]["spec"]["containers"][0]);
        let of = |list: &Value, ours: fn(&str) -> bool| list.as_array().into_iter().flatten().filter(|v| v["name"].as_str().is_some_and(ours)).cloned().collect::<Vec<_>>();
        let volume = |n: &str| n == OWN || n == SECRETS;
        [("env that begins with `RONDINE_`", of(&container["env"], |n| n.starts_with("RONDINE_"))), ("volumes of Rondine", of(&pod["volumes"], volume)), ("volumeMounts of Rondine", of(&container["volumeMounts"], volume))]
    };
    let before = owned(service);
    patch::apply(&format!("`{part}`"), service, fields, &OWN_FIELDS)?;
    match before.iter().zip(owned(service)).find(|(a, b)| a.1 != b.1) {
        Some((a, _)) => Err(format!("the patch of `{part}` can't change {}, because Rondine relies on it", a.0)),
        None => Ok(()),
    }
}

/// How long the last pod for work stays, in seconds.
pub(super) fn awake(t: &TargetSpec) -> u32 {
    pods(t, true).scale_to_zero_after.unwrap_or(AWAKE)
}

fn service(i: &Inputs<'_>, base: &str, name: &str, env: &BTreeMap<String, String>, mark: &str) -> Value {
    let (t, c) = (i.t, &i.t.compute);
    let work = name == WORK;
    let o = pods(t, work);
    let mut env: Vec<Value> = env.iter().map(|(k, v)| json!({ "name": k, "value": v })).collect();
    env.push(json!({ "name": ROLE_VAR, "value": name }));
    let scale = |k: &str| format!("autoscaling.knative.dev/{k}");
    let mut annotations = json!({ SETTINGS: mark });
    annotations[scale("max-scale")] = json!(o.max_instances.unwrap_or(MAX_INSTANCES).to_string());
    annotations[scale("scale-to-zero-pod-retention-period")] = json!(format!("{}s", o.scale_to_zero_after.unwrap_or(AWAKE)));
    if let Some(s) = o.scale_down_delay {
        annotations[scale("scale-down-delay")] = json!(format!("{s}s"));
    }
    let on = if work { 0 } else { c.always_on.unwrap_or(0) };
    if on > 0 {
        annotations[scale("min-scale")] = json!(on.to_string());
    }
    let memory = format!("{}Mi", o.memory_mb.unwrap_or(MEMORY_MB));
    let mut pod = json!({
        "serviceAccountName": "app",
        "automountServiceAccountToken": false,
        "enableServiceLinks": false,
        "timeoutSeconds": TIMEOUT_SECONDS,
        "containerConcurrency": o.requests_per_instance.unwrap_or(if work { WORK_REQUESTS } else { REQUESTS }),
        "containers": [{
            "image": i.image,
            "env": env,
            "resources": { "requests": { "cpu": cpu(o.cpu.unwrap_or(0.1)), "memory": memory }, "limits": { "memory": memory } },
            "securityContext": { "runAsNonRoot": true, "allowPrivilegeEscalation": false, "capabilities": { "drop": ["ALL"] }, "seccompProfile": { "type": "RuntimeDefault" } },
            "volumeMounts": [
                { "name": OWN, "mountPath": OWN_DIR, "readOnly": true },
                { "name": SECRETS, "mountPath": SECRETS_DIR, "readOnly": true },
            ],
        }],
        "volumes": [
            { "name": OWN, "secret": { "secretName": OWN } },
            // there is none until somebody sets one
            { "name": SECRETS, "secret": { "secretName": SECRETS, "optional": true } },
        ],
    });
    if let Some(cores) = o.cpu_limit {
        pod["containers"][0]["resources"]["limits"]["cpu"] = json!(cpu(cores));
    }
    if !o.node_selector.is_empty() {
        pod["nodeSelector"] = json!(o.node_selector);
    }
    let mut tolerations = o.tolerations.clone();
    let topology = match i.shared.get("spread").map(String::as_str) {
        Some("zones") => Some("topology.kubernetes.io/zone"),
        Some("nodes") => Some("kubernetes.io/hostname"),
        _ => None,
    };
    if let Some(key) = topology {
        // as even as there is room, because an app that runs in one place is better than one that waits
        pod["topologySpreadConstraints"] = json!([{ "maxSkew": 1, "topologyKey": key, "whenUnsatisfiable": "ScheduleAnyway", "labelSelector": { "matchLabels": { POD_OF: name } }, "matchLabelKeys": ["serving.knative.dev/revision"] }]);
        let gone = |key: &str| json!({ "key": key, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 30 });
        tolerations.extend([gone("node.kubernetes.io/not-ready"), gone("node.kubernetes.io/unreachable")]);
    }
    if !tolerations.is_empty() {
        pod["tolerations"] = json!(tolerations);
    }
    let mut meta = meta(t, Some(base), name);
    // `web` too: what makes it public is its name below the domain
    meta["labels"]["networking.knative.dev/visibility"] = json!("cluster-local");
    // never without one: Kubernetes deletes a list that nobody sets any more, and with it what Knative has written there, which it refuses
    meta["annotations"] = json!({ OWNER: owner(t) });
    json!({
        "apiVersion": SERVING, "kind": "Service", "metadata": meta,
        "spec": { "template": { "metadata": { "labels": { APP: t.app }, "annotations": annotations }, "spec": pod } },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(app: &str) -> TargetSpec {
        TargetSpec { app: app.into(), env: "prod".into(), target: "ik".into(), ..Default::default() }
    }

    fn manifest() -> ManifestSpec {
        ManifestSpec::from_json(&json!({ "app": "shop", "buckets": [{ "name": "photos" }], "vars": [{ "name": "A", "default": "1" }, { "name": "B", "default": null }] })).unwrap()
    }

    fn make(t: &TargetSpec, own: &BTreeMap<String, String>, more: &[(&str, &str)]) -> Objects {
        let texts = |l: &[(&str, &str)]| l.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect::<BTreeMap<_, _>>();
        let mut shared = texts(&[("domain", "apps.example.com"), ("spread", "zones")]);
        shared.extend(texts(more));
        let files = texts(&[("endpoint", "http://files"), ("region", "r"), ("access-key", "admin"), ("secret-key", "admin-secret"), ("jwt-write", "x")]);
        wanted(&Inputs { t, m: &manifest(), shared: &shared, live_buckets: texts(&[("old", "shop-old")]), locked: true, own, ca: "CA", dispatcher: "ask", files: Some(&files), image: "x/app@sha256:1", pull: None, url: None }).unwrap()
    }

    #[test]
    fn names_are_short_enough_and_stay_apart() {
        let base = |app: &str| Names::new(&target(app)).base;
        assert_eq!(base("shop"), "shop-prod-ik");
        let (a, b) = (base(&"a".repeat(60)), base(&format!("{}b", "a".repeat(59))));
        assert!(a.len() == 63 && b.len() <= 63 && a != b);
        let n = Names::new(&target(&"a".repeat(60)));
        assert!(n.bucket("photos", "e").len() <= 63 && n.bucket("photos", "e") != n.bucket("photos", "f"));
    }

    #[test]
    fn what_was_made_up_stays() {
        let t = target("shop");
        let first = make(&t, &BTreeMap::new(), &[]);
        let again = make(&t, &first.own, &[]);
        assert_eq!((&first.database, &first.settings, &first.services), (&again.database, &again.settings, &again.services));
        // the key of the whole storage is for Rondine only
        let given = first.settings[0].to_string();
        assert!(!given.contains(&STANDARD.encode("admin")) && !given.contains(&STANDARD.encode("admin-secret")));
        // nothing secret is anywhere else
        for o in first.services.iter().chain(&first.address).chain([&first.namespace]) {
            assert!(!o.to_string().contains(&first.own["password"]));
        }
        // a new password means new pods
        let mut other = first.own.clone();
        other.insert("password".into(), "new".into());
        assert_ne!(make(&t, &other, &[]).services, first.services);
    }

    #[test]
    fn web_and_work() {
        let mut t = target("shop");
        t.compute = rondine::compute::Compute { memory_mb: Some(1024), always_on: Some(2), ..Default::default() };
        t.vars.insert("B".into(), "2".into());
        let o = make(&t, &BTreeMap::new(), &[]);
        let [work, web] = &o.services[..] else { panic!("two services") };
        for s in [work, web] {
            assert_eq!(s["metadata"]["labels"]["networking.knative.dev/visibility"], "cluster-local");
            let pod = &s["spec"]["template"]["spec"];
            assert_eq!((&pod["containers"][0]["resources"]["limits"]["memory"], &pod["timeoutSeconds"]), (&json!("1024Mi"), &json!(900)));
            assert_eq!(pod["topologySpreadConstraints"][0]["labelSelector"]["matchLabels"][POD_OF], s["metadata"]["name"]);
            let env = pod["containers"][0]["env"].as_array().unwrap();
            let var = |k: &str| env.iter().find(|e| e["name"] == k).map(|e| e["value"].as_str().unwrap());
            assert_eq!((var("A"), var("B"), var(ROLE_VAR)), (Some("1"), Some("2"), s["metadata"]["name"].as_str()));
            assert!(var(BUCKETS_VAR).unwrap().contains("photos") && !var(BUCKETS_VAR).unwrap().contains("old"));
        }
        let min = |s: &Value| s["spec"]["template"]["metadata"]["annotations"]["autoscaling.knative.dev/min-scale"].clone();
        assert_eq!((min(work), min(web)), (Value::Null, json!("2")));
        assert_eq!(o.url.as_deref(), Some("http://shop-prod-ik.apps.example.com"));
        assert_eq!(make(&t, &o.own, &[("domain", "localhost"), ("port", "8080")]).url.as_deref(), Some("http://shop-prod-ik.localhost:8080"));
        t.private = true;
        let o = make(&t, &o.own, &[]);
        assert!(o.url.is_none() && o.address.is_empty());
    }

    #[test]
    fn the_namespace_remembers() {
        let mut t = target("shop");
        let notes = |t: &TargetSpec| make(t, &BTreeMap::new(), &[]).namespace["metadata"]["annotations"].clone();
        let a = notes(&t);
        assert_eq!((&a[OWNER], &a[LOCK]), (&json!("shop/prod/ik"), &json!("on")));
        let buckets: BTreeMap<String, String> = serde_json::from_str(a[BUCKETS].as_str().unwrap()).unwrap();
        assert!(buckets["old"] == "shop-old" && buckets["photos"].starts_with("shop-prod-ik-photos-"));
        t.lock_data = Some(false);
        assert!(notes(&t)[LOCK].is_null());
    }
}
