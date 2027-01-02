//! A storage for files inside the cluster, for places that have none: SeaweedFS, with its list of files in the shared PostgreSQL.
//!
//! Each pod does everything: it keeps files, answers S3 and takes part in choosing the leader. With three of them, every file is on two,
//! in different zones or on different nodes. The leader runs [`repair`] every minute.

use super::api::{Api, Ref};
use super::parts::{self, FILES, POOL};
use super::placement::{Node, Placement};
use super::postgres::{misplaced, Instance};
use super::{ClusterSpec, Result, StorageSpec, FILES_SECRET, NAMESPACE};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

pub(super) const IMAGE: &str = "docker.io/chrislusf/seaweedfs:4.60";
const DISK_GB: u32 = 50;
pub(super) const PORT: u16 = 8333;
const REGION: &str = "us-east-1";
const SERVICE_OF_PODS: &str = "files-pods";
const MASTER: u16 = 9333;
const ACCESS_KEY: &str = "RONDINE_STORAGE_ACCESS_KEY";
const SECRET_KEY: &str = "RONDINE_STORAGE_SECRET_KEY";

pub(super) fn sts() -> Ref {
    Ref::new("apps/v1", "StatefulSet", Some(NAMESPACE), FILES)
}

/// How often every file is there.
fn pods(p: &Placement) -> u32 {
    p.spread_over()
}

/// In the words of SeaweedFS: one more copy in another rack. Each pod says that it is a rack of its own.
fn replication(pods: u32) -> &'static str {
    if pods > 1 { "010" } else { "000" }
}

fn disk_gb(spec: &ClusterSpec) -> u32 {
    match &spec.storage {
        Some(StorageSpec::InCluster { disk_gb: Some(gb), .. }) => *gb,
        _ if spec.local => 2,
        _ => DISK_GB,
    }
}

/// The disks of all pods together, in GB.
pub(super) fn disks_gb(spec: &ClusterSpec, p: &Placement) -> u32 {
    if matches!(spec.storage, Some(StorageSpec::InCluster { .. })) { pods(p) * disk_gb(spec) } else { 0 }
}

fn class(spec: &ClusterSpec) -> Option<&str> {
    match &spec.storage {
        Some(StorageSpec::InCluster { storage_class, .. }) => storage_class.as_deref(),
        _ => None,
    }
}

/// Where browsers reach the files.
pub(super) fn public(spec: &ClusterSpec) -> Option<String> {
    let port = if spec.local && spec.domain.as_deref() == Some(super::local::DOMAIN) { format!(":{}", super::local::PORT) } else { String::new() };
    let scheme = if spec.certificate.is_some() { "https" } else { "http" };
    spec.domain.as_ref().map(|d| format!("{scheme}://{FILES}.{d}{port}"))
}

/// What the cluster has already, and keeps.
pub(super) struct Live {
    /// Passwords, keys and the certificate. They are made once.
    keys: BTreeMap<String, String>,
    /// The size of the disks in the StatefulSet, which can't be changed there.
    template_gb: Option<u32>,
    pub(super) pods: u32,
    pub(super) disks: Vec<Disk>,
    /// Which gateway of Knative is used.
    pub(super) gateway: String,
}

pub(super) struct Disk {
    pub(super) of: Instance,
    claim: String,
    gb: u32,
    class: Option<String>,
}

fn gb(v: &Value) -> Option<u32> {
    v.as_str()?.strip_suffix("Gi")?.parse().ok()
}

pub(super) fn random() -> Result<String> {
    let mut b = [0u8; 20];
    getrandom::getrandom(&mut b).map_err(|e| e.to_string())?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

/// Everything secret. What is missing in `have` is made.
fn keys(mut have: BTreeMap<String, String>) -> Result<BTreeMap<String, String>> {
    if !have.contains_key("jwt-write") {
        // those of a storage somewhere else
        have.clear();
    }
    for k in ["password", "access-key", "secret-key", "jwt-write", "jwt-read", "jwt-filer-write", "jwt-filer-read"] {
        if !have.contains_key(k) {
            have.insert(k.into(), random()?);
        }
    }
    if !have.contains_key("tls.crt") || !have.contains_key("tls.key") {
        // the pods only trust each other, so one certificate is enough, and it is its own authority. It doesn't expire
        let made = rcgen::generate_simple_self_signed(vec![format!("*.{SERVICE_OF_PODS}.{NAMESPACE}.svc.cluster.local")]).map_err(|e| format!("a certificate: {e}"))?;
        have.insert("tls.crt".into(), made.cert.pem());
        have.insert("tls.key".into(), made.signing_key.serialize_pem());
    }
    Ok(have)
}

fn secret(data: &BTreeMap<String, String>) -> Value {
    let data: Map<String, Value> = data.iter().map(|(k, v)| (k.clone(), json!(STANDARD.encode(v)))).collect();
    json!({ "apiVersion": "v1", "kind": "Secret", "metadata": { "name": FILES_SECRET, "namespace": NAMESPACE }, "data": data })
}

pub(super) async fn look(api: &Api, secret: BTreeMap<String, String>, gateway: String) -> Result<Live> {
    let of = format!("app={FILES}");
    let sts = sts();
    let (found, claims, pods) = tokio::try_join!(api.get(&sts), api.list("v1", "PersistentVolumeClaim", Some(NAMESPACE), &of), api.list("v1", "Pod", Some(NAMESPACE), &of))?;
    let text = |v: &Value| v.as_str().map(str::to_owned);
    let disks = claims.iter().filter(|d| d["metadata"]["deletionTimestamp"].is_null()).filter_map(|d| {
        let claim = text(&d["metadata"]["name"])?;
        let name = claim.strip_prefix("data-")?.to_owned();
        let pod = pods.iter().find(|p| p["metadata"]["name"] == name.as_str());
        // where the disk is, also while its pod finds no place
        let node = text(&d["metadata"]["annotations"]["volume.kubernetes.io/selected-node"]).or_else(|| pod.and_then(|p| text(&p["spec"]["nodeName"])));
        let of = Instance { name, disk: text(&d["metadata"]["uid"])?, node, primary: false };
        Some(Disk { of, claim, gb: gb(&d["spec"]["resources"]["requests"]["storage"]).unwrap_or(0), class: text(&d["spec"]["storageClassName"]) })
    });
    let found = found.unwrap_or_default();
    Ok(Live {
        disks: disks.collect(),
        keys: secret,
        template_gb: gb(&found["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]["requests"]["storage"]),
        pods: found["spec"]["replicas"].as_u64().unwrap_or(0) as u32,
        gateway,
    })
}

impl Live {
    /// The pods that have to move. A disk can't go along, so what was on it is copied anew.
    pub(super) fn moves(&self, nodes: &[Node], p: &Placement) -> Vec<(Instance, String)> {
        misplaced(&self.disks.iter().map(|d| d.of.clone()).collect::<Vec<_>>(), nodes, p)
    }

    /// Why this can't be changed as it is described.
    pub(super) fn check(&self, spec: &ClusterSpec, nodes: &[Node], p: &Placement) -> Result<()> {
        if let Some((i, why)) = self.moves(nodes, p).first().filter(|_| self.pods == 1) {
            return Err(format!("the only copy of the files can't move ({}: {why}). Keep its zone until there are three copies", i.name));
        }
        let (have, wanted) = (self.disks.iter().map(|d| d.gb).max().unwrap_or(0), disk_gb(spec));
        if have > wanted {
            return Err(format!("the disks for files have {have} GB, and can't get smaller; set `in_cluster().disk_gb({have})`"));
        }
        if class(spec).is_some_and(|c| self.disks.iter().any(|d| d.class.as_deref() != Some(c))) {
            return Err("the storage class for files can't be changed while there are disks".into());
        }
        Ok(())
    }

    /// Disks that are smaller than described.
    pub(super) fn small<'a>(&'a self, spec: &ClusterSpec) -> impl Iterator<Item = (&'a str, u32, u32)> {
        let wanted = disk_gb(spec);
        self.disks.iter().filter(move |d| d.gb < wanted).map(move |d| (d.claim.as_str(), d.gb, wanted))
    }
}

/// What the leader does every minute. SeaweedFS doesn't repair anything unless it is told to.
fn repair(pods: u32) -> String {
    [
        "lock",
        // after the cluster has grown, for the files from before
        &format!("volume.configure.replication -replication={}", replication(pods)),
        "volume.fix.replication -apply",
        "volume.deleteEmpty -quietFor=24h -apply",
        // `rondine::limits::UPLOAD_TTL`
        "s3.clean.uploads -timeAgo=168h",
        // a confirmed file is on the disk, not only in memory
        "fs.configure -locationPrefix=/buckets/ -fsync -apply",
        "unlock",
    ]
    .join("\n")
}

/// A storage somewhere else: only how to reach it. The keys come from the environment, and stay in the cluster.
pub(super) fn outside(endpoint: &str, region: &str, saved: &BTreeMap<String, String>) -> Result<Vec<Value>> {
    Ok(vec![secret(&key_for(endpoint, region, saved)?)])
}

/// The address of a storage with its key, from the environment or as it was saved.
pub(super) fn key_for(endpoint: &str, region: &str, saved: &BTreeMap<String, String>) -> Result<BTreeMap<String, String>> {
    let var = |n: &str| std::env::var(n).ok().filter(|v| !v.is_empty());
    let key = match (var(ACCESS_KEY), var(SECRET_KEY)) {
        (Some(a), Some(s)) => (a, s),
        (None, None) => match (saved.get("access-key"), saved.get("secret-key")) {
            (Some(a), Some(s)) if saved.get("endpoint").map(String::as_str) == Some(endpoint) => (a.clone(), s.clone()),
            _ => return Err(format!("set {ACCESS_KEY} and {SECRET_KEY} to a key for {endpoint}; the cluster keeps it")),
        },
        _ => return Err(format!("{ACCESS_KEY} and {SECRET_KEY} belong together; only one of them is set")),
    };
    let data = [("endpoint", endpoint), ("region", region), ("access-key", &key.0), ("secret-key", &key.1)];
    Ok(data.into_iter().map(|(k, v)| (k.to_owned(), v.to_owned())).collect())
}

fn pod_host(n: u32) -> String {
    format!("{FILES}-{n}.{SERVICE_OF_PODS}.{NAMESPACE}.svc.cluster.local")
}

fn masters(pods: u32) -> String {
    (0..pods).map(|n| format!("{}:{MASTER}", pod_host(n))).collect::<Vec<_>>().join(",")
}

/// Everything for the storage, in the order to apply it.
pub(super) fn objects(spec: &ClusterSpec, p: &Placement, live: &Live) -> Result<Vec<Value>> {
    let pods = pods(p);
    let selector = json!({ "matchLabels": { "app": FILES } });
    let meta = |name: &str| json!({ "name": name, "namespace": NAMESPACE });
    let mut data = keys(live.keys.clone())?;
    let admin = json!({ "identities": [{ "name": "rondine", "credentials": [{ "accessKey": data["access-key"], "secretKey": data["secret-key"] }], "actions": ["Admin", "Read", "Write", "List", "Tagging"] }] });
    data.insert("s3.json".into(), admin.to_string());
    data.insert("username".into(), FILES.into());
    data.insert("endpoint".into(), format!("http://{FILES}.{NAMESPACE}.svc.cluster.local:{PORT}"));
    data.insert("region".into(), REGION.into());
    match public(spec) {
        Some(url) => drop(data.insert("public-endpoint".into(), url)),
        None => drop(data.remove("public-endpoint")),
    }

    let value = |name: &str, v: String| json!({ "name": name, "value": v });
    let hidden = |name: &str, key: &str| json!({ "name": name, "valueFrom": { "secretKeyRef": { "name": FILES_SECRET, "key": key } } });
    let mut env = vec![
        json!({ "name": "POD", "valueFrom": { "fieldRef": { "fieldPath": "metadata.name" } } }),
        // otherwise Go takes what the whole node has
        value("GOMEMLIMIT", "1200MiB".into()),
        value("WEED_LEVELDB2_ENABLED", "false".into()),
        value("WEED_POSTGRES2_ENABLED", "true".into()),
        value("WEED_POSTGRES2_HOSTNAME", format!("{POOL}.{NAMESPACE}.svc")),
        value("WEED_POSTGRES2_USERNAME", FILES.into()),
        value("WEED_POSTGRES2_DATABASE", FILES.into()),
        value("WEED_POSTGRES2_SSLMODE", "verify-full".into()),
        value("WEED_POSTGRES2_SSLROOTCERT", "/etc/postgres/ca.crt".into()),
        value("WEED_POSTGRES2_PGBOUNCER_COMPATIBLE", "true".into()),
        value("WEED_POSTGRES2_CONNECTION_MAX_OPEN", "20".into()),
        value("WEED_POSTGRES2_CONNECTION_MAX_IDLE", "5".into()),
        hidden("WEED_POSTGRES2_PASSWORD", "password"),
        // without these, any pod of the cluster could read and change files past S3
        value("WEED_GRPC_CA", "/etc/files/tls.crt".into()),
        hidden("WEED_JWT_SIGNING_KEY", "jwt-write"),
        hidden("WEED_JWT_SIGNING_READ_KEY", "jwt-read"),
        hidden("WEED_JWT_FILER_SIGNING_KEY", "jwt-filer-write"),
        hidden("WEED_JWT_FILER_SIGNING_READ_KEY", "jwt-filer-read"),
        value("WEED_MASTER_MAINTENANCE_SCRIPTS", repair(pods)),
        value("WEED_MASTER_MAINTENANCE_SLEEP_MINUTES", "1".into()),
        // a bucket takes this many of the pieces that a disk is divided into, each time it needs one
        value("WEED_MASTER_VOLUME_GROWTH_COPY_1", "1".into()),
        value("WEED_MASTER_VOLUME_GROWTH_COPY_2", "1".into()),
    ];
    for who in ["VOLUME", "MASTER", "FILER", "S3", "CLIENT"] {
        env.push(value(&format!("WEED_GRPC_{who}_CERT"), "/etc/files/tls.crt".into()));
        env.push(value(&format!("WEED_GRPC_{who}_KEY"), "/etc/files/tls.key".into()));
    }
    // a bucket has at least one piece, so there must be many; but each is a file that stays open
    let piece = (disk_gb(spec) * 1024 / 200).clamp(64, 8192);
    let args = [
        "-logtostderr=true".to_owned(),
        "server".into(),
        format!("-ip=$(POD).{SERVICE_OF_PODS}.{NAMESPACE}.svc.cluster.local"),
        "-ip.bind=0.0.0.0".into(),
        "-dir=/data".into(),
        "-dataCenter=cluster".into(),
        "-rack=$(POD)".into(),
        format!("-master.peers={}", masters(pods)),
        format!("-master.defaultReplication={}", replication(pods)),
        format!("-master.volumeSizeLimitMB={piece}"),
        "-master.electionTimeout=2s".into(),
        // it would report to the makers of SeaweedFS
        "-master.telemetry=false".into(),
        "-volume.max=0".into(),
        // the one of the master gives out keys to everybody
        "-disableHttp".into(),
        "-filer".into(),
        "-s3".into(),
        "-s3.config=/etc/files/s3.json".into(),
        "-s3.port.iceberg=0".into(),
        "-s3.port.lance=0".into(),
    ];
    let files = |name: &str, keys: &[&str]| json!({ "secretName": name, "items": keys.iter().map(|k| json!({ "key": k, "path": k })).collect::<Vec<_>>() });
    let mut pod = json!({
        "enableServiceLinks": false,
        "automountServiceAccountToken": false,
        "securityContext": { "runAsNonRoot": true, "runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000, "fsGroupChangePolicy": "OnRootMismatch", "seccompProfile": { "type": "RuntimeDefault" } },
        "containers": [{
            "name": "seaweedfs",
            "image": IMAGE,
            "command": ["/usr/bin/weed"],
            "args": args,
            "env": env,
            "ports": [{ "name": "s3", "containerPort": PORT }],
            "readinessProbe": { "httpGet": { "path": "/healthz", "port": PORT }, "periodSeconds": 3, "failureThreshold": 2 },
            "resources": { "requests": { "cpu": "100m", "memory": "256Mi" }, "limits": { "memory": "1536Mi" } },
            "securityContext": { "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": { "drop": ["ALL"] } },
            "volumeMounts": [
                { "name": "data", "mountPath": "/data" },
                { "name": "tmp", "mountPath": "/tmp" },
                { "name": "files", "mountPath": "/etc/files", "readOnly": true },
                { "name": "postgres", "mountPath": "/etc/postgres", "readOnly": true },
            ],
        }],
        "volumes": [
            { "name": "tmp", "emptyDir": {} },
            { "name": "files", "secret": files(FILES_SECRET, &["s3.json", "tls.crt", "tls.key"]) },
            { "name": "postgres", "secret": files("postgres-ca", &["ca.crt"]) },
        ],
    });
    parts::spread(&mut pod, &selector, p);
    let mut claim = json!({ "accessModes": ["ReadWriteOnce"], "resources": { "requests": { "storage": format!("{}Gi", live.template_gb.unwrap_or_else(|| disk_gb(spec))) } } });
    if let Some(class) = class(spec) {
        claim["storageClassName"] = json!(class);
    }

    let database = |kind: &str, more: Value| {
        let mut o = json!({ "apiVersion": "postgresql.cnpg.io/v1", "kind": kind, "metadata": meta(FILES), "spec": more });
        o["spec"]["name"] = json!(FILES);
        o["spec"]["cluster"] = json!({ "name": parts::CLUSTER });
        o
    };
    let mut all = vec![
        secret(&data),
        database("DatabaseRole", json!({ "login": true, "passwordSecret": { "name": FILES_SECRET }, "databaseRoleReclaimPolicy": "delete" })),
        database("Database", json!({ "owner": FILES, "databaseReclaimPolicy": "delete" })),
        json!({
            "apiVersion": "v1", "kind": "Service", "metadata": meta(SERVICE_OF_PODS),
            // they have to find each other before any of them is ready
            "spec": { "clusterIP": "None", "publishNotReadyAddresses": true, "selector": selector["matchLabels"], "ports": [{ "name": "master", "port": MASTER }] },
        }),
        json!({ "apiVersion": "v1", "kind": "Service", "metadata": meta(FILES), "spec": { "selector": selector["matchLabels"], "ports": [{ "name": "http", "port": PORT }] } }),
        json!({
            "apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": meta(FILES),
            "spec": {
                "serviceName": SERVICE_OF_PODS,
                "replicas": pods,
                // the first one is only ready when it has found another one
                "podManagementPolicy": "Parallel",
                "persistentVolumeClaimRetentionPolicy": { "whenDeleted": "Delete", "whenScaled": "Retain" },
                "selector": selector,
                "template": { "metadata": { "labels": selector["matchLabels"] }, "spec": pod },
                "volumeClaimTemplates": [{ "apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": { "name": "data", "labels": selector["matchLabels"] }, "spec": claim }],
            },
        }),
    ];
    if pods > 1 {
        all.push(parts::budget("files-pdb", NAMESPACE, &selector));
    }
    if let Some(d) = &spec.domain {
        // not a DomainMapping: that one changes the host name, which is part of the signature of a link
        all.push(json!({
            "apiVersion": "networking.internal.knative.dev/v1alpha1", "kind": "Ingress",
            "metadata": { "name": FILES, "namespace": NAMESPACE, "annotations": { "networking.knative.dev/ingress.class": live.gateway } },
            "spec": {
                "httpOption": if spec.certificate.is_some() { "Redirected" } else { "Enabled" },
                "rules": [{
                    "hosts": [format!("{FILES}.{d}")],
                    "visibility": "ExternalIP",
                    "http": { "paths": [{ "splits": [{ "percent": 100, "serviceNamespace": NAMESPACE, "serviceName": FILES, "servicePort": PORT }] }] },
                }],
            },
        }));
    }
    Ok(all)
}

/// Runs commands of SeaweedFS's own shell in one of the pods.
pub(super) async fn shell(api: &Api, commands: &str) -> Result<String> {
    shell_with(api, "", commands).await
}

/// The same with a file, whose name takes the place of `{file}`.
pub(super) async fn shell_with(api: &Api, file: &str, commands: &str) -> Result<String> {
    let pods = api.list("v1", "Pod", Some(NAMESPACE), &format!("app={FILES}")).await?;
    let pod = pods.iter().find(|p| ready(p)).and_then(|p| p["metadata"]["name"].as_str()).ok_or("no pod of the storage for files is ready")?;
    let count = api.get(&sts()).await?.and_then(|s| s["spec"]["replicas"].as_u64()).unwrap_or(1) as u32;
    let commands = commands.replace("{file}", "'\"$F\"'").replace('\n', "' '");
    let script = format!("F=/tmp/$$; printf '%s' '{file}' > $F; printf '%s\\n' '{commands}' | /usr/bin/weed shell -master={}; E=$?; rm $F; exit $E", masters(count));
    api.exec(NAMESPACE, pod, &script).await
}

pub(super) fn ready(pod: &Value) -> bool {
    let on = |c: &Value| c["type"] == "Ready" && c["status"] == "True";
    pod["metadata"]["deletionTimestamp"].is_null() && pod["status"]["conditions"].as_array().into_iter().flatten().any(on)
}

/// The buckets, if there is a storage in the cluster.
pub(super) async fn buckets(api: &Api) -> Result<Vec<String>> {
    if api.get(&sts()).await?.is_none() {
        return Ok(Vec::new());
    }
    Ok(listed(&shell(api, "s3.bucket.list").await.map_err(|e| format!("cannot ask the storage in the cluster for its buckets: {e}"))?))
}

/// A line has the name after two spaces, and then a tab.
fn listed(out: &str) -> Vec<String> {
    out.lines().filter_map(|l| l.strip_prefix("  ")?.split_once('\t').map(|(name, _)| name.trim().to_owned())).collect()
}

/// What the store says about files with too few copies, or with copies in the same place.
fn short(out: &str) -> usize {
    out.lines().filter(|l| l.contains("replicated") || l.contains("well placed")).count()
}

/// Waits until every file is there as often as it should be.
async fn complete(api: &Api, pods: u32, log: fn(String)) -> Result<()> {
    api.wait("the copies of the files", 6 * 3600, log, || async {
        // what the repair does too, but it may not have begun yet
        shell(api, &format!("lock\nvolume.configure.replication -replication={}\nunlock", replication(pods))).await?;
        let n = short(&shell(api, "volume.fix.replication").await?);
        Ok((n > 0).then(|| format!("{n} parts of the storage are being copied")))
    })
    .await
}

async fn applied(api: &Api, o: &Value, log: fn(String)) -> Result<()> {
    let r = Ref::of(o);
    api.wait(&format!("the {} of the files", if r.kind == "Database" { "database" } else { "database user" }), 300, log, || async {
        let live = api.get(&r).await?.unwrap_or_default();
        let done = live["status"]["applied"] == true && live["status"]["observedGeneration"] == live["metadata"]["generation"];
        Ok((!done).then(|| live["status"]["message"].as_str().unwrap_or("CloudNativePG hasn't made it yet").to_owned()))
    })
    .await
}

/// Applies the objects, and brings each pod to where it belongs, one after the other.
pub(super) async fn apply(api: &Api, all: &[&Value], spec: &ClusterSpec, live: &Live, nodes: &[Node], p: &Placement, log: fn(String)) -> Result<()> {
    for (claim, _, wanted) in live.small(spec) {
        log(format!("{claim} gets {wanted} GB"));
        let patch = json!({ "spec": { "resources": { "requests": { "storage": format!("{wanted}Gi") } } } });
        api.patch(&Ref::new("v1", "PersistentVolumeClaim", Some(NAMESPACE), claim), &patch).await?;
    }
    for o in all {
        api.apply(o).await?;
        if o["apiVersion"] == "postgresql.cnpg.io/v1" {
            applied(api, o, log).await?;
        }
    }
    let count = pods(p);
    let moves = live.moves(nodes, p);
    for (i, why) in &moves {
        // the update goes from the last pod to the first, and stops at one that finds no place any more
        api.wait(&format!("the pods beside {}", i.name), 600, log, || async {
            let (s, pods) = (api.get(&sts()).await?.unwrap_or_default(), api.list("v1", "Pod", Some(NAMESPACE), &format!("app={FILES}")).await?);
            if s["status"]["observedGeneration"] != s["metadata"]["generation"] {
                return Ok(Some("Kubernetes hasn't seen the change yet".to_owned()));
            }
            let fine = |p: &&Value| {
                let name = p["metadata"]["name"].as_str().unwrap_or_default();
                let new = p["metadata"]["labels"]["controller-revision-hash"] == s["status"]["updateRevision"];
                name != i.name && ready(p) && (new || name < i.name.as_str())
            };
            let n = pods.iter().filter(fine).count() as u32;
            Ok((n + 1 < count).then(|| format!("{n} of {} ready", count - 1)))
        })
        .await?;
        complete(api, count, log).await?;
        log(format!("a new disk for {} ({why})", i.name));
        api.delete(&Ref::new("v1", "PersistentVolumeClaim", Some(NAMESPACE), &format!("data-{}", i.name))).await?;
        api.delete(&Ref::new("v1", "Pod", Some(NAMESPACE), &i.name)).await?;
        api.wait(&i.name, 600, log, || async {
            let claim = api.get(&Ref::new("v1", "PersistentVolumeClaim", Some(NAMESPACE), &format!("data-{}", i.name))).await?;
            let pod = api.get(&Ref::new("v1", "Pod", Some(NAMESPACE), &i.name)).await?;
            let new = claim.is_some_and(|c| c["metadata"]["uid"] != i.disk.as_str());
            Ok((!new || !pod.as_ref().is_some_and(ready)).then(|| "not ready at its new place yet".to_owned()))
        })
        .await?;
    }
    api.wait(FILES, 600, log, || async {
        let s = api.get(&sts()).await?.unwrap_or_default();
        let (st, n) = (&s["status"], |v: &Value| v.as_u64().unwrap_or(0));
        let seen = st["observedGeneration"] == s["metadata"]["generation"];
        let done = [&st["replicas"], &st["updatedReplicas"], &st["availableReplicas"]].iter().all(|v| n(v) == u64::from(count));
        let why = api.trouble(NAMESPACE, &format!("app={FILES}")).await?;
        Ok((!seen || !done).then(|| format!("{} of {count} ready{why}", n(&st["availableReplicas"]).min(n(&st["updatedReplicas"])))))
    })
    .await?;
    if !moves.is_empty() || (1..count).contains(&live.pods) {
        complete(api, count, log).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::Spread;
    use super::*;

    fn nodes(zones: &[&str]) -> Vec<Node> {
        zones.iter().enumerate().map(|(i, z)| Node { name: format!("n{i}"), zone: Some((*z).to_owned()) }).collect()
    }

    fn live(pods: u32, gb: u32) -> Live {
        let disk = |n: u32| Disk { of: Instance { name: format!("files-{n}"), disk: String::new(), node: Some(format!("n{n}")), primary: false }, claim: format!("data-files-{n}"), gb, class: Some("standard".into()) };
        Live { keys: BTreeMap::new(), template_gb: (pods > 0).then_some(gb), pods, disks: (0..pods).map(disk).collect(), gateway: "kourier".into() }
    }

    fn spec(disk_gb: Option<u32>, class: Option<&str>) -> ClusterSpec {
        ClusterSpec { storage: Some(StorageSpec::InCluster { disk_gb, storage_class: class.map(str::to_owned) }), domain: Some("apps.example.com".into()), ..Default::default() }
    }

    fn of<'a>(all: &'a [Value], kind: &str) -> &'a Value {
        all.iter().find(|o| o["kind"] == kind).unwrap_or_else(|| panic!("no {kind}"))
    }

    #[test]
    fn two_copies_of_each_file_or_one() {
        let three = Placement::new(&nodes(&["a", "b", "c"]), None).unwrap();
        let all = objects(&spec(None, None), &three, &live(0, 0)).unwrap();
        let s = &of(&all, "StatefulSet")["spec"];
        let text = s["template"].to_string();
        assert!(s["replicas"] == 3 && text.contains("-master.defaultReplication=010") && text.contains("-replication=010"));
        assert_eq!(s["template"]["spec"]["topologySpreadConstraints"][0]["topologyKey"], "topology.kubernetes.io/zone");
        assert!(text.contains(&format!("-master.peers={}", masters(3))) && masters(3).split(',').count() == 3);
        assert!(all.iter().any(|o| o["kind"] == "PodDisruptionBudget"));
        assert_eq!(of(&all, "Ingress")["spec"]["rules"][0]["hosts"][0], "files.apps.example.com");

        let one = Placement::new(&nodes(&["a"]), None).unwrap();
        let all = objects(&ClusterSpec { domain: None, ..spec(Some(10), Some("fast")) }, &one, &live(0, 0)).unwrap();
        let s = &of(&all, "StatefulSet")["spec"];
        assert!(s["replicas"] == 1 && s["template"].to_string().contains("-master.defaultReplication=000"));
        assert_eq!(s["volumeClaimTemplates"][0]["spec"]["storageClassName"], "fast");
        assert!(!all.iter().any(|o| o["kind"] == "PodDisruptionBudget" || o["kind"] == "Ingress"));
        assert!(of(&all, "Secret")["data"]["public-endpoint"].is_null());
    }

    #[test]
    fn what_is_secret_is_made_once() {
        let p = Placement::new(&nodes(&["a"]), None).unwrap();
        let first = objects(&spec(None, None), &p, &live(0, 0)).unwrap();
        let data = of(&first, "Secret")["data"].as_object().unwrap();
        let saved: BTreeMap<String, String> = data.iter().map(|(k, v)| (k.clone(), String::from_utf8(STANDARD.decode(v.as_str().unwrap()).unwrap()).unwrap())).collect();
        assert!(saved["tls.key"].contains("PRIVATE KEY") && saved["password"].len() == 40 && saved["password"] != saved["secret-key"]);
        // nothing of it is anywhere else
        for o in first.iter().filter(|o| o["kind"] != "Secret") {
            assert!(!["password", "secret-key", "jwt-write", "jwt-read", "jwt-filer-write", "jwt-filer-read"].iter().any(|k| o.to_string().contains(&saved[*k])));
        }
        let again = objects(&spec(None, None), &p, &Live { keys: saved, ..live(1, DISK_GB) }).unwrap();
        assert_eq!(first, again);
    }

    #[test]
    fn a_disk_gets_larger_but_not_smaller() {
        let (n, l) = (nodes(&["a", "b", "c"]), live(3, 50));
        let p = Placement::new(&n, None).unwrap();
        assert!(l.check(&spec(None, None), &n, &p).is_ok() && l.small(&spec(None, None)).next().is_none());
        assert!(l.check(&spec(Some(20), None), &n, &p).unwrap_err().contains("in_cluster().disk_gb(50)"));
        assert!(l.check(&spec(None, Some("fast")), &n, &p).unwrap_err().contains("storage class"));
        assert!(l.check(&spec(None, Some("standard")), &n, &p).is_ok());
        let bigger = spec(Some(80), None);
        assert_eq!(l.small(&bigger).map(|(_, a, b)| (a, b)).collect::<Vec<_>>(), [(50, 80); 3]);
        // Kubernetes refuses another size in the StatefulSet
        let all = objects(&bigger, &p, &l).unwrap();
        assert_eq!(of(&all, "StatefulSet")["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]["requests"]["storage"], "50Gi");
    }

    #[test]
    fn the_only_copy_never_moves() {
        let n = nodes(&["a", "b"]);
        let p = Placement::new(&n, Some(&["b".to_owned()])).unwrap();
        assert_eq!(p.spread, Spread::None);
        assert!(live(1, 50).check(&spec(None, None), &n, &p).unwrap_err().contains("only copy"));
    }

    #[test]
    fn what_the_shell_says() {
        assert_eq!(listed("  load\tsize:5017360612\tlogical:5016458278\tchunk:5265\towner:\"rondine\"\n  b\tsize:0\n"), ["load", "b"]);
        assert!(listed("").is_empty());
        assert_eq!(short("Running in simulation mode. Use \"-apply\" option to apply the changes.\n"), 0);
        assert_eq!(short("volume 3 replication 010, but under replicated +1\nvolume 4 replication 010 is not well placed [x], adding\n"), 2);
    }
}
