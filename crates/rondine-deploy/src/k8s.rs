//! Kubernetes clusters, and what the apps on them share.
//!
//! A cluster has a deploy crate of its own, without an app:
//!
//! ```ignore
//! use rondine_deploy::k8s;
//!
//! fn main() {
//!     rondine_deploy::run_clusters([
//!         k8s::cluster("ik").context("infomaniak-prod").zones(["az-1", "az-2", "az-3"]).domain("apps.example.com"),
//!     ])
//! }
//! ```
//!
//! `rondine cluster up` then installs Knative with its gateway, PostgreSQL, and a storage for files if you ask for [`in_cluster`].
//!
//! At some providers, Rondine creates the cluster too: `k8s::cluster("own").on(k8s::digitalocean("fra1"))`.

use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub use crate::providers::k8s::{AppPostgres, K8sTarget, Work};

/// An app on a cluster that has been set up with `rondine cluster up`:
/// `k8s::target("infomaniak").context("infomaniak-prod").registry("ghcr.io/acme")`.
pub fn target(name: &str) -> K8sTarget {
    K8sTarget::new(name)
}

/// A cluster: one that exists, with [`context`](Cluster::context), or one that Rondine creates, with [`on`](Cluster::on).
pub fn cluster(name: &str) -> Cluster {
    Cluster { name: name.to_owned(), context: None, on: None, region: None, zones: None, domain: None, postgres: Postgres::default(), storage: None, replicas: None, connections_per_app: None, registry: None, pull_secret: None, authority: None, certificate: None, images_from: None, dispatcher_interval: None, patches: Vec::new() }
}

/// A part of an app that [`K8sTarget::patch`] can change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Part {
    /// The Knative Service that answers requests.
    Web,
    /// The one that works on queues, changes, schedules and files.
    Work,
    /// The Kubernetes Job of every attempt at a long job, whatever its size.
    Jobs,
}

/// A PostgreSQL for one app alone, which Rondine installs beside the shared one:
/// `.postgres(k8s::dedicated().memory_mb(4096).disk_gb(100))`. It has as many instances as the shared one would have by default.
pub fn dedicated() -> Postgres {
    Postgres::default()
}

/// A database that somebody else looks after. `secret` is in the namespace `rondine-system`, with the `url` of an empty database, such as
/// `postgres://user:password@host:5432/database`, and the `ca.crt` that signed the server's certificate. Every app needs one of its own.
/// `rondine down --delete-data` leaves it as it is.
pub fn existing(secret: &str) -> Existing {
    Existing(secret.to_owned())
}

/// See [`existing`].
#[derive(Debug, Clone)]
pub struct Existing(String);

impl From<Existing> for AppPostgres {
    fn from(e: Existing) -> Self {
        AppPostgres::Existing(e.0)
    }
}

impl From<Postgres> for AppPostgres {
    fn from(p: Postgres) -> Self {
        AppPostgres::Dedicated(p)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Cluster {
    name: String,
    context: Option<String>,
    on: Option<On>,
    region: Option<String>,
    zones: Option<Vec<String>>,
    domain: Option<String>,
    postgres: Postgres,
    storage: Option<Storage>,
    replicas: Option<u32>,
    connections_per_app: Option<u32>,
    registry: Option<String>,
    pull_secret: Option<String>,
    authority: Option<String>,
    certificate: Option<String>,
    images_from: Option<String>,
    dispatcher_interval: Option<u32>,
    patches: Vec<(String, String, Value)>,
}

/// A new cluster at [DigitalOcean](https://www.digitalocean.com/products/kubernetes), in a region such as `fra1`. Its nodes are
/// all in one data centre. The API token comes from `DIGITALOCEAN_TOKEN`.
pub fn digitalocean(region: &str) -> On {
    On::new("digitalocean", region)
}

/// A new cluster at [Infomaniak](https://www.infomaniak.com/en/hosting/public-cloud), in a region such as `dc4-a`, with nodes in
/// three zones. The API token comes from `INFOMANIAK_TOKEN`.
pub fn infomaniak(region: &str) -> On {
    On::new("infomaniak", region)
}

/// Where and how Rondine creates a cluster.
#[derive(Debug, Clone, Serialize)]
pub struct On {
    provider: &'static str,
    region: String,
    project: Option<String>,
    machine: Option<String>,
    nodes: Option<(u32, u32)>,
    kubernetes: Option<String>,
    single_control_plane: bool,
    backups_in: Option<String>,
}

impl On {
    fn new(provider: &'static str, region: &str) -> On {
        On { provider, region: region.to_owned(), project: None, machine: None, nodes: None, kubernetes: None, single_control_plane: false, backups_in: None }
    }
    /// The Public Cloud project at Infomaniak, by its name or its code. Only needed if the token leads to more than one.
    pub fn project(mut self, name: &str) -> Self {
        self.project = Some(name.to_owned());
        self
    }
    /// The machine of each node, by the provider's name for it. It can't be changed later. The default has 2 CPUs and 4 GB.
    pub fn machine(mut self, name: &str) -> Self {
        self.machine = Some(name.to_owned());
        self
    }
    /// How many nodes there are in each zone: as many as the apps need, between these two numbers. Without this, 3 to 6 in all.
    pub fn nodes(mut self, nodes: std::ops::RangeInclusive<u32>) -> Self {
        self.nodes = Some((*nodes.start(), *nodes.end()));
        self
    }
    /// The version of Kubernetes, such as `1.36`. Without this, a new cluster gets the newest one that Rondine supports, and then
    /// keeps it. The provider installs patches itself.
    pub fn kubernetes(mut self, version: &str) -> Self {
        self.kubernetes = Some(version.to_owned());
        self
    }
    /// A cheaper control plane without a spare. While it is down, no app starts and PostgreSQL can't fail over.
    pub fn single_control_plane(mut self) -> Self {
        self.single_control_plane = true;
        self
    }
    /// The region of the storage for backups. Without this, another one than the cluster's.
    pub fn backups_in(mut self, region: &str) -> Self {
        self.backups_in = Some(region.to_owned());
        self
    }
}

impl Cluster {
    /// Lets Rondine create the cluster, at [`digitalocean`] or [`infomaniak`]. It costs money from the first hour.
    pub fn on(mut self, provider: On) -> Self {
        self.on = Some(provider);
        self
    }
    /// The context of your kubeconfig. It has to be named, so that nothing is installed into the cluster that happens to be
    /// the current one.
    pub fn context(mut self, context: &str) -> Self {
        self.context = Some(context.to_owned());
        self
    }
    /// Where the cluster is, such as `dc4-a`. Apps see it as their region.
    pub fn region(mut self, region: &str) -> Self {
        self.region = Some(region.to_owned());
        self
    }
    /// The zones for what the apps share, as the nodes have them in the label `topology.kubernetes.io/zone`. With three or
    /// more, the cluster survives the loss of one. Without this, all zones with nodes are used.
    pub fn zones<Z: Into<String>>(mut self, zones: impl IntoIterator<Item = Z>) -> Self {
        self.zones = Some(zones.into_iter().map(Into::into).collect());
        self
    }
    /// Apps get addresses below this domain. `rondine cluster up` prints the DNS record that it needs.
    pub fn domain(mut self, domain: &str) -> Self {
        self.domain = Some(domain.to_owned());
        self
    }
    /// The PostgreSQL that all apps share.
    pub fn postgres(mut self, change: impl FnOnce(Postgres) -> Postgres) -> Self {
        self.postgres = change(self.postgres);
        self
    }
    /// Where the files of apps go: to [`s3`], or to [`in_cluster`].
    pub fn storage(mut self, storage: impl Into<Storage>) -> Self {
        self.storage = Some(storage.into());
        self
    }
}

impl Cluster {
    /// Where the image of the dispatcher goes, which wakes the apps, such as `ghcr.io/acme`. `rondine cluster up` builds it and pushes it
    /// there with the sign-in of `docker login`. Only a cluster made with kind needs none.
    pub fn registry(mut self, registry: &str) -> Self {
        self.registry = Some(registry.to_owned());
        self
    }
    /// The name of a secret in the namespace `rondine-system` with which the cluster pulls that image, if the registry asks for one. Make
    /// it with `kubectl create secret docker-registry`.
    pub fn pull_secret(mut self, name: &str) -> Self {
        self.pull_secret = Some(name.to_owned());
        self
    }
    /// An authority of your own, as PEM: `.authority(include_str!("../ca.pem"))`. `rondine` and every app in the cluster then trust
    /// certificates from it, besides those of the public authorities: of a registry, a storage, a sign-in service, a model or a mail server. Apps
    /// get a change with their next `rondine up`. The nodes pull images on their own, so they have to know the authority already.
    pub fn authority(mut self, pem: &str) -> Self {
        self.authority = Some(pem.to_owned());
        self
    }
    /// HTTPS for the addresses of all apps: the name of a secret in the namespace `rondine-system` with a certificate for
    /// `*.<domain>`, from whatever authority. Make it with `kubectl create secret tls`, or let cert-manager make and renew it. A new
    /// one is in use after ten hours at the latest, or at once with `rondine cluster up`. Requests by HTTP are then sent to HTTPS.
    pub fn certificate(mut self, secret: &str) -> Self {
        self.certificate = Some(secret.to_owned());
        self
    }
    /// A registry of your own for the images of the shared parts, such as `registry.acme.com/mirror`, for a cluster that can't or may
    /// not reach those of others. `rondine cluster up` copies what is missing there, with the sign-in of `docker login`. The cluster pulls with
    /// [`pull_secret`](Cluster::pull_secret), and so do apps that have none of their own.
    pub fn images_from(mut self, registry: &str) -> Self {
        self.images_from = Some(registry.to_owned());
        self
    }
    /// How often the dispatcher asks every app whether it has something to do, a minute otherwise. Apps tell it themselves, so this only
    /// matters for what a process leaves that dies in that moment.
    pub fn dispatcher_interval(mut self, every: std::time::Duration) -> Self {
        self.dispatcher_interval = Some(every.as_secs().min(u64::from(u32::MAX)) as u32);
        self
    }
    /// Copies of Knative, its gateway, the dispatcher, the operator of PostgreSQL and PgBouncer. Two with three nodes or more, otherwise one. With
    /// one, no app answers while it is replaced.
    pub fn replicas(mut self, n: u32) -> Self {
        self.replicas = Some(n);
        self
    }
    /// How many connections to PostgreSQL each app gets at once, 20 otherwise. The copies of PgBouncer share them evenly.
    pub fn connections_per_app(mut self, n: u32) -> Self {
        self.connections_per_app = Some(n);
        self
    }
    /// Sets any other field of an object that `rondine cluster up` installs, by its kind and name:
    /// `.patch("Deployment", "activator", json!({ "spec": { "template": { "spec": { "priorityClassName": "system-cluster-critical" } } } }))`.
    /// It wins over Rondine's own value, and `null` takes a field away.
    pub fn patch(mut self, kind: &str, name: &str, fields: Value) -> Self {
        self.patches.push((kind.to_owned(), name.to_owned(), fields));
        self
    }
}

/// When PostgreSQL confirms a write, if it has more than one instance.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    /// When another instance has it too. While there is no other, writes wait. No confirmed write is lost with one instance.
    #[default]
    Required,
    /// The same, but while there is no other instance, writes go on. If the last one is lost then, so are they.
    Preferred,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Postgres {
    disk_gb: Option<u32>,
    storage_class: Option<String>,
    instances: Option<u32>,
    memory_mb: Option<u32>,
    cpu: Option<f64>,
    parameters: BTreeMap<String, String>,
    durability: Durability,
}

impl Postgres {
    /// One, or three and more. Three with three nodes or more, otherwise one. Each needs a zone of its own, or a node if the nodes are in
    /// fewer than three zones. Going back to one isn't possible.
    pub fn instances(mut self, n: u32) -> Self {
        self.instances = Some(n);
        self
    }
    /// The memory of each instance, kept free for it and not more. Without this, 512 MB are kept free, and it takes what it needs.
    pub fn memory_mb(mut self, mb: u32) -> Self {
        self.memory_mb = Some(mb);
        self
    }
    /// The CPUs that are kept free for each instance, 0.1 otherwise. It may use more if its node has it.
    pub fn cpu(mut self, cpus: f64) -> Self {
        self.cpu = Some(cpus);
        self
    }
    /// A parameter of PostgreSQL, such as `shared_buffers`. Some need a restart, in which another instance takes over.
    pub fn parameter(mut self, name: &str, value: &str) -> Self {
        self.parameters.insert(name.to_owned(), value.to_owned());
        self
    }
    /// Whether writes go on while there is only one instance left.
    pub fn durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }
    /// The disk of each instance, 20 GB otherwise. It can grow later if the storage class allows it, but not shrink.
    pub fn disk_gb(mut self, gb: u32) -> Self {
        self.disk_gb = Some(gb);
        self
    }
    /// The storage class of the disks, instead of the cluster's default. It can't be changed later.
    pub fn storage_class(mut self, name: &str) -> Self {
        self.storage_class = Some(name.to_owned());
        self
    }
}

/// A storage that speaks the protocol of S3, such as `https://s3.example.com`. `rondine cluster up` takes its key from
/// `RONDINE_STORAGE_ACCESS_KEY` and `RONDINE_STORAGE_SECRET_KEY`, and the cluster keeps it. `rondine cluster preview` tries what the
/// storage can do, in a new bucket that it deletes again, so the key has to be allowed to create buckets.
pub fn s3(endpoint: &str) -> S3 {
    S3 { endpoint: endpoint.trim_end_matches('/').to_owned(), region: "us-east-1".into() }
}

/// A storage that Rondine installs in the cluster, for places that have none. With three nodes or more, every file is on two of them,
/// in different zones if there are three. The files are only as safe as the cluster: there is no copy outside.
pub fn in_cluster() -> InCluster {
    InCluster { disk_gb: None, storage_class: None }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Storage {
    S3(S3),
    InCluster(InCluster),
}

#[derive(Debug, Clone, Serialize)]
pub struct S3 {
    endpoint: String,
    region: String,
}

impl S3 {
    pub(crate) fn is_address(&self) -> bool {
        let host = self.endpoint.strip_prefix("https://").or(self.endpoint.strip_prefix("http://")).unwrap_or_default();
        !host.is_empty() && !host.contains(['/', '?', '@'])
    }
    /// What the storage calls its region. Without this, `us-east-1`, which many accept.
    pub fn region(mut self, region: &str) -> Self {
        self.region = region.to_owned();
        self
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct InCluster {
    disk_gb: Option<u32>,
    storage_class: Option<String>,
}

impl InCluster {
    /// The disk of each copy, 50 GB otherwise. With three nodes or more there are three disks with two copies of every file, so they hold one
    /// and a half times as much. They can grow later if the storage class allows it, but not shrink.
    pub fn disk_gb(mut self, gb: u32) -> Self {
        self.disk_gb = Some(gb);
        self
    }
    /// The storage class of the disks, instead of the cluster's default. It can't be changed later.
    pub fn storage_class(mut self, name: &str) -> Self {
        self.storage_class = Some(name.to_owned());
        self
    }
}

impl From<S3> for Storage {
    fn from(s: S3) -> Self {
        Storage::S3(s)
    }
}

impl From<InCluster> for Storage {
    fn from(s: InCluster) -> Self {
        Storage::InCluster(s)
    }
}

/// What is wrong with the settings of a PostgreSQL.
pub(crate) fn postgres_problems(p: &Postgres) -> Vec<String> {
    let mut out = Vec::new();
    if p.disk_gb == Some(0) {
        out.push("`.disk_gb(0)` is no disk".to_owned());
    }
    match p.instances {
        Some(0) => out.push("`.instances(0)` is no PostgreSQL".into()),
        Some(2) => out.push("with two instances of PostgreSQL, neither could know whether the other is down; take one or three".into()),
        _ => {}
    }
    if p.memory_mb.is_some_and(|m| m < 256) {
        out.push("PostgreSQL needs 256 MB of memory or more".into());
    }
    if p.cpu.is_some_and(|c| !(0.01..=1000.0).contains(&c)) {
        out.push("`.cpu(..)` is 0.01 to 1000".into());
    }
    // Rondine relies on these, or there is an option for them
    if let Some(k) = p.parameters.keys().find(|k| ["max_connections", "synchronous_standby_names", "synchronous_commit", "fsync", "full_page_writes"].contains(&k.as_str())) {
        out.push(format!("the parameter `{k}` can't be changed, because Rondine relies on it"));
    }
    out
}

/// Version of what `<deploy binary> __rondine clusters` prints.
const PROTOCOL_VERSION: u32 = 1;

fn errors(clusters: &[Cluster]) -> Vec<String> {
    let mut out = Vec::new();
    let mut error = |c: &Cluster, e: String| out.push(format!("cluster `{}`: {e}", c.name));
    // the rules of DNS, which Kubernetes has for names
    let label = |s: &str| {
        let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-';
        !s.is_empty() && s.len() <= 63 && s.chars().all(ok) && !s.starts_with('-') && !s.ends_with('-')
    };
    for (i, c) in clusters.iter().enumerate() {
        if !label(&c.name) {
            error(c, "a name has lower-case letters, digits and `-`".into());
        }
        if clusters[..i].iter().any(|o| o.name == c.name) {
            error(c, "there is another one of the same name".into());
        }
        match (&c.context, &c.on) {
            (None, None) => error(c, "say which context of your kubeconfig it is, with `.context(..)`, or where to create it, with `.on(..)`".into()),
            (Some(_), Some(_)) => error(c, "`.context(..)` is for a cluster that exists, and `.on(..)` for one that Rondine creates; choose one".into()),
            _ => {}
        }
        if let Some(on) = &c.on {
            // providers allow 40 characters, and Rondine puts `rondine-` before it
            if c.name.len() > 32 {
                error(c, "a cluster that Rondine creates has a name of up to 32 characters".into());
            }
            if on.nodes.is_some_and(|(min, max)| min == 0 || max < min) {
                error(c, "`.nodes(..)` has the fewest and the most nodes, such as `1..=3`".into());
            }
            if on.project.is_some() && on.provider != "infomaniak" {
                error(c, "`.project(..)` is only for Infomaniak".into());
            }
            let version = |v: &String| v.split('.').count() == 2 && v.split('.').all(|n| n.parse::<u32>().is_ok());
            if on.kubernetes.as_ref().is_some_and(|v| !version(v)) {
                error(c, "`.kubernetes(..)` is a version such as `1.36`".into());
            }
        }
        if let Some(zones) = &c.zones {
            if zones.is_empty() {
                error(c, "`.zones(..)` is empty; leave it out to use all zones".into());
            }
            if let Some((_, z)) = zones.iter().enumerate().find(|(i, z)| zones[..*i].contains(z)) {
                error(c, format!("zone `{z}` is listed twice"));
            }
        }
        if c.domain.as_ref().is_some_and(|d| !d.contains('.') || d.len() > 253 || !d.split('.').all(label)) {
            error(c, "`.domain(..)` is a name such as `apps.example.com`".into());
        }
        let files = match &c.storage {
            Some(Storage::InCluster(s)) => s.disk_gb,
            Some(Storage::S3(s)) => {
                if !s.is_address() {
                    error(c, "`s3(..)` is the address of the storage without a bucket, such as `https://s3.example.com`".into());
                }
                None
            }
            None => None,
        };
        if files == Some(0) {
            error(c, "`.disk_gb(0)` is no disk".into());
        }
        postgres_problems(&c.postgres).into_iter().for_each(|e| error(c, e));
        if c.replicas.is_some_and(|n| !(1..=10).contains(&n)) {
            error(c, "`.replicas(..)` is 1 to 10".into());
        }
        if c.dispatcher_interval.is_some_and(|s| !(1..=3600).contains(&s)) {
            error(c, "`.dispatcher_interval(..)` is a second to an hour".into());
        }
        if c.connections_per_app.is_some_and(|n| !(2..=200).contains(&n)) {
            error(c, "`.connections_per_app(..)` is 2 to 200".into());
        }
        if let Some((kind, name, _)) = c.patches.iter().find(|(_, _, p)| !p.is_object()) {
            error(c, format!("the patch of {kind} {name} is not an object of fields"));
        }
    }
    out
}

/// Entry point of the deploy crate of one or more clusters. Answers the CLI's requests, as [`run`](crate::run) does for an app.
pub fn run_clusters(clusters: impl IntoIterator<Item = Cluster>) {
    let clusters: Vec<Cluster> = clusters.into_iter().collect();
    let errors = errors(&clusters);
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args == ["__rondine", "clusters"] {
        println!("{}", json!({ "protocol": PROTOCOL_VERSION, "clusters": clusters, "errors": errors }));
        return;
    }
    eprintln!("This binary describes Kubernetes clusters, for the rondine CLI.\nUse `rondine cluster preview` or `rondine cluster up` instead.\n");
    for c in &clusters {
        eprintln!("  {:<10} {}", c.name, c.context.as_deref().or(c.on.as_ref().map(|o| o.provider)).unwrap_or("nowhere"));
    }
    for e in &errors {
        eprintln!("  problem: {e}");
    }
    std::process::exit(2);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mistakes_are_found_before_anything_is_contacted() {
        let ok = cluster("ik").context("prod").region("dc4-a").zones(["a", "b", "c"]).domain("apps.example.com").postgres(|p| p.disk_gb(50));
        assert!(errors(&[ok]).is_empty());
        let wrong = cluster("My cluster").zones(["a", "a"]).domain("localhost").postgres(|p| p.disk_gb(0));
        assert_eq!(errors(&[wrong]).len(), 5);
        let c = cluster("x").context("prod");
        assert_eq!(errors(&[c.clone(), c.clone()]), ["cluster `x`: there is another one of the same name"]);
        assert_eq!(errors(&[c.zones(Vec::<String>::new())]).len(), 1);
    }

    #[test]
    fn settings_of_the_shared_parts() {
        let c = || cluster("x").context("prod");
        let ok = c().replicas(3).connections_per_app(40).registry("ghcr.io/acme").pull_secret("pull").dispatcher_interval(std::time::Duration::from_secs(30)).patch("Deployment", "activator", json!({ "spec": {} })).postgres(|p| p.instances(5).memory_mb(4096).cpu(1.5).parameter("work_mem", "8MB").durability(Durability::Preferred));
        assert!(errors(&[ok.clone()]).is_empty());
        let j = serde_json::to_value(&ok).unwrap();
        assert_eq!((&j["postgres"]["durability"], &j["patches"][0][1]), (&json!("preferred"), &json!("activator")));
        let wrong = c().replicas(0).dispatcher_interval(std::time::Duration::ZERO).connections_per_app(1).patch("Deployment", "activator", json!("x")).postgres(|p| p.instances(2).memory_mb(64).cpu(0.0).parameter("fsync", "off"));
        assert_eq!(errors(&[wrong]).len(), 8);
    }

    #[test]
    fn storage_is_somewhere_else_or_in_the_cluster() {
        let c = || cluster("x").context("prod");
        let json = |c: Cluster| serde_json::to_value(c).unwrap()["storage"].clone();
        assert_eq!(json(c().storage(s3("https://s3.example.com/").region("gva2"))), json!({ "s3": { "endpoint": "https://s3.example.com", "region": "gva2" } }));
        assert_eq!(json(c().storage(in_cluster().disk_gb(100))), json!({ "in_cluster": { "disk_gb": 100, "storage_class": null } }));
        assert!(errors(&[c().storage(s3("http://10.0.0.5:9000"))]).is_empty());
        for wrong in ["s3.example.com", "https://s3.example.com/bucket", "https://key@s3.example.com"] {
            assert_eq!(errors(&[c().storage(s3(wrong))]).len(), 1, "{wrong}");
        }
        assert_eq!(errors(&[c().storage(in_cluster().disk_gb(0))]).len(), 1);
    }

    #[test]
    fn a_cluster_is_either_there_or_created() {
        let new = cluster("own").on(infomaniak("dc4-a").project("Shop").machine("a4-ram8-disk50-perf1").nodes(1..=3).kubernetes("1.36").backups_in("gva1")).zones(["az-1", "az-2", "az-3"]);
        assert!(errors(&[new.clone()]).is_empty());
        assert_eq!(serde_json::to_value(&new).unwrap()["on"]["nodes"], json!([1, 3]));
        assert!(errors(&[new.context("prod")])[0].contains("choose one"));
        #[allow(clippy::reversed_empty_ranges)]
        let wrong = cluster(&"a".repeat(33)).on(digitalocean("fra1").project("Shop").nodes(3..=1).kubernetes("latest"));
        assert_eq!(errors(&[wrong]).len(), 4);
    }
}
