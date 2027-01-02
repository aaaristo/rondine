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
use serde_json::json;

pub use crate::providers::k8s::K8sTarget;

/// An app on a cluster that has been set up with `rondine cluster up`:
/// `k8s::target("infomaniak").context("infomaniak-prod").registry("ghcr.io/acme")`.
pub fn target(name: &str) -> K8sTarget {
    K8sTarget::new(name)
}

/// A cluster: one that exists, with [`context`](Cluster::context), or one that Rondine creates, with [`on`](Cluster::on).
pub fn cluster(name: &str) -> Cluster {
    Cluster { name: name.to_owned(), context: None, on: None, region: None, zones: None, domain: None, postgres: Postgres::default(), storage: None }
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

#[derive(Debug, Clone, Default, Serialize)]
pub struct Postgres {
    disk_gb: Option<u32>,
    storage_class: Option<String>,
}

impl Postgres {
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
                let host = s.endpoint.strip_prefix("https://").or(s.endpoint.strip_prefix("http://")).unwrap_or_default();
                if host.is_empty() || host.contains(['/', '?', '@']) {
                    error(c, "`s3(..)` is the address of the storage without a bucket, such as `https://s3.example.com`".into());
                }
                None
            }
            None => None,
        };
        if c.postgres.disk_gb == Some(0) || files == Some(0) {
            error(c, "`.disk_gb(0)` is no disk".into());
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
