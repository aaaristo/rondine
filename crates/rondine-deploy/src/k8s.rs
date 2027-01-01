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
//! `rondine cluster up` then installs Knative with its gateway, and PostgreSQL.
//!
//! At some providers, Rondine creates the cluster too: `k8s::cluster("own").on(k8s::digitalocean("fra1"))`.

use serde::Serialize;
use serde_json::json;

/// A cluster: one that exists, with [`context`](Cluster::context), or one that Rondine creates, with [`on`](Cluster::on).
pub fn cluster(name: &str) -> Cluster {
    Cluster { name: name.to_owned(), context: None, on: None, region: None, zones: None, domain: None, postgres: Postgres::default() }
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
        if c.postgres.disk_gb == Some(0) {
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
