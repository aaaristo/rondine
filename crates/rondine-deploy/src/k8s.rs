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

use serde::Serialize;
use serde_json::json;

/// A cluster that exists, and that `context` of your kubeconfig leads to.
pub fn cluster(name: &str) -> Cluster {
    Cluster { name: name.to_owned(), context: None, region: None, zones: None, domain: None, postgres: Postgres::default() }
}

#[derive(Debug, Clone, Serialize)]
pub struct Cluster {
    name: String,
    context: Option<String>,
    region: Option<String>,
    zones: Option<Vec<String>>,
    domain: Option<String>,
    postgres: Postgres,
}

impl Cluster {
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
        if c.context.is_none() {
            error(c, "say which context of your kubeconfig it is, with `.context(..)`".into());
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
        eprintln!("  {:<10} {}", c.name, c.context.as_deref().unwrap_or("no context"));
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
}
