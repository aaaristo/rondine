//! What the apps of a cluster share: installing it, changing it and taking it away.
//!
//! There is no state file. What Rondine installed has the label [`PART`], and its settings are in the cluster, in the
//! ConfigMap `cluster` of the namespace [`NAMESPACE`].

mod api;
pub mod app;
mod cluster;
mod diff;
mod dispatcher;
mod files;
mod hosted;
mod mirror;
pub mod local;
mod parts;
mod patch;
mod placement;
mod postgres;
mod provider;
mod target;

pub use cluster::{Cluster, Outcome};
pub use dispatcher::Program;
pub use hosted::Hosted;
pub use placement::{Node, Placement, Spread};
pub use provider::Endpoints;
pub use target::Target;

use serde::{Deserialize, Serialize};
use std::fmt;

/// Where Rondine keeps what belongs to no single app.
pub const NAMESPACE: &str = "rondine-system";
/// The secret with the address and the key of the storage that a new cluster gets for its backups.
pub const STORAGE: &str = "storage";
/// The secret with the address and the key of the storage for the files of apps.
pub const FILES_SECRET: &str = "files";
/// The label of everything that Rondine installed. Its value says for what.
pub const PART: &str = "rondine/part";
/// The label of an app's namespace. While there is one, the cluster can't be taken down.
pub const APP: &str = "rondine/app";

/// A cluster, as its deploy crate describes it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ClusterSpec {
    pub name: String,
    /// The context of the kubeconfig, for a cluster that somebody else created.
    pub context: Option<String>,
    /// Where Rondine creates the cluster.
    pub on: Option<On>,
    pub region: Option<String>,
    /// `None`: those that the nodes have.
    pub zones: Option<Vec<String>>,
    pub domain: Option<String>,
    pub postgres: PostgresSpec,
    /// Where the files of apps go.
    pub storage: Option<StorageSpec>,
    /// Copies of everything but PostgreSQL and the files.
    pub replicas: Option<u32>,
    pub connections_per_app: Option<u32>,
    /// Where the image of the dispatcher goes, such as `ghcr.io/acme`. `None`: straight into the nodes of a cluster made with kind.
    pub registry: Option<String>,
    /// A secret in [`NAMESPACE`] with which the cluster pulls it.
    pub pull_secret: Option<String>,
    /// Certificates of an authority of one's own, as PEM. The apps trust it too.
    pub authority: Option<String>,
    /// A secret in [`NAMESPACE`] with the certificate for the addresses of the apps.
    pub certificate: Option<String>,
    /// The registry with copies of the images that the shared parts need.
    pub images_from: Option<String>,
    /// How often it asks every app, in seconds.
    pub dispatcher_interval: Option<u32>,
    /// What wakes the apps. Without it, they only wake for requests (tests).
    #[serde(skip)]
    pub dispatcher: Option<Program>,
    /// Kind, name, and the fields of it.
    pub patches: Vec<(String, String, serde_json::Value)>,
    /// A cluster on this computer: a port of its node instead of a load balancer.
    #[serde(skip)]
    pub local: bool,
}

/// A cluster at a provider of managed Kubernetes.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct On {
    /// `digitalocean` or `infomaniak`.
    pub provider: String,
    pub region: String,
    /// The project, where the provider has them and the token leads to more than one.
    pub project: Option<String>,
    pub machine: Option<String>,
    /// The fewest and the most nodes, in each zone.
    pub nodes: Option<(u32, u32)>,
    /// Such as `1.36`.
    pub kubernetes: Option<String>,
    pub single_control_plane: bool,
    pub backups_in: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PostgresSpec {
    pub disk_gb: Option<u32>,
    pub storage_class: Option<String>,
    pub instances: Option<u32>,
    pub memory_mb: Option<u32>,
    pub cpu: Option<f64>,
    /// PostgreSQL's own.
    pub parameters: std::collections::BTreeMap<String, String>,
    pub durability: Durability,
}

impl PostgresSpec {
    /// What is set, for people.
    pub fn describe(&self) -> Vec<String> {
        let mut out = Vec::new();
        out.extend(self.instances.map(|n| format!("instances {n}")));
        out.extend(self.memory_mb.map(|n| format!("memory {n} MB")));
        out.extend(self.cpu.map(|n| format!("CPU {n}")));
        out.extend(self.disk_gb.map(|n| format!("disk {n} GB")));
        out.extend(self.storage_class.as_ref().map(|c| format!("storage class {c}")));
        if self.durability == Durability::Preferred {
            out.push("durability preferred".into());
        }
        out.extend(self.parameters.iter().map(|(k, v)| format!("{k} = {v}")));
        out
    }
}

/// What a confirmed write has survived.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    /// Another instance has it. Without one, writes wait.
    #[default]
    Required,
    /// Another instance has it, if there is one.
    Preferred,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageSpec {
    /// Rondine installs one.
    InCluster { disk_gb: Option<u32>, storage_class: Option<String> },
    /// One that speaks the protocol of S3.
    S3 { endpoint: String, region: String },
}

pub type Result<T> = std::result::Result<T, String>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Create,
    Update(String),
    Keep,
    Delete,
    /// Data that the app no longer declares. It stays.
    Orphan,
    /// Nothing to apply, but somebody should know.
    Attention(String),
}

impl fmt::Display for Change {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Change::Create => write!(f, "create"),
            Change::Update(why) => write!(f, "update ({why})"),
            Change::Keep => write!(f, "no change"),
            Change::Delete => write!(f, "delete"),
            Change::Orphan => write!(f, "orphaned (kept)"),
            Change::Attention(what) => write!(f, "attention: {what}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Step {
    pub kind: &'static str,
    pub logical: String,
    pub physical: String,
    pub change: Change,
}

#[derive(Debug, Clone)]
pub struct Plan {
    /// The address of the cluster.
    pub account: String,
    pub steps: Vec<Step>,
    /// What the cluster survives, in words.
    pub survives: String,
    /// Changes to a Knative that Rondine didn't install. They hold for everybody who uses it.
    pub foreign: Vec<String>,
    /// What a cluster that Rondine creates costs, in words.
    pub costs: String,
}

impl Plan {
    pub fn has_changes(&self) -> bool {
        self.steps.iter().any(|s| matches!(s.change, Change::Create | Change::Update(_) | Change::Delete))
    }
}
