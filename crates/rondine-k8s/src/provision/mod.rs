//! What the apps of a cluster share: installing it, changing it and taking it away.
//!
//! There is no state file. What Rondine installed has the label [`PART`], and its settings are in the cluster, in the
//! ConfigMap `cluster` of the namespace [`NAMESPACE`].

mod api;
mod cluster;
mod diff;
pub mod local;
mod parts;
mod placement;
mod postgres;

pub use cluster::{Cluster, Outcome};
pub use placement::{Node, Placement, Spread};

use serde::{Deserialize, Serialize};
use std::fmt;

/// Where Rondine keeps what belongs to no single app.
pub const NAMESPACE: &str = "rondine-system";
/// The label of everything that Rondine installed. Its value says for what.
pub const PART: &str = "rondine/part";
/// The label of an app's namespace. While there is one, the cluster can't be taken down.
pub const APP: &str = "rondine/app";
/// The label that gives a Knative Service an address below the domain of the cluster.
pub const PUBLIC: &str = "rondine/public";

/// A cluster, as its deploy crate describes it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ClusterSpec {
    pub name: String,
    /// The context of the kubeconfig.
    pub context: String,
    pub region: Option<String>,
    /// `None`: those that the nodes have.
    pub zones: Option<Vec<String>>,
    pub domain: Option<String>,
    pub postgres: PostgresSpec,
    /// A cluster on this computer: a port of its node instead of a load balancer.
    #[serde(skip)]
    pub local: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PostgresSpec {
    pub disk_gb: Option<u32>,
    pub storage_class: Option<String>,
}

pub type Result<T> = std::result::Result<T, String>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Create,
    Update(String),
    Keep,
    Delete,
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
}

impl Plan {
    pub fn has_changes(&self) -> bool {
        self.steps.iter().any(|s| matches!(s.change, Change::Create | Change::Update(_) | Change::Delete))
    }
}
