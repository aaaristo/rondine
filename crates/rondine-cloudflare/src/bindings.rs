//! The bindings contract: how a Worker finds its physical resources.
//!
//! Workers have no process environment; everything reaches the script as a binding on `env`.
//! The provisioner (or any custom generator) declares these bindings on the script:
//!
//! | binding | kind | meaning |
//! |---|---|---|
//! | `RONDINE_BINDINGS` | plain text (JSON) | this [`Bindings`] document |
//! | `RONDINE_DOCS` | Durable Object namespace, class `RondinePartition` (SQLite) | documents, one object per (table, partition key) |
//! | `RONDINE_INDEX` | D1 database | declared secondary indexes of every table |
//! | `RONDINE_R2_<NAME>` | R2 bucket | a logical bucket |
//! | `RONDINE_Q_<NAME>` | Queue producer | a logical queue (the script is also its consumer) |
//! | `RONDINE_CHANGES` | Queue producer | internal: change-feed wake-ups (the script is also its consumer) |
//! | `RONDINE_JOBS` | Durable Object namespace, class `RondineJob` (SQLite) with a container image `job` | one object per container of a job |
//! | `RONDINE_PIECES` | Durable Object namespace, class `RondinePiece` (SQLite) | the pieces of fan-outs; the objects store nothing |
//! | `RONDINE_SIGNING_KEY` | secret | HMAC key of presigned blob URLs |
//! | `<SECRET>` | secret | every secret the app declares, under its own name |
//! | `<VAR>` | plain text | every variable the app declares (defaults apply when unset) |
//!
//! `<NAME>` is the logical name upper-cased with `-` as `_`. App variables and secrets can
//! never collide with these names: the core reserves the `RONDINE_` prefix.
//!
//! The JSON document names the binding of each logical resource, so a custom generator may
//! choose other binding names. Every field except `region` and `target` is optional.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Name of the plain-text binding that holds the [`Bindings`] JSON.
pub const BINDINGS_VAR: &str = "RONDINE_BINDINGS";
/// Default Durable Object namespace binding.
pub const DOCS_BINDING: &str = "RONDINE_DOCS";
/// Default D1 binding.
pub const INDEX_BINDING: &str = "RONDINE_INDEX";
/// Default change-feed queue producer binding.
pub const CHANGES_BINDING: &str = "RONDINE_CHANGES";
/// Workers AI, for apps that use its models.
pub const AI_BINDING: &str = "RONDINE_AI";
/// Email Sending, for apps that use it.
pub const EMAIL_BINDING: &str = "RONDINE_EMAIL";
/// Default secret binding holding the presigning key.
pub const SIGNING_KEY_BINDING: &str = "RONDINE_SIGNING_KEY";
/// The exported Durable Object class (its name is part of the script's migrations).
pub const PARTITION_CLASS: &str = "RondinePartition";
/// Durable Object namespace of the containers that jobs run in, for apps that have jobs.
pub const JOBS_BINDING: &str = "RONDINE_JOBS";
/// The exported class of those objects.
pub const JOB_CLASS: &str = "RondineJob";
/// What the class calls its container image.
const JOB_IMAGE: &str = "job";

/// The name of the image with this [`base_key`](rondine::jobs::base_key).
pub fn job_image(base: Option<&str>) -> String {
    format!("{JOB_IMAGE}{}", base.unwrap_or_default())
}

/// Durable Object namespace of the pieces of fan-outs, for apps that have any.
pub const PIECES_BINDING: &str = "RONDINE_PIECES";
/// The exported class of those objects.
pub const PIECE_CLASS: &str = "RondinePiece";

/// `render-invoice` → `RENDER_INVOICE`.
pub fn env_key(logical: &str) -> String {
    logical.to_uppercase().replace('-', "_")
}

/// Default R2 binding name of a logical bucket.
pub fn bucket_binding(logical: &str) -> String {
    format!("RONDINE_R2_{}", env_key(logical))
}

/// Default producer binding name of a logical queue.
pub fn queue_binding(logical: &str) -> String {
    format!("RONDINE_Q_{}", env_key(logical))
}

/// A queue: the producer binding and the physical queue name (what a consumer batch reports).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueBinding {
    pub binding: String,
    pub name: String,
}

fn default_docs() -> String {
    DOCS_BINDING.to_owned()
}

/// Logical name → Workers binding. See the module docs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bindings {
    /// Origin of writes (replication).
    pub region: String,
    /// Target name from the topology.
    pub target: String,
    /// Prefix of every physical table name. Empty in deployments (the Durable Object
    /// namespace and the D1 database already belong to one target). Internal events carry
    /// it, so a delivery runs against the same namespace as the write that caused it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub namespace: String,
    #[serde(default = "default_docs")]
    pub docs: String,
    /// D1 binding for secondary indexes; `None` when no table declares one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<String>,
    /// Logical bucket → R2 binding.
    #[serde(default)]
    pub buckets: BTreeMap<String, String>,
    /// Physical bucket → logical bucket, of those with `#[on_upload]`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub upload_buckets: BTreeMap<String, String>,
    /// Logical queue → producer binding and physical name.
    #[serde(default)]
    pub queues: BTreeMap<String, QueueBinding>,
    /// The internal change-feed queue; `None` disables the change feed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changes: Option<QueueBinding>,
    /// Logical tables whose writes feed the change feed; `None` means every table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_tables: Option<BTreeSet<String>>,
    /// Schedules that run on this target (`once_globally` ones only on the leader);
    /// `None` means every schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedules: Option<BTreeSet<String>>,
    /// Base URL of presigned blob URLs (the script's own URL, e.g.
    /// `https://orders-prod-edge.acme.workers.dev`). Requests fall back to their own origin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_url: Option<String>,
    /// Secret binding holding the presigning key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signing_key: Option<String>,
}

impl Bindings {
    pub fn new(region: &str, target: &str) -> Self {
        Bindings {
            region: region.to_owned(),
            target: target.to_owned(),
            namespace: String::new(),
            docs: default_docs(),
            index: None,
            buckets: BTreeMap::new(),
            upload_buckets: BTreeMap::new(),
            queues: BTreeMap::new(),
            changes: None,
            change_tables: None,
            schedules: None,
            public_url: None,
            signing_key: None,
        }
    }

    pub fn from_json(s: &str) -> rondine::Result<Self> {
        serde_json::from_str(s).map_err(|e| rondine::Error::internal(format!("{BINDINGS_VAR} is not valid: {e}")))
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("bindings serialize")
    }

    /// The same bindings in another namespace.
    pub fn with_namespace(&self, namespace: &str) -> Self {
        Bindings { namespace: namespace.to_owned(), ..self.clone() }
    }

    /// Physical name of a logical table: `namespace + logical`.
    pub fn table(&self, logical: &str) -> String {
        format!("{}{logical}", self.namespace)
    }

    pub fn bucket(&self, logical: &str) -> rondine::Result<&str> {
        self.buckets
            .get(logical)
            .map(String::as_str)
            .ok_or_else(|| rondine::Error::internal(format!("no R2 binding for bucket `{logical}` in {BINDINGS_VAR}")))
    }

    pub fn queue(&self, logical: &str) -> rondine::Result<&QueueBinding> {
        self.queues
            .get(logical)
            .ok_or_else(|| rondine::Error::internal(format!("no queue binding for `{logical}` in {BINDINGS_VAR}")))
    }

    /// Logical queue of a physical queue name (what a consumer batch reports).
    pub fn logical_queue(&self, physical: &str) -> Option<&str> {
        self.queues.iter().find(|(_, q)| q.name == physical).map(|(l, _)| l.as_str())
    }

    /// Whether writes to this logical table go to the outbox.
    pub fn feeds_changes(&self, logical_table: &str) -> bool {
        self.changes.is_some() && self.change_tables.as_ref().is_none_or(|t| t.contains(logical_table))
    }

    pub fn runs_schedule(&self, name: &str) -> bool {
        self.schedules.as_ref().is_none_or(|s| s.contains(name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_defaults() {
        let b = Bindings::from_json(r#"{"region":"edge","target":"edge"}"#).unwrap();
        assert_eq!(b.docs, DOCS_BINDING);
        assert!(b.index.is_none() && !b.feeds_changes("x") && b.runs_schedule("any"));
        let mut full = Bindings::new("edge", "edge");
        full.buckets.insert("invoices".into(), bucket_binding("invoices"));
        full.queues.insert("render-invoice".into(), QueueBinding { binding: queue_binding("render-invoice"), name: "o-p-e-render-invoice".into() });
        full.changes = Some(QueueBinding { binding: CHANGES_BINDING.into(), name: "o-p-e--changes".into() });
        full.change_tables = Some(["orders".to_owned()].into());
        assert_eq!(Bindings::from_json(&full.to_json()).unwrap(), full);
        assert_eq!(full.bucket("invoices").unwrap(), "RONDINE_R2_INVOICES");
        assert_eq!(full.queue("render-invoice").unwrap().binding, "RONDINE_Q_RENDER_INVOICE");
        assert_eq!(full.logical_queue("o-p-e-render-invoice"), Some("render-invoice"));
        assert!(full.feeds_changes("orders") && !full.feeds_changes("customers"));
        assert_eq!(full.with_namespace("t1-").table("orders"), "t1-orders");
        assert!(full.bucket("nope").unwrap_err().message().contains("nope"));
    }
}
