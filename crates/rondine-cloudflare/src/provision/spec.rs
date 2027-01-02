//! What to provision: the app manifest (as the deploy crate describes it) and one target.

use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Deserialize)]
pub struct IndexSpec {
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TableSpec {
    pub name: String,
    #[serde(default)]
    pub indexes: Vec<IndexSpec>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BucketSpec {
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct QueueSpec {
    pub name: String,
    pub max_attempts: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChangeHandlerSpec {
    pub table: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MessageHandlerSpec {
    pub queue: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ScheduleSpec {
    pub name: String,
    pub cron: String,
    pub run: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct VarSpec {
    pub name: String,
    pub default: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SecretSpec {
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ModelSpec {
    /// The variable with its setting.
    pub var: String,
}

/// Something the app sends emails for.
#[derive(Debug, Clone, Deserialize)]
pub struct EmailSpec {
    /// The variable with its setting.
    pub var: String,
}

/// A handler for new files in a bucket.
#[derive(Debug, Clone, Deserialize)]
pub struct UploadHandlerSpec {
    pub name: String,
    pub bucket: String,
    /// Empty for every file.
    pub prefix: String,
}

/// The app's logical resources, deserialized from the manifest JSON.
#[derive(Debug, Clone, Deserialize)]
pub struct ManifestSpec {
    pub app: String,
    pub tables: Vec<TableSpec>,
    pub buckets: Vec<BucketSpec>,
    pub queues: Vec<QueueSpec>,
    pub change_handlers: Vec<ChangeHandlerSpec>,
    pub message_handlers: Vec<MessageHandlerSpec>,
    #[serde(default)]
    pub upload_handlers: Vec<UploadHandlerSpec>,
    pub schedules: Vec<ScheduleSpec>,
    #[serde(default)]
    pub vars: Vec<VarSpec>,
    #[serde(default)]
    pub secrets: Vec<SecretSpec>,
    /// Other apps this one calls.
    #[serde(default)]
    pub calls: Vec<String>,
    #[serde(default)]
    pub models: Vec<ModelSpec>,
    #[serde(default)]
    pub emails: Vec<EmailSpec>,
    /// Where it receives emails.
    #[serde(default)]
    pub mailboxes: Vec<rondine::mailbox::MailboxInfo>,
    #[serde(default)]
    pub jobs: Vec<JobSpec>,
    /// The pieces of its fan-outs.
    #[serde(default)]
    pub pieces: Vec<PieceSpec>,
}

/// A piece of a fan-out.
#[derive(Debug, Clone, Deserialize)]
pub struct PieceSpec {
    pub name: String,
}

pub use rondine::jobs::JobSpec;

impl ManifestSpec {
    /// The addresses that this target sends emails from by its cloud's own service.
    pub(crate) fn senders(&self, vars: &std::collections::BTreeMap<String, String>) -> Vec<String> {
        let settings: Vec<String> = self.emails.iter().filter_map(|e| self.setting(vars, &e.var)).collect();
        rondine::email::senders(settings.iter().map(String::as_str))
    }
    fn setting(&self, vars: &BTreeMap<String, String>, var: &str) -> Option<String> {
        vars.get(var).or(self.vars.iter().find(|v| v.name == var).and_then(|v| v.default.as_ref())).cloned()
    }
    /// The mailboxes that this target receives emails for, each with its address.
    pub(crate) fn receives(&self, vars: &BTreeMap<String, String>) -> Vec<(String, String)> {
        rondine::mailbox::addresses(&self.mailboxes, |v| self.setting(vars, v))
    }
    pub fn from_json(v: &serde_json::Value) -> rondine::Result<Self> {
        serde_json::from_value(rondine::app::manifest_on(v, rondine::app::Cloud::Cloudflare)).map_err(|e| rondine::Error::invalid(format!("unexpected manifest: {e}")))
    }

    pub fn from_manifest(m: &rondine::app::Manifest) -> rondine::Result<Self> {
        Self::from_json(&serde_json::to_value(m)?)
    }

    /// Logical tables with at least one change handler (they feed the outbox).
    pub fn change_tables(&self) -> Vec<String> {
        let mut t: Vec<String> = self.change_handlers.iter().map(|h| h.table.clone()).collect();
        t.sort();
        t.dedup();
        t
    }

    /// Queues with a consumer.
    pub fn consumed_queues(&self) -> Vec<&QueueSpec> {
        self.queues.iter().filter(|q| self.message_handlers.iter().any(|h| h.queue == q.name)).collect()
    }

    /// Whether any table declares a secondary index (then a D1 database is needed).
    pub fn has_indexes(&self) -> bool {
        self.tables.iter().any(|t| !t.indexes.is_empty())
    }
}

/// One Cloudflare target in one environment.
#[derive(Debug, Clone, Default)]
pub struct TargetSpec {
    pub app: String,
    pub env: String,
    pub target: String,
    /// The Cloudflare account id the target declares; the provisioner refuses any other.
    /// Required on Cloudflare (API tokens can reach several accounts).
    pub account: Option<String>,
    pub suffix: Option<String>,
    /// Whether `run = once_globally` schedules are deployed here.
    pub leader: bool,
    /// Variable values the environment sets (defaults fill in the rest).
    pub vars: BTreeMap<String, String>,
    /// Not supported on Cloudflare (Workers secrets live on the script); must be empty.
    pub secret_refs: BTreeMap<String, String>,
    /// Websites that may call the API from a browser and use presigned URLs (CORS).
    pub allowed_origins: Vec<String>,
    /// The data lock, which makes `down` refuse to delete data: `Some(true)` puts it on,
    /// `Some(false)` takes it off, `None` leaves it as it is.
    pub lock_data: Option<bool>,
    /// Days of backups to keep: 0 turns them off, `None` leaves them as they are.
    pub backup_days: Option<u32>,
    /// The web app's static files; uploaded before the app switches to them.
    pub assets: Option<std::sync::Arc<rondine::assets::AssetSet>>,
    /// Only apps that declare a call to this one can reach it.
    pub private: bool,
    /// Where called apps run, if not in the environment and target with this one's names.
    pub callees: std::collections::BTreeMap<String, rondine::calls::Callee>,
    /// Base URL of presigned blob URLs when the script is served on a custom domain;
    /// default: its workers.dev URL.
    pub public_url: Option<String>,
    /// The Custom Domain of the Worker. Its zone must be in the same account.
    pub domain: Option<String>,
}

impl TargetSpec {
    /// The target of an app this one calls, to derive its names from.
    pub(crate) fn callee(&self, app: &str, at: &rondine::calls::Callee) -> TargetSpec {
        TargetSpec {
            app: app.to_owned(),
            env: at.env.clone().unwrap_or_else(|| self.env.clone()),
            target: at.target.clone().unwrap_or_else(|| self.target.clone()),
            suffix: at.suffix.clone(),
            ..self.clone()
        }
    }

    /// The apps this one calls that Rondine deployed, with their targets.
    pub(crate) fn deployed_callees(&self, calls: &[String]) -> Vec<(String, TargetSpec)> {
        let at = |name: &String| self.callees.get(name).cloned().unwrap_or_default();
        calls.iter().filter(|c| at(c).url.is_none()).map(|c| (c.clone(), self.callee(c, &at(c)))).collect()
    }

    pub fn account(&self) -> rondine::Result<&str> {
        self.account.as_deref().filter(|a| !a.is_empty()).ok_or_else(|| {
            rondine::Error::invalid(format!("target `{}` must declare its Cloudflare account id", self.target))
        })
    }
}

pub(crate) fn hash6(s: &str) -> String {
    Sha256::digest(s.as_bytes()).iter().take(3).map(|b| format!("{b:02x}")).collect()
}

/// Shortens `name` to `max` characters, keeping it unique with a hash suffix.
pub(crate) fn fit(name: &str, max: usize) -> String {
    if name.len() <= max {
        return name.to_owned();
    }
    let mut cut = max - 7;
    while !name.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}-{}", name[..cut].trim_end_matches('-'), hash6(name))
}

/// Deterministic physical names: `{app}-{env}-{target}[-{suffix}]` plus a resource part.
/// Cloudflare resources have no tags, so the name prefix is the ownership marker (the
/// script additionally carries a `RONDINE_DEPLOYMENT` binding naming app, env and target).
#[derive(Debug, Clone)]
pub struct Names {
    pub base: String,
}

impl Names {
    pub fn new(t: &TargetSpec) -> Self {
        let mut base = format!("{}-{}-{}", t.app, t.env, t.target);
        if let Some(s) = &t.suffix {
            base = format!("{base}-{s}");
        }
        Names { base }
    }
    /// Worker script name (also the workers.dev hostname label): at most 63 characters.
    pub fn script(&self) -> String {
        fit(&self.base, 63)
    }
    /// The container application of the jobs, and its image: lower case letters, digits and single dashes.
    pub fn jobs(&self) -> String {
        fit(&format!("{}-jobs", self.base), 63)
    }
    /// The D1 database holding secondary indexes.
    pub fn index_db(&self) -> String {
        fit(&format!("{}-index", self.base), 63)
    }
    /// R2 bucket names are per account: 3-63 characters of `[a-z0-9-]`.
    pub fn bucket(&self, logical: &str) -> String {
        fit(&format!("{}-{logical}", self.base), 63)
    }
    /// Queue names: at most 63 characters, leaving room for `-dlq`.
    pub fn queue(&self, logical: &str) -> String {
        fit(&format!("{}-{logical}", self.base), 63 - 4)
    }
    pub fn dead_letter_queue(&self, logical: &str) -> String {
        format!("{}-dlq", self.queue(logical))
    }
    /// The internal change-feed queue. Logical names never contain `--`, so this cannot
    /// collide with an app queue.
    pub fn changes_queue(&self) -> String {
        fit(&format!("{}--changes", self.base), 63)
    }
}

#[cfg(test)]
pub(crate) fn sample_target() -> TargetSpec {
    TargetSpec {
        app: "orders".into(),
        env: "prod".into(),
        target: "edge".into(),
        account: Some("0123456789abcdef0123456789abcdef".into()),
        suffix: None,
        leader: true,
        vars: Default::default(),
        secret_refs: Default::default(),
        allowed_origins: Default::default(),
        lock_data: None,
        backup_days: None,
        assets: None,
        private: false,
        callees: Default::default(),
        public_url: None,
        domain: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_fit_limits() {
        let n = Names::new(&sample_target());
        assert_eq!(n.script(), "orders-prod-edge");
        assert_eq!(n.bucket("invoices"), "orders-prod-edge-invoices");
        assert_eq!(n.queue("render-invoice"), "orders-prod-edge-render-invoice");
        assert_eq!(n.dead_letter_queue("render-invoice"), "orders-prod-edge-render-invoice-dlq");
        assert_eq!(n.changes_queue(), "orders-prod-edge--changes");
        assert_eq!(n.index_db(), "orders-prod-edge-index");
        let long = Names { base: "x".repeat(70) };
        assert_eq!(long.script().len(), 63);
        assert!(long.dead_letter_queue("q").len() <= 63);
        assert_eq!(long.script(), long.script(), "deterministic");
        assert_ne!(Names { base: "y".repeat(70) }.script(), long.script());
        let mut t = sample_target();
        t.suffix = Some("stg".into());
        assert_eq!(Names::new(&t).script(), "orders-prod-edge-stg");
        t.account = None;
        assert!(t.account().is_err());
    }

    #[test]
    fn a_default_for_this_cloud_wins() {
        use rondine::app::Cloud;
        let app = rondine::App::new("search").var_or("MB", "1").var_or("SAME", "2").var_on(Cloud::Aws, "MB", "300").var_on(Cloud::Azure, "MB", "200").var_on(Cloud::Gcp, "MB", "100").var_on(Cloud::Cloudflare, "MB", "32");
        let m = ManifestSpec::from_manifest(&app.manifest()).unwrap();
        let defaults: Vec<_> = m.vars.iter().map(|v| v.default.as_deref().unwrap()).collect();
        assert_eq!(defaults, ["32", "2"]);
    }
}
