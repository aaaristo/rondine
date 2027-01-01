//! What to provision: the app manifest (as the deploy crate describes it), one target, and
//! the deterministic physical names derived from them.

use serde::Deserialize;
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
    pub fn from_json(v: &serde_json::Value) -> rondine::Result<Self> {
        serde_json::from_value(rondine::app::manifest_on(v, rondine::app::Cloud::Gcp)).map_err(|e| rondine::Error::invalid(format!("unexpected manifest: {e}")))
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

    /// Queues with a consumer (they get a push subscription).
    pub fn consumed_queues(&self) -> Vec<&QueueSpec> {
        self.queues.iter().filter(|q| self.message_handlers.iter().any(|h| h.queue == q.name)).collect()
    }
}

/// The Firestore database with the app's original tables, and what the app may do there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Database {
    /// The project's `(default)` database, with a role for all databases of the project.
    #[default]
    Project,
    /// The `(default)` database, with a role for only this one. Apps that share it can read each other's tables.
    Shared,
    /// A database of its own, which no other app's role covers.
    Own,
}

/// One GCP target in one environment.
#[derive(Debug, Clone)]
pub struct TargetSpec {
    pub app: String,
    pub env: String,
    pub target: String,
    /// Cloud Run / Cloud Scheduler / Cloud Tasks region, e.g. `us-central1`.
    pub region: String,
    /// The GCP project id the target declares; the provisioner refuses to touch any other.
    /// Required on GCP.
    pub account: Option<String>,
    pub suffix: Option<String>,
    /// Whether `run = once_globally` schedules are deployed here.
    pub leader: bool,
    /// Variable values the environment sets (defaults fill in the rest).
    pub vars: BTreeMap<String, String>,
    /// Secrets this target takes from an existing Secret Manager secret instead of a managed
    /// one: a secret id, `projects/p/secrets/s` or `projects/p/secrets/s/versions/v`.
    pub secret_refs: BTreeMap<String, String>,
    /// Websites that may call the API from a browser and use presigned URLs (CORS).
    pub allowed_origins: Vec<String>,
    /// The restored copy of the tables in use, as [`rondine::restore::copy_name`]; `None` for the
    /// original ones.
    pub data: Option<String>,
    /// Which database a new app gets. [`settle_database`](super::settle_database) replaces it with the one that an
    /// app has already.
    pub database: Database,
    /// The data lock, which makes `down` refuse to delete data: `Some(true)` puts it on,
    /// `Some(false)` takes it off, `None` leaves it as it is.
    pub lock_data: Option<bool>,
    /// Days of backups to keep: 0 turns them off, `None` leaves them as they are.
    pub backup_days: Option<u32>,
    /// How long the project keeps its logs; `None`: 7 days, unless somebody chose a period already.
    pub log_days: Option<u32>,
    /// The web app's static files; uploaded before the app switches to them.
    pub assets: Option<std::sync::Arc<rondine::assets::AssetSet>>,
    /// Memory and scaling of the function.
    pub compute: rondine::compute::Compute,
    /// CPU only during requests, instead of for as long as an instance runs.
    pub cpu_idle: bool,
    /// More CPU while an instance starts.
    pub startup_cpu_boost: bool,
    /// Only apps that declare a call to this one can reach it.
    pub private: bool,
    /// Where called apps run, if not in the environment and target with this one's names.
    pub callees: std::collections::BTreeMap<String, rondine::calls::Callee>,
    /// The app's own domain as the deployed app is told about it, and whether it requires the secret header
    /// (see [`rondine::front`]).
    pub domain: rondine::front::Deployed,
}

impl TargetSpec {
    /// The target of an app this one calls, to derive its names from.
    pub(crate) fn callee(&self, app: &str, at: &rondine::calls::Callee) -> TargetSpec {
        TargetSpec {
            app: app.to_owned(),
            env: at.env.clone().unwrap_or_else(|| self.env.clone()),
            target: at.target.clone().unwrap_or_else(|| self.target.clone()),
            suffix: at.suffix.clone(),
            data: None,
            database: Database::default(),
            ..self.clone()
        }
    }

    /// The apps this one calls that Rondine deployed, with their targets.
    pub(crate) fn deployed_callees(&self, calls: &[String]) -> Vec<(String, TargetSpec)> {
        let at = |name: &String| self.callees.get(name).cloned().unwrap_or_default();
        calls.iter().filter(|c| at(c).url.is_none()).map(|c| (c.clone(), self.callee(c, &at(c)))).collect()
    }

    pub fn project(&self) -> rondine::Result<&str> {
        self.account.as_deref().filter(|p| !p.is_empty()).ok_or_else(|| {
            rondine::Error::invalid(format!("target `{}` must declare its GCP project with `.project(..)`", self.target))
        })
    }
}

pub(crate) fn hash6(s: &str) -> String {
    crate::rest::sha256_hex(s.as_bytes())[..6].to_owned()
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
    format!("{}-{}", name[..cut].trim_end_matches(['-', '_']), hash6(name))
}

/// Deterministic physical names. Together with the labels they are the deployment state.
#[derive(Debug, Clone)]
pub struct Names {
    pub base: String,
    data: Option<String>,
    own_database: bool,
}

impl Names {
    pub fn new(t: &TargetSpec) -> Self {
        let mut base = format!("{}-{}-{}", t.app, t.env, t.target);
        if let Some(s) = &t.suffix {
            base = format!("{base}-{s}");
        }
        Names { base, data: t.data.clone(), own_database: t.database == Database::Own }
    }

    /// The Firestore database: `(default)`, which apps in the project share, the app's own, or a restored copy.
    pub fn database(&self) -> String {
        match &self.data {
            Some(d) => format!("{}{d}", self.copies()),
            None if self.own_database => fit(&self.base, 63),
            None => "(default)".to_owned(),
        }
    }
    /// The prefix of the names of restored copies.
    pub(crate) fn copies(&self) -> String {
        format!("{}-", fit(&self.base, 63 - 12))
    }
    /// Firestore collection of a logical table.
    pub fn collection(&self, table: &str) -> String {
        format!("{}-{table}", self.base)
    }
    /// The change-feed outbox. Logical names never contain `--`, so this cannot collide
    /// with a table collection.
    pub fn outbox(&self) -> String {
        format!("{}--outbox", self.base)
    }
    /// Tickets that let the `rondine` command operate the app.
    pub fn operate(&self) -> String {
        format!("{}--operate", self.base)
    }
    /// Cloud Storage names are global across all projects, so they carry a hash of project
    /// and region (3–63 characters).
    pub fn bucket(&self, logical: &str, project: &str, region: &str) -> String {
        let h = hash6(&format!("{project}/{region}/{}/{logical}", self.base));
        format!("{}-{h}", fit(&format!("{}-{logical}", self.base), 63 - 7))
    }
    pub fn topic(&self, queue: &str) -> String {
        fit(&format!("{}-{queue}", self.base), 255 - 4)
    }
    pub fn dead_letter_topic(&self, queue: &str) -> String {
        format!("{}-dlq", self.topic(queue))
    }
    pub fn subscription(&self, queue: &str) -> String {
        self.topic(queue)
    }
    /// Pull subscription that retains dead letters (a topic without one drops them).
    pub fn dead_letter_subscription(&self, queue: &str) -> String {
        self.dead_letter_topic(queue)
    }
    /// Cloud Run service: at most 49 characters, so the deterministic URL
    /// `https://<service>-<project number>.<region>.run.app` fits in a DNS label.
    pub fn service(&self) -> String {
        fit(&self.base, 49).trim_end_matches('-').to_owned()
    }
    /// What the names of the Cloud Run jobs start with; the [`place`](rondine::jobs::place) follows.
    pub fn jobs(&self) -> String {
        format!("{}-", self.service())
    }
    pub fn jobs_account(&self) -> String {
        fit(&format!("{}-job", self.base), 30)
    }
    /// Service account ids are 6–30 characters.
    pub fn runtime_account(&self) -> String {
        fit(&format!("{}-run", self.base), 30)
    }
    pub fn events_account(&self) -> String {
        fit(&format!("{}-ev", self.base), 30)
    }
    pub fn job(&self, schedule: &str) -> String {
        fit(&format!("{}-{}", self.base, schedule.replace('_', "-")), 500)
    }
    /// The Cloud Tasks queue for delayed messages. Deleted queue names are reserved by
    /// Cloud Tasks for about 7 days.
    pub fn tasks_queue(&self) -> String {
        fit(&format!("{}-delayed", self.base), 100)
    }
    pub fn trigger(&self) -> String {
        fit(&format!("{}-changes", self.base), 63)
    }
    /// Artifact Registry repository holding the service images.
    pub fn repository(&self) -> String {
        fit(&self.base, 63)
    }
    /// The Secret Manager secret rondine manages for a declared secret.
    pub fn secret(&self, name: &str) -> String {
        fit(&format!("{}-{name}", self.base), 255)
    }
}

#[cfg(test)]
pub(crate) fn test_target(app: &str, env: &str, name: &str) -> TargetSpec {
    TargetSpec {
        app: app.into(),
        env: env.into(),
        target: name.into(),
        region: "us-central1".into(),
        account: Some("acme-orders".into()),
        suffix: None,
        leader: true,
        vars: Default::default(),
        secret_refs: Default::default(),
        allowed_origins: Default::default(),
        data: None,
        database: Database::default(),
        lock_data: None,
        backup_days: None,
        log_days: None,
        assets: None,
        private: false,
        callees: Default::default(),
        domain: Default::default(),
        compute: Default::default(),
        cpu_idle: true,
        startup_cpu_boost: true,
    }
}

#[cfg(test)]
mod tests {
    use super::test_target as target;
    use super::*;

    #[test]
    fn a_database_of_its_own() {
        let t = target("shop", "test", "gcp-eu");
        assert_eq!(Names::new(&t).database(), "(default)");
        assert_eq!(Names::new(&TargetSpec { database: Database::Shared, ..t.clone() }).database(), "(default)");
        let own = TargetSpec { database: Database::Own, ..t };
        assert_eq!(Names::new(&own).database(), "shop-test-gcp-eu");
        let long = Names::new(&TargetSpec { app: "a".repeat(80), ..own }).database();
        assert!(long.len() == 63 && long.starts_with("aaa"), "{long}");
    }

    fn is_resource_id(s: &str, max: usize) -> bool {
        s.len() <= max
            && s.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
            && s.bytes().last().is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
            && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    }

    #[test]
    fn names_fit_limits() {
        let n = Names::new(&target("orders", "prod", "gcp-us"));
        assert_eq!(n.collection("orders"), "orders-prod-gcp-us-orders");
        assert_eq!(n.outbox(), "orders-prod-gcp-us--outbox");
        assert_eq!(n.service(), "orders-prod-gcp-us");
        assert_eq!(n.topic("render-invoice"), "orders-prod-gcp-us-render-invoice");
        assert_eq!(n.dead_letter_topic("render-invoice"), "orders-prod-gcp-us-render-invoice-dlq");
        assert_eq!(n.job("expire_abandoned"), "orders-prod-gcp-us-expire-abandoned");
        assert_eq!(n.secret("STRIPE_KEY"), "orders-prod-gcp-us-STRIPE_KEY");
        let b = n.bucket("invoices", "acme-orders", "us-central1");
        assert!(b.starts_with("orders-prod-gcp-us-invoices-") && b.len() <= 63, "{b}");
        assert_eq!(b, n.bucket("invoices", "acme-orders", "us-central1"), "deterministic");
        assert_ne!(b, n.bucket("invoices", "other-project", "us-central1"));

        // long names: every id stays within its service's limit and character set
        let long = Names::new(&target("a-very-long-application-name", "staging-europe", "gcp-europe-west-primary"));
        assert!(is_resource_id(&long.service(), 49), "{}", long.service());
        assert!(is_resource_id(&long.runtime_account(), 30) && long.runtime_account().len() >= 6, "{}", long.runtime_account());
        assert!(is_resource_id(&long.events_account(), 30), "{}", long.events_account());
        assert_ne!(long.runtime_account(), long.events_account());
        assert!(is_resource_id(&long.trigger(), 63), "{}", long.trigger());
        assert!(is_resource_id(&long.repository(), 63));
        assert!(is_resource_id(&long.tasks_queue(), 100));
        let lb = long.bucket("invoices", "p", "r");
        assert!(lb.len() <= 63 && is_resource_id(&lb, 63), "{lb}");
        assert_eq!(fit(&"x".repeat(100), 64).len(), 64);
    }

    #[test]
    fn project_is_required() {
        let mut t = target("orders", "prod", "gcp-us");
        assert_eq!(t.project().unwrap(), "acme-orders");
        t.account = None;
        assert!(t.project().unwrap_err().message().contains(".project("));
    }

    #[test]
    fn a_default_for_this_cloud_wins() {
        use rondine::app::Cloud;
        let app = rondine::App::new("search").var_or("MB", "1").var_or("SAME", "2").var_on(Cloud::Aws, "MB", "300").var_on(Cloud::Azure, "MB", "200").var_on(Cloud::Gcp, "MB", "100").var_on(Cloud::Cloudflare, "MB", "32");
        let m = ManifestSpec::from_manifest(&app.manifest()).unwrap();
        let defaults: Vec<_> = m.vars.iter().map(|v| v.default.as_deref().unwrap()).collect();
        assert_eq!(defaults, ["100", "2"]);
    }
}
