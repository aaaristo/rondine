//! What to provision: the app manifest (as the deploy crate describes it) and one target.

use serde::Deserialize;
use sha2::{Digest, Sha256};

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

pub use rondine::jobs::JobSpec;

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

impl ManifestSpec {
    /// The addresses that this target sends emails from by its cloud's own service.
    pub(crate) fn senders(&self, vars: &std::collections::BTreeMap<String, String>) -> Vec<String> {
        let settings: Vec<String> = self.emails.iter().filter_map(|e| self.setting(vars, &e.var)).collect();
        rondine::email::senders(settings.iter().map(String::as_str))
    }
    fn setting(&self, vars: &std::collections::BTreeMap<String, String>, var: &str) -> Option<String> {
        vars.get(var).or(self.vars.iter().find(|v| v.name == var).and_then(|v| v.default.as_ref())).cloned()
    }
    /// The mailboxes that this target receives emails for, each with its address.
    pub(crate) fn receives(&self, vars: &std::collections::BTreeMap<String, String>) -> Vec<(String, String)> {
        rondine::mailbox::addresses(&self.mailboxes, |v| self.setting(vars, v))
    }
    pub fn from_json(v: &serde_json::Value) -> rondine::Result<Self> {
        serde_json::from_value(rondine::app::manifest_on(v, rondine::app::Cloud::Aws)).map_err(|e| rondine::Error::invalid(format!("unexpected manifest: {e}")))
    }

    pub fn from_manifest(m: &rondine::app::Manifest) -> rondine::Result<Self> {
        Self::from_json(&serde_json::to_value(m)?)
    }
}

/// One AWS target in one environment.
#[derive(Debug, Clone)]
pub struct TargetSpec {
    pub app: String,
    pub env: String,
    pub target: String,
    pub region: String,
    /// The account the target declares; the provisioner refuses to touch any other.
    pub account: Option<String>,
    pub suffix: Option<String>,
    /// Whether `run = once_globally` schedules are deployed here.
    pub leader: bool,
    /// Variable values the environment sets (defaults fill in the rest).
    pub vars: std::collections::BTreeMap<String, String>,
    /// Secrets this target takes from an existing secret instead of a managed one (name or ARN).
    pub secret_refs: std::collections::BTreeMap<String, String>,
    /// Websites that may call the API from a browser and use presigned URLs (CORS).
    pub allowed_origins: Vec<String>,
    /// The restored copy of the tables in use, as [`rondine::restore::copy_name`]; `None` for the
    /// original ones.
    pub data: Option<String>,
    /// The data lock, which makes `down` refuse to delete data: `Some(true)` puts it on,
    /// `Some(false)` takes it off, `None` leaves it as it is.
    pub lock_data: Option<bool>,
    /// Days of backups to keep: 0 turns them off, `None` leaves them as they are.
    pub backup_days: Option<u32>,
    /// Days to keep logs; `None` leaves that as it is.
    pub log_days: Option<u32>,
    /// The web app's static files; uploaded before the app switches to them.
    pub assets: Option<std::sync::Arc<rondine::assets::AssetSet>>,
    /// Memory and scaling of the function.
    pub compute: rondine::compute::Compute,
    /// Only apps that declare a call to this one can reach it.
    pub private: bool,
    /// Where called apps run, if not in the environment and target with this one's names.
    pub callees: std::collections::BTreeMap<String, rondine::calls::Callee>,
    /// The app's own domain as the deployed app is told about it, and whether it requires the secret header
    /// (see [`rondine::front`]).
    pub domain: rondine::front::Deployed,
}

fn hash6(s: &str) -> String {
    Sha256::digest(s.as_bytes()).iter().take(3).map(|b| format!("{b:02x}")).collect()
}

/// Shortens `name` to `max` characters, keeping it unique with a hash suffix.
pub(crate) fn fit(name: &str, max: usize) -> String {
    if name.len() <= max {
        return name.to_owned();
    }
    format!("{}-{}", name[..max - 7].trim_end_matches('-'), hash6(name))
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
            ..self.clone()
        }
    }

    /// The apps this one calls that Rondine deployed, with their targets.
    pub(crate) fn deployed_callees(&self, calls: &[String]) -> Vec<(String, TargetSpec)> {
        let at = |name: &String| self.callees.get(name).cloned().unwrap_or_default();
        calls.iter().filter(|c| at(c).url.is_none()).map(|c| (c.clone(), self.callee(c, &at(c)))).collect()
    }
}

/// Deterministic physical names. Together with the tags they are the deployment state.
#[derive(Debug, Clone)]
pub struct Names {
    pub base: String,
    data: Option<String>,
}

impl Names {
    pub fn new(t: &TargetSpec) -> Self {
        let mut base = format!("{}-{}-{}", t.app, t.env, t.target);
        if let Some(s) = &t.suffix {
            base = format!("{base}-{s}");
        }
        Names { base, data: t.data.clone() }
    }
    /// The prefix of the names of restored copies. Logical names never contain `--`.
    pub(crate) fn copies(&self) -> String {
        format!("{}--", self.base)
    }
    pub fn table(&self, logical: &str) -> String {
        let of = self.data.as_ref().map(|d| format!("-{d}-")).unwrap_or_default();
        let base = if of.is_empty() { format!("{}-", self.base) } else { format!("{}-{of}", self.base) };
        fit(&format!("{base}{logical}"), 255)
    }
    /// S3 names are global across all accounts, so they also carry a hash of account and region.
    pub fn bucket(&self, logical: &str, account: &str, region: &str) -> String {
        let h = hash6(&format!("{account}/{region}/{}/{logical}", self.base));
        format!("{}-{h}", fit(&format!("{}-{logical}", self.base), 63 - 7))
    }
    pub fn queue(&self, logical: &str) -> String {
        fit(&format!("{}-{logical}", self.base), 80 - 4) // room for "-dlq"
    }
    pub fn function(&self) -> String {
        fit(&self.base, 64)
    }
    pub fn role(&self) -> String {
        fit(&format!("{}-fn", self.base), 64)
    }
    pub fn scheduler_role(&self) -> String {
        fit(&format!("{}-sched", self.base), 64)
    }
    /// The cluster, the registry and the task definition of the jobs.
    pub fn jobs(&self) -> String {
        fit(&self.base, 200)
    }
    /// The task definition for jobs on a base image. No name of an app has `_`, so it can't be another app's.
    pub fn jobs_on(&self, base: Option<&str>) -> String {
        crate::jobs::family(&self.jobs(), base.map(rondine::jobs::base_key).as_deref())
    }
    pub fn jobs_role(&self) -> String {
        fit(&format!("{}-jobs", self.base), 64)
    }
    /// The rule of SES for the app's mailboxes.
    pub fn mail_rule(&self) -> String {
        fit(&format!("{}-mail", self.base), 64)
    }
    pub fn schedule_group(&self) -> String {
        fit(&self.base, 64)
    }
    pub fn schedule(&self, name: &str) -> String {
        fit(name, 64)
    }
    /// The Secrets Manager secret rondine manages for a declared secret.
    pub fn secret(&self, name: &str) -> String {
        format!("rondine/{}/{name}", self.base)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_fit_limits() {
        let t = TargetSpec {
            app: "orders".into(),
            env: "prod".into(),
            target: "aws-eu".into(),
            region: "eu-west-1".into(),
            account: None,
            suffix: None,
            leader: true,
            vars: Default::default(),
            secret_refs: Default::default(),
            allowed_origins: Default::default(),
            data: None,
            lock_data: None,
            backup_days: None,
            log_days: None,
            assets: None,
            private: false,
            callees: Default::default(),
            domain: Default::default(),
            compute: Default::default(),
        };
        let n = Names::new(&t);
        assert_eq!(n.secret("WEBHOOK_TOKEN"), "rondine/orders-prod-aws-eu/WEBHOOK_TOKEN");
        assert_eq!(n.table("orders"), "orders-prod-aws-eu-orders");
        let b = n.bucket("invoices", "111111111111", "eu-west-1");
        assert!(b.starts_with("orders-prod-aws-eu-invoices-") && b.len() <= 63, "{b}");
        assert_eq!(b, n.bucket("invoices", "111111111111", "eu-west-1"), "deterministic");
        assert_ne!(b, n.bucket("invoices", "222222222222", "eu-west-1"));
        let long = fit(&"x".repeat(100), 64);
        assert_eq!(long.len(), 64);
    }

    #[test]
    fn a_default_for_this_cloud_wins() {
        use rondine::app::Cloud;
        let app = rondine::App::new("search").var_or("MB", "1").var_or("SAME", "2").var_on(Cloud::Aws, "MB", "300").var_on(Cloud::Azure, "MB", "200").var_on(Cloud::Gcp, "MB", "100").var_on(Cloud::Cloudflare, "MB", "32");
        let m = ManifestSpec::from_manifest(&app.manifest()).unwrap();
        let defaults: Vec<_> = m.vars.iter().map(|v| v.default.as_deref().unwrap()).collect();
        assert_eq!(defaults, ["300", "2"]);
    }
}
