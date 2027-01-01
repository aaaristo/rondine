//! What to provision: the app manifest (as the deploy crate describes it), one target, and
//! the deterministic physical names that, with the ownership tags, are the deployment state.

use crate::util::sha256_hex;
use serde::Deserialize;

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
        serde_json::from_value(rondine::app::manifest_on(v, rondine::app::Cloud::Azure)).map_err(|e| rondine::Error::invalid(format!("unexpected manifest: {e}")))
    }

    pub fn from_manifest(m: &rondine::app::Manifest) -> rondine::Result<Self> {
        Self::from_json(&serde_json::to_value(m)?)
    }

    /// The schedules that run on a target: `every_region` everywhere, `once_globally` on the leader.
    pub fn schedules_for(&self, t: &TargetSpec) -> Vec<&ScheduleSpec> {
        self.schedules.iter().filter(|s| s.run == "every_region" || t.leader).collect()
    }
}

/// Where log lines go.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Logs {
    /// This target's own Application Insights component.
    #[default]
    Managed,
    /// An existing component, by its resource ID. Never changed or deleted.
    Existing(String),
    Off,
}

/// One Azure target in one environment.
#[derive(Debug, Clone)]
pub struct TargetSpec {
    pub app: String,
    pub env: String,
    pub target: String,
    /// Azure region, e.g. `westeurope`.
    pub region: String,
    /// The subscription the target declares (required); the provisioner refuses any other.
    pub account: Option<String>,
    /// The Entra ID tenant the subscription belongs to, if declared.
    pub tenant: Option<String>,
    pub suffix: Option<String>,
    /// Whether `run = once_globally` schedules are deployed here.
    pub leader: bool,
    /// Variable values the environment sets (defaults fill in the rest).
    pub vars: std::collections::BTreeMap<String, String>,
    /// Secrets this target takes from an existing Key Vault secret (name in the target's vault,
    /// or a secret URI) instead of a managed one.
    pub secret_refs: std::collections::BTreeMap<String, String>,
    /// Websites that may call the API from a browser and use presigned URLs (CORS).
    pub allowed_origins: Vec<String>,
    /// The restored copy of the tables in use, as [`rondine::restore::copy_name`]; `None` for the
    /// original ones.
    pub data: Option<String>,
    /// When that copy was ready (RFC 3339): its change feed is read from then on.
    pub data_since: Option<String>,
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
    /// Private through this Entra ID app registration (a name or a client ID) instead of function keys.
    pub app_registration: Option<String>,
    pub logs: Logs,
    /// Where called apps run, if not in the environment and target with this one's names.
    pub callees: std::collections::BTreeMap<String, rondine::calls::Callee>,
    /// The app's own domain as the deployed app is told about it, and whether it requires the secret header
    /// (see [`rondine::front`]).
    pub domain: rondine::front::Deployed,
}

pub(crate) fn hash(s: &str, chars: usize) -> String {
    sha256_hex(s.as_bytes())[..chars].to_owned()
}

/// Shortens `name` to `max` characters, keeping it unique with a hash suffix.
pub(crate) fn fit(name: &str, max: usize) -> String {
    if name.len() <= max {
        return name.to_owned();
    }
    format!("{}-{}", name[..max - 7].trim_end_matches('-'), hash(name, 6))
}

/// Lowercase `[a-z0-9-]` without `--` or edge hyphens (DNS-style names).
fn dns(s: &str) -> String {
    let mapped: String = s.to_lowercase().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '-' }).collect();
    mapped.split('-').filter(|p| !p.is_empty()).collect::<Vec<_>>().join("-")
}

fn alnum(s: &str) -> String {
    s.chars().filter(char::is_ascii_alphanumeric).collect::<String>().to_lowercase()
}

impl TargetSpec {
    /// The target of an app this one calls, to derive its names from.
    /// The apps in `calls` that Rondine deploys, and where.
    pub(crate) fn deployed_callees(&self, calls: &[String]) -> Vec<(String, TargetSpec)> {
        let at = |name: &String| self.callees.get(name).cloned().unwrap_or_default();
        calls.iter().filter(|c| at(c).url.is_none()).map(|c| (c.clone(), self.callee(c, &at(c)))).collect()
    }

    pub(crate) fn callee(&self, app: &str, at: &rondine::calls::Callee) -> TargetSpec {
        TargetSpec {
            app: app.to_owned(),
            env: at.env.clone().unwrap_or_else(|| self.env.clone()),
            target: at.target.clone().unwrap_or_else(|| self.target.clone()),
            suffix: at.suffix.clone(),
            data: None,
            data_since: None,
            ..self.clone()
        }
    }
}

/// Deterministic physical names within Azure's limits. Names that are global across Azure
/// (storage accounts, Cosmos DB accounts, key vaults, function apps) carry a hash of the
/// subscription and target, so two subscriptions never compete for one name.
#[derive(Debug, Clone)]
pub struct Names {
    pub base: String,
    subscription: String,
    data: Option<String>,
}

/// The blob container Flex Consumption deploys packages from.
pub const DEPLOYMENT_CONTAINER: &str = "rondine-deployment";
/// The Cosmos DB container the change feed trigger keeps its leases in.
pub const LEASE_CONTAINER: &str = "rondine-leases";

impl Names {
    pub fn new(t: &TargetSpec) -> Self {
        let mut base = format!("{}-{}-{}", t.app, t.env, t.target);
        if let Some(s) = &t.suffix {
            base = format!("{base}-{s}");
        }
        Names { base, data: t.data.clone(), subscription: t.account.clone().unwrap_or_default() }
    }

    fn global_hash(&self, kind: &str, chars: usize) -> String {
        hash(&format!("{}/{}/{kind}", self.subscription, self.base), chars)
    }

    /// One resource group per app, environment and target (1-90 characters).
    pub fn resource_group(&self) -> String {
        fit(&format!("rn-{}", self.base), 90)
    }
    /// Storage account: 3-24 lowercase letters and digits, globally unique.
    pub fn storage_account(&self) -> String {
        let mut stem = alnum(&self.base);
        stem.truncate(14);
        format!("rn{stem}{}", self.global_hash("storage", 8))
    }
    /// Cosmos DB account: 3-44 lowercase letters, digits and hyphens, globally unique.
    pub fn cosmos_account(&self) -> String {
        let kind = self.data.as_ref().map_or("cosmos".to_owned(), |d| format!("cosmos/{d}"));
        format!("{}-{}", fit(&dns(&self.base), 44 - 9), self.global_hash(&kind, 8))
    }
    /// One database per app.
    pub fn database(&self, app: &str) -> String {
        app.to_owned()
    }
    /// One container per logical table (logical names are valid container ids).
    pub fn container(&self, logical: &str) -> String {
        logical.to_owned()
    }
    /// Key Vault: 3-24 letters, digits and hyphens, starting with a letter, globally unique.
    pub fn key_vault(&self) -> String {
        let mut stem = alnum(&self.base);
        stem.truncate(14);
        format!("kv{stem}{}", self.global_hash("vault", 8))
    }
    /// Function app: 2-60 letters, digits and hyphens; its host name is global.
    pub fn function_app(&self) -> String {
        format!("{}-{}", fit(&dns(&self.base), 60 - 9), self.global_hash("site", 8))
    }
    /// Flex Consumption plan (1-40 characters).
    pub fn plan(&self) -> String {
        fit(&format!("{}-plan", self.base), 40)
    }
    /// The Log Analytics workspace (4-63 characters) and the Application Insights component on it.
    pub fn logs(&self) -> String {
        format!("{}-logs", fit(&dns(&self.base), 63 - 5))
    }
    /// The registry for the image of the jobs: 5-50 lowercase letters and digits, globally unique.
    pub fn registry(&self) -> String {
        let mut stem = alnum(&self.base);
        stem.truncate(14);
        format!("rn{stem}{}", self.global_hash("registry", 8))
    }
    /// The Container Apps environment, and the identity that loads the image.
    pub fn jobs(&self) -> String {
        format!("{}-jobs", fit(&dns(&self.base), 32 - 5))
    }
    /// The Container Apps job for one [`place`](rondine::jobs::place) (at most 32 characters).
    pub fn job(&self, place: &str) -> String {
        format!("{}{place}", self.job_prefix())
    }
    pub fn job_prefix(&self) -> String {
        format!("{}-", fit(&dns(&self.base), 32 - 7))
    }
    /// The Event Grid topic of the storage account (3-50 characters).
    pub fn upload_topic(&self) -> String {
        format!("{}-uploads", fit(&dns(&self.base), 50 - 8))
    }
    /// The subscription of an `#[on_upload]` handler (3-64 letters, digits and hyphens).
    pub fn upload_subscription(&self, handler: &str) -> String {
        format!("rondine-{}", fit(&dns(handler), 64 - 8))
    }
    /// A logical bucket's blob container (logical names fit the 3-63 limit).
    pub fn blob_container(&self, logical: &str) -> String {
        logical.to_owned()
    }
    /// A logical queue's storage queue; its dead letters go to `<queue>-poison`.
    pub fn queue(&self, logical: &str) -> String {
        logical.to_owned()
    }
    /// A Key Vault secret name for a declared secret (`[0-9a-zA-Z-]`, so `_` becomes `-`).
    pub fn secret(&self, name: &str) -> String {
        name.replace('_', "-")
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn target() -> TargetSpec {
        TargetSpec {
            app: "orders".into(),
            env: "prod".into(),
            target: "azure-eu".into(),
            region: "westeurope".into(),
            account: Some("00000000-0000-0000-0000-000000000001".into()),
            tenant: None,
            suffix: None,
            leader: true,
            vars: Default::default(),
            secret_refs: Default::default(),
            allowed_origins: Default::default(),
            data: None,
            data_since: None,
            lock_data: None,
            backup_days: None,
            log_days: None,
            assets: None,
            private: false,
            app_registration: None,
            logs: Logs::Managed,
            callees: Default::default(),
            domain: Default::default(),
            compute: Default::default(),
        }
    }

    fn valid_dns(name: &str, min: usize, max: usize, hyphens: bool) -> bool {
        (min..=max).contains(&name.len())
            && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || (hyphens && c == '-'))
            && !name.starts_with('-')
            && !name.ends_with('-')
            && !name.contains("--")
    }

    #[test]
    fn names_fit_azure_limits() {
        let mut t = target();
        for app in ["orders", "a-very-long-application-name-that-is-40c"] {
            for env in ["prod", "pr-12345-with-a-long-branch-name"] {
                t.app = app.into();
                t.env = env.into();
                let n = Names::new(&t);
                assert!(n.resource_group().len() <= 90);
                assert!(valid_dns(&n.storage_account(), 3, 24, false), "{}", n.storage_account());
                assert!(valid_dns(&n.cosmos_account(), 3, 44, true), "{}", n.cosmos_account());
                let kv = n.key_vault();
                assert!(valid_dns(&kv, 3, 24, true) && kv.starts_with(|c: char| c.is_ascii_lowercase()), "{kv}");
                assert!(valid_dns(&n.function_app(), 2, 60, true), "{}", n.function_app());
                assert!(n.plan().len() <= 40);
                assert!(valid_dns(&n.registry(), 5, 50, false) && valid_dns(&n.jobs(), 2, 32, true));
                assert!(["medium", "m0a1b2"].iter().all(|p| valid_dns(&n.job(p), 2, 32, true)), "{}", n.job_prefix());
                assert!(valid_dns(&n.logs(), 4, 63, true), "{}", n.logs());
            }
        }
        let n = Names::new(&target());
        assert_eq!(n.resource_group(), "rn-orders-prod-azure-eu");
        assert_eq!(n.storage_account(), Names::new(&target()).storage_account(), "deterministic");
        let mut other = target();
        other.account = Some("00000000-0000-0000-0000-000000000002".into());
        assert_ne!(n.storage_account(), Names::new(&other).storage_account(), "global names differ per subscription");
        assert_eq!(n.secret("WEBHOOK_TOKEN"), "WEBHOOK-TOKEN");
        assert_eq!(fit(&"x".repeat(100), 64).len(), 64);
    }

    #[test]
    fn a_default_for_this_cloud_wins() {
        use rondine::app::Cloud;
        let app = rondine::App::new("search").var_or("MB", "1").var_or("SAME", "2").var_on(Cloud::Aws, "MB", "300").var_on(Cloud::Azure, "MB", "200").var_on(Cloud::Gcp, "MB", "100").var_on(Cloud::Cloudflare, "MB", "32");
        let m = ManifestSpec::from_manifest(&app.manifest()).unwrap();
        let defaults: Vec<_> = m.vars.iter().map(|v| v.default.as_deref().unwrap()).collect();
        assert_eq!(defaults, ["200", "2"]);
    }
}
