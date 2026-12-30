use crate::rest::base_url;
use std::collections::{BTreeSet, HashMap};

/// API endpoints. Production uses the Google APIs; the standard emulator variables
/// (`FIRESTORE_EMULATOR_HOST`, `PUBSUB_EMULATOR_HOST`, `STORAGE_EMULATOR_HOST`) redirect
/// individual services.
#[derive(Debug, Clone)]
pub struct Endpoints {
    pub firestore: String,
    pub pubsub: String,
    /// JSON API base for Cloud Storage.
    pub storage: String,
    /// Base of signed URLs (`https://storage.googleapis.com` in production).
    pub storage_public: String,
    pub secretmanager: String,
    pub cloudtasks: String,
    pub iamcredentials: String,
    /// Where Google's OIDC signing keys (JWKS) are published.
    pub google_certs: String,
}

impl Default for Endpoints {
    fn default() -> Self {
        Endpoints {
            firestore: "https://firestore.googleapis.com".into(),
            pubsub: "https://pubsub.googleapis.com".into(),
            storage: "https://storage.googleapis.com".into(),
            storage_public: "https://storage.googleapis.com".into(),
            secretmanager: "https://secretmanager.googleapis.com".into(),
            cloudtasks: "https://cloudtasks.googleapis.com".into(),
            iamcredentials: "https://iamcredentials.googleapis.com".into(),
            google_certs: "https://www.googleapis.com/oauth2/v3/certs".into(),
        }
    }
}

impl Endpoints {
    /// Defaults with the emulator variables applied.
    pub fn from_env() -> Self {
        let mut e = Endpoints::default();
        if let Ok(h) = std::env::var("FIRESTORE_EMULATOR_HOST") {
            e.firestore = base_url(&h);
        }
        if let Ok(h) = std::env::var("PUBSUB_EMULATOR_HOST") {
            e.pubsub = base_url(&h);
        }
        if let Ok(h) = std::env::var("STORAGE_EMULATOR_HOST") {
            e.storage = base_url(&h);
            e.storage_public = e.storage.clone();
        }
        e
    }

    /// Whether any service points at an emulator (then no real credentials are used).
    pub fn emulated(&self) -> bool {
        [&self.firestore, &self.pubsub, &self.storage].iter().any(|u| u.starts_with("http://"))
    }
}

/// Logical name → physical resource, delivered by the provisioner as environment variables.
/// This is the bindings contract: any generator (built-in or custom) must set these.
///
/// | variable | meaning |
/// |---|---|
/// | `RONDINE_REGION`, `RONDINE_TARGET` | origin of writes, target name |
/// | `RONDINE_GCP_PROJECT` | project id (falls back to `GOOGLE_CLOUD_PROJECT`) |
/// | `RONDINE_GCP_LOCATION` | the service's region, for models on Vertex AI (unset: the app uses none) |
/// | `RONDINE_FIRESTORE_DATABASE` | database id, default `(default)` |
/// | `RONDINE_TABLE_<NAME>` | Firestore collection id of a logical table |
/// | `RONDINE_BUCKET_<NAME>` | Cloud Storage bucket |
/// | `RONDINE_QUEUE_<NAME>` | Pub/Sub topic (`projects/p/topics/t`) |
/// | `RONDINE_DEADLETTER_<NAME>` | its dead-letter topic |
/// | `RONDINE_SECRET_<NAME>` | Secret Manager version (`projects/p/secrets/s/versions/latest`) |
/// | `RONDINE_OUTBOX` | collection id of the change-feed outbox (unset: no change feed) |
/// | `RONDINE_OPERATE` | collection id of the tickets that let the `rondine` command operate the app |
/// | `RONDINE_CHANGE_TABLES` | comma-separated logical tables that feed the outbox (unset: all) |
/// | `RONDINE_TASKS_QUEUE` | Cloud Tasks queue for delayed messages (`projects/p/locations/r/queues/q`) |
/// | `RONDINE_JOBS` | the start of the addresses of the Cloud Run jobs, one per size (`https://run.googleapis.com/v2/projects/p/locations/r/jobs/app-`) |
/// | `RONDINE_SERVICE_URL` | the service's own URL (target of delayed messages) |
/// | `RONDINE_SERVICE_ACCOUNT` | the service's own service account (signs URLs via IAM `signBlob`) |
/// | `RONDINE_EVENTS_INVOKER` | service account whose OIDC tokens internal deliveries must carry |
/// | `RONDINE_EVENTS_AUDIENCE` | comma-separated accepted token audiences (default: the service URL) |
///
/// `<NAME>` is the logical name upper-cased with `-` as `_`.
#[derive(Debug, Clone, Default)]
pub struct Bindings {
    pub region: String,
    pub target: String,
    pub project: String,
    pub location: Option<String>,
    pub database: String,
    pub tables: HashMap<String, String>,
    pub buckets: HashMap<String, String>,
    pub queues: HashMap<String, String>,
    pub dead_letters: HashMap<String, String>,
    /// Secret name → Secret Manager version resource name. Never the value.
    pub secrets: HashMap<String, String>,
    pub outbox: Option<String>,
    /// Logical tables whose writes go to the outbox; `None` means every table.
    pub change_tables: Option<BTreeSet<String>>,
    pub tasks_queue: Option<String>,
    /// Collection with the tickets of [`rondine::operate`].
    pub operate: Option<String>,
    pub service_url: Option<String>,
    pub service_account: Option<String>,
    pub events_invoker: Option<String>,
    pub events_audience: Vec<String>,
    pub jobs: Option<String>,
    pub endpoints: Endpoints,
}

/// `render-invoice` → `RENDER_INVOICE`.
pub fn env_key(logical: &str) -> String {
    logical.to_uppercase().replace('-', "_")
}

fn logical(key: &str) -> String {
    key.to_lowercase().replace('_', "-")
}

fn not_bound(kind: &str, logical: &str, var: &str) -> rondine::Error {
    rondine::Error::internal(format!("no binding for {kind} `{logical}` (RONDINE_{var}_{})", env_key(logical)))
}

impl Bindings {
    /// Reads the variables in the table above from the process environment.
    pub fn from_env() -> Self {
        Self::from_vars(std::env::vars())
    }

    /// Like [`Bindings::from_env`] from any list of variables (endpoints still come from the
    /// process environment).
    pub fn from_vars(vars: impl IntoIterator<Item = (String, String)>) -> Self {
        let vars: HashMap<String, String> = vars.into_iter().collect();
        let get = |k: &str| vars.get(k).filter(|v| !v.is_empty()).cloned();
        let mut b = Bindings {
            region: get("RONDINE_REGION").unwrap_or_else(|| "gcp".to_owned()),
            target: get("RONDINE_TARGET").unwrap_or_else(|| "gcp".to_owned()),
            project: get("RONDINE_GCP_PROJECT").or_else(|| get("GOOGLE_CLOUD_PROJECT")).unwrap_or_default(),
            location: get("RONDINE_GCP_LOCATION"),
            database: get("RONDINE_FIRESTORE_DATABASE").unwrap_or_else(|| "(default)".to_owned()),
            outbox: get("RONDINE_OUTBOX"),
            change_tables: get("RONDINE_CHANGE_TABLES")
                .map(|v| v.split(',').map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()).collect()),
            tasks_queue: get("RONDINE_TASKS_QUEUE"),
            jobs: get(crate::jobs::JOBS_VAR),
            operate: get("RONDINE_OPERATE"),
            service_url: get("RONDINE_SERVICE_URL"),
            service_account: get("RONDINE_SERVICE_ACCOUNT"),
            events_invoker: get("RONDINE_EVENTS_INVOKER"),
            events_audience: get("RONDINE_EVENTS_AUDIENCE")
                .map(|v| v.split(',').map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()).collect())
                .unwrap_or_default(),
            endpoints: Endpoints::from_env(),
            ..Default::default()
        };
        if b.events_audience.is_empty() {
            b.events_audience.extend(b.service_url.clone());
        }
        for (k, v) in vars {
            if let Some(n) = k.strip_prefix("RONDINE_TABLE_") {
                b.tables.insert(n.to_owned(), v);
            } else if let Some(n) = k.strip_prefix("RONDINE_BUCKET_") {
                b.buckets.insert(n.to_owned(), v);
            } else if let Some(n) = k.strip_prefix("RONDINE_QUEUE_") {
                b.queues.insert(n.to_owned(), v);
            } else if let Some(n) = k.strip_prefix("RONDINE_DEADLETTER_") {
                b.dead_letters.insert(n.to_owned(), v);
            } else if let Some(n) = k.strip_prefix("RONDINE_SECRET_") {
                b.secrets.insert(n.to_owned(), v);
            }
        }
        b
    }

    /// Bindings where physical names are `prefix + logical name` (tests and emulators).
    /// Topics are `projects/<project>/topics/<prefix><queue>`, dead letters `...-dlq`.
    pub fn prefixed(region: &str, project: &str, prefix: &str, tables: &[&str], buckets: &[&str], queues: &[&str]) -> Self {
        let topic = |q: &str| format!("projects/{project}/topics/{prefix}{q}");
        Bindings {
            region: region.to_owned(),
            target: region.to_owned(),
            project: project.to_owned(),
            database: "(default)".to_owned(),
            tables: tables.iter().map(|t| (env_key(t), format!("{prefix}{t}"))).collect(),
            buckets: buckets.iter().map(|b| (env_key(b), format!("{prefix}{b}"))).collect(),
            queues: queues.iter().map(|q| (env_key(q), topic(q))).collect(),
            dead_letters: queues.iter().map(|q| (env_key(q), format!("{}-dlq", topic(q)))).collect(),
            outbox: Some(format!("{prefix}-outbox")),
            endpoints: Endpoints::from_env(),
            ..Default::default()
        }
    }

    pub fn table(&self, logical: &str) -> rondine::Result<&str> {
        self.tables.get(&env_key(logical)).map(String::as_str).ok_or_else(|| not_bound("table", logical, "TABLE"))
    }

    pub fn bucket(&self, logical: &str) -> rondine::Result<&str> {
        self.buckets.get(&env_key(logical)).map(String::as_str).ok_or_else(|| not_bound("bucket", logical, "BUCKET"))
    }

    pub fn topic(&self, logical: &str) -> rondine::Result<&str> {
        self.queues.get(&env_key(logical)).map(String::as_str).ok_or_else(|| not_bound("queue", logical, "QUEUE"))
    }

    pub fn dead_letter(&self, logical: &str) -> Option<&str> {
        self.dead_letters.get(&env_key(logical)).map(String::as_str)
    }

    /// Collection id → logical table name.
    pub fn logical_table(&self, collection: &str) -> Option<String> {
        self.tables.iter().find(|(_, c)| c.as_str() == collection).map(|(k, _)| logical(k))
    }

    /// Physical bucket → logical bucket (for Cloud Storage's messages about new files).
    pub fn logical_bucket(&self, physical: &str) -> Option<String> {
        self.buckets.iter().find(|(_, b)| b.as_str() == physical).map(|(k, _)| logical(k))
    }

    /// Whether writes to this logical table go to the outbox.
    pub fn feeds_changes(&self, logical_table: &str) -> bool {
        self.outbox.is_some() && self.change_tables.as_ref().is_none_or(|t| t.contains(logical_table))
    }

    /// `projects/<p>/databases/<db>/documents`
    pub fn documents_root(&self) -> String {
        format!("projects/{}/databases/{}/documents", self.project, self.database)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_contract() {
        let vars = [
            ("RONDINE_REGION", "gcp-us"),
            ("RONDINE_GCP_PROJECT", "acme"),
            ("RONDINE_TABLE_RN_ITEMS", "orders-prod-gcp-us-rn-items"),
            ("RONDINE_QUEUE_RENDER_INVOICE", "projects/acme/topics/x"),
            ("RONDINE_DEADLETTER_RENDER_INVOICE", "projects/acme/topics/x-dlq"),
            ("RONDINE_SECRET_STRIPE_KEY", "projects/acme/secrets/s/versions/latest"),
            ("RONDINE_SERVICE_URL", "https://svc-123.us-central1.run.app"),
            ("RONDINE_OUTBOX", "orders-prod-gcp-us--outbox"),
            ("RONDINE_CHANGE_TABLES", "rn-items"),
            ("RONDINE_TASKS_QUEUE", "projects/acme/locations/us-central1/queues/q"),
        ];
        let b = Bindings::from_vars(vars.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        assert_eq!(b.region, "gcp-us");
        assert_eq!(b.database, "(default)");
        assert_eq!(b.table("rn-items").unwrap(), "orders-prod-gcp-us-rn-items");
        assert_eq!(b.logical_table("orders-prod-gcp-us-rn-items").as_deref(), Some("rn-items"));
        assert_eq!(b.topic("render-invoice").unwrap(), "projects/acme/topics/x");
        assert_eq!(b.dead_letter("render-invoice"), Some("projects/acme/topics/x-dlq"));
        assert_eq!(b.secrets["STRIPE_KEY"], "projects/acme/secrets/s/versions/latest");
        assert_eq!(b.events_audience, ["https://svc-123.us-central1.run.app"]);
        assert!(b.feeds_changes("rn-items") && !b.feeds_changes("rn-seen"));
        assert!(b.tasks_queue.is_some() && b.tables.len() == 1, "RONDINE_TASKS_QUEUE is not a table");
        assert!(b.table("nope").unwrap_err().message().contains("RONDINE_TABLE_NOPE"));
    }
}
