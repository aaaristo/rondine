use std::collections::HashMap;

/// Logical name → physical resource, delivered by the provisioner as environment variables.
/// This is the bindings contract: any generator (built-in or custom) must set these.
#[derive(Debug, Clone, Default)]
pub struct Bindings {
    /// Region label used as the origin of writes (the target name, e.g. `aws-eu`).
    pub region: String,
    pub target: String,
    /// Logical table → DynamoDB table name.
    pub tables: HashMap<String, String>,
    /// Logical bucket → S3 bucket name.
    pub buckets: HashMap<String, String>,
    /// Logical queue → SQS queue URL.
    pub queues: HashMap<String, String>,
    /// Secret name → Secrets Manager secret ID (name or ARN). Never the value.
    pub secrets: HashMap<String, String>,
}

/// `render-invoice` → `RENDER_INVOICE`.
pub fn env_key(logical: &str) -> String {
    logical.to_uppercase().replace('-', "_")
}

impl Bindings {
    /// Reads `RONDINE_REGION`, `RONDINE_TARGET` and one variable per resource:
    /// `RONDINE_TABLE_<NAME>`, `RONDINE_BUCKET_<NAME>`, `RONDINE_QUEUE_<NAME>` (a queue URL)
    /// and `RONDINE_SECRET_<NAME>` (a Secrets Manager secret ID),
    /// where `<NAME>` is the logical name upper-cased with `-` as `_`.
    pub fn from_env() -> Self {
        let mut b = Bindings {
            region: std::env::var("RONDINE_REGION").unwrap_or_else(|_| "aws".to_owned()),
            target: std::env::var("RONDINE_TARGET").unwrap_or_else(|_| "aws".to_owned()),
            ..Default::default()
        };
        for (k, v) in std::env::vars() {
            if let Some(n) = k.strip_prefix("RONDINE_TABLE_") {
                b.tables.insert(n.to_owned(), v);
            } else if let Some(n) = k.strip_prefix("RONDINE_BUCKET_") {
                b.buckets.insert(n.to_owned(), v);
            } else if let Some(n) = k.strip_prefix("RONDINE_QUEUE_") {
                b.queues.insert(n.to_owned(), v);
            } else if let Some(n) = k.strip_prefix("RONDINE_SECRET_") {
                b.secrets.insert(n.to_owned(), v);
            }
        }
        b
    }

    /// Bindings where physical names are `prefix + logical name` (tests and emulators).
    pub fn prefixed(region: &str, prefix: &str, tables: &[&str], buckets: &[&str], queue_urls: &[(&str, String)]) -> Self {
        Bindings {
            region: region.to_owned(),
            target: region.to_owned(),
            tables: tables.iter().map(|t| (env_key(t), format!("{prefix}{t}"))).collect(),
            buckets: buckets.iter().map(|b| (env_key(b), format!("{prefix}{b}"))).collect(),
            queues: queue_urls.iter().map(|(q, url)| (env_key(q), url.clone())).collect(),
            secrets: HashMap::new(),
        }
    }

    pub fn table(&self, logical: &str) -> rondine::Result<&str> {
        self.tables
            .get(&env_key(logical))
            .map(String::as_str)
            .ok_or_else(|| rondine::Error::internal(format!("no binding for table `{logical}` (RONDINE_TABLE_{})", env_key(logical))))
    }

    pub fn bucket(&self, logical: &str) -> rondine::Result<&str> {
        self.buckets
            .get(&env_key(logical))
            .map(String::as_str)
            .ok_or_else(|| rondine::Error::internal(format!("no binding for bucket `{logical}` (RONDINE_BUCKET_{})", env_key(logical))))
    }

    pub fn queue_url(&self, logical: &str) -> rondine::Result<&str> {
        self.queues
            .get(&env_key(logical))
            .map(String::as_str)
            .ok_or_else(|| rondine::Error::internal(format!("no binding for queue `{logical}` (RONDINE_QUEUE_{})", env_key(logical))))
    }

    /// Physical table name → logical name (for stream events).
    pub fn logical_table(&self, physical: &str) -> Option<String> {
        self.tables.iter().find(|(_, p)| p.as_str() == physical).map(|(k, _)| k.to_lowercase().replace('_', "-"))
    }

    /// Physical bucket name → logical name (for S3's messages about new files).
    pub fn logical_bucket(&self, physical: &str) -> Option<String> {
        self.buckets.iter().find(|(_, p)| p.as_str() == physical).map(|(k, _)| k.to_lowercase().replace('_', "-"))
    }

    /// Physical queue name (last segment of the URL or ARN) → logical name (for SQS events).
    pub fn logical_queue(&self, physical_name: &str) -> Option<String> {
        self.queues
            .iter()
            .find(|(_, url)| url.rsplit('/').next() == Some(physical_name))
            .map(|(k, _)| k.to_lowercase().replace('_', "-"))
    }
}

impl rondine_s3::BucketNames for Bindings {
    fn bucket(&self, logical: &str) -> rondine::Result<&str> {
        Bindings::bucket(self, logical)
    }
}
