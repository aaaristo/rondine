use std::collections::HashMap;

/// Logical name → physical resource, delivered by the provisioner as app settings
/// (environment variables). This is the bindings contract: any generator must set these.
#[derive(Debug, Clone, Default)]
pub struct Bindings {
    /// Region label used as the origin of writes (the target name, e.g. `azure-eu`).
    pub region: String,
    pub target: String,
    /// Cosmos DB account endpoint, e.g. `https://acct.documents.azure.com:443/`.
    pub cosmos_endpoint: String,
    /// Cosmos DB database holding one container per logical table.
    pub cosmos_database: String,
    /// Cosmos DB account key. Only for emulators; deployed apps use their managed identity.
    pub cosmos_key: Option<String>,
    /// Storage account name (blobs and queues).
    pub storage_account: String,
    /// Blob service endpoint; defaults to `https://<account>.blob.core.windows.net`.
    pub blob_endpoint: String,
    /// Queue service endpoint; defaults to `https://<account>.queue.core.windows.net`.
    pub queue_endpoint: String,
    /// Storage account key. Only for emulators; deployed apps use their managed identity.
    pub storage_key: Option<String>,
    /// Key Vault URI, e.g. `https://kv-name.vault.azure.net`.
    pub vault_uri: String,
    /// Logical table → Cosmos DB container.
    pub tables: HashMap<String, String>,
    /// Logical bucket → blob container.
    pub buckets: HashMap<String, String>,
    /// Logical queue → storage queue name. Dead letters go to `<name>-poison`.
    pub queues: HashMap<String, String>,
    /// Secret name → Key Vault secret name or secret URI. Never the value.
    pub secrets: HashMap<String, String>,
    /// The start of the addresses of the Container Apps jobs; the size follows.
    pub jobs: Option<String>,
    /// The app's own address, for the pieces of its fan-outs.
    pub own_url: Option<String>,
}

/// `render-invoice` → `RENDER_INVOICE`.
pub fn env_key(logical: &str) -> String {
    logical.to_uppercase().replace('-', "_")
}

fn logical_of(key: &str) -> String {
    key.to_lowercase().replace('_', "-")
}

/// Every environment variable of the contract, for documentation and checks.
pub const CONTRACT: &[(&str, &str)] = &[
    ("RONDINE_REGION", "origin label of writes (the target name)"),
    ("RONDINE_TARGET", "target name"),
    ("RONDINE_COSMOS_ENDPOINT", "Cosmos DB account endpoint"),
    ("RONDINE_COSMOS_DATABASE", "Cosmos DB database"),
    ("RONDINE_COSMOS_KEY", "optional account key (emulators only)"),
    ("RONDINE_STORAGE_ACCOUNT", "storage account name"),
    ("RONDINE_STORAGE_BLOB_ENDPOINT", "optional blob endpoint override"),
    ("RONDINE_STORAGE_QUEUE_ENDPOINT", "optional queue endpoint override"),
    ("RONDINE_STORAGE_KEY", "optional account key (emulators only)"),
    ("RONDINE_KEYVAULT_URI", "Key Vault URI"),
    ("RONDINE_TABLE_<NAME>", "Cosmos DB container of a logical table"),
    ("RONDINE_BUCKET_<NAME>", "blob container of a logical bucket"),
    ("RONDINE_QUEUE_<NAME>", "storage queue of a logical queue"),
    ("RONDINE_SECRET_<NAME>", "Key Vault secret name or URI"),
    ("RONDINE_OWN_URL", "optional; the app's own address, instead of the one in WEBSITE_HOSTNAME"),
    ("RONDINE_JOBS", "start of the addresses of the Container Apps jobs, one per size"),
];

impl Bindings {
    /// Reads the contract from the environment: `RONDINE_REGION`, `RONDINE_TARGET`, the
    /// account variables (`RONDINE_COSMOS_ENDPOINT`, `RONDINE_COSMOS_DATABASE`,
    /// `RONDINE_STORAGE_ACCOUNT`, `RONDINE_KEYVAULT_URI`, optional endpoint overrides and
    /// emulator keys) and one variable per resource: `RONDINE_TABLE_<NAME>` (container),
    /// `RONDINE_BUCKET_<NAME>` (blob container), `RONDINE_QUEUE_<NAME>` (queue) and
    /// `RONDINE_SECRET_<NAME>` (Key Vault secret name or URI), where `<NAME>` is the logical
    /// name upper-cased with `-` as `_`.
    pub fn from_env() -> Self {
        Self::from_vars(std::env::vars())
    }

    pub fn from_vars(vars: impl IntoIterator<Item = (String, String)>) -> Self {
        let mut b = Bindings::default();
        let mut blob = None;
        let mut queue = None;
        let mut own = None;
        for (k, v) in vars {
            match k.as_str() {
                "RONDINE_REGION" => b.region = v,
                "RONDINE_TARGET" => b.target = v,
                "RONDINE_COSMOS_ENDPOINT" => b.cosmos_endpoint = v,
                "RONDINE_COSMOS_DATABASE" => b.cosmos_database = v,
                "RONDINE_COSMOS_KEY" => b.cosmos_key = Some(v),
                "RONDINE_STORAGE_ACCOUNT" => b.storage_account = v,
                "RONDINE_STORAGE_BLOB_ENDPOINT" => blob = Some(v),
                "RONDINE_STORAGE_QUEUE_ENDPOINT" => queue = Some(v),
                "RONDINE_STORAGE_KEY" => b.storage_key = Some(v),
                "RONDINE_KEYVAULT_URI" => b.vault_uri = v,
                crate::jobs::JOBS_VAR => b.jobs = Some(v),
                "RONDINE_OWN_URL" => own = Some(v),
                "WEBSITE_HOSTNAME" => b.own_url = Some(format!("https://{v}")),
                _ => {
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
            }
        }
        if b.region.is_empty() {
            b.region = "azure".into();
        }
        b.own_url = own.or(b.own_url);
        if b.target.is_empty() {
            b.target = b.region.clone();
        }
        b.blob_endpoint = blob.unwrap_or_else(|| format!("https://{}.blob.core.windows.net", b.storage_account));
        b.queue_endpoint = queue.unwrap_or_else(|| format!("https://{}.queue.core.windows.net", b.storage_account));
        b.blob_endpoint = b.blob_endpoint.trim_end_matches('/').to_owned();
        b.queue_endpoint = b.queue_endpoint.trim_end_matches('/').to_owned();
        b
    }

    /// The variables that reproduce these bindings (what the provisioner writes as app settings).
    pub fn to_vars(&self) -> Vec<(String, String)> {
        let mut out = vec![
            ("RONDINE_REGION".to_owned(), self.region.clone()),
            ("RONDINE_TARGET".to_owned(), self.target.clone()),
            ("RONDINE_COSMOS_ENDPOINT".to_owned(), self.cosmos_endpoint.clone()),
            ("RONDINE_COSMOS_DATABASE".to_owned(), self.cosmos_database.clone()),
            ("RONDINE_STORAGE_ACCOUNT".to_owned(), self.storage_account.clone()),
            ("RONDINE_STORAGE_BLOB_ENDPOINT".to_owned(), self.blob_endpoint.clone()),
            ("RONDINE_STORAGE_QUEUE_ENDPOINT".to_owned(), self.queue_endpoint.clone()),
            ("RONDINE_KEYVAULT_URI".to_owned(), self.vault_uri.clone()),
        ];
        for (prefix, map) in
            [("TABLE", &self.tables), ("BUCKET", &self.buckets), ("QUEUE", &self.queues), ("SECRET", &self.secrets)]
        {
            for (k, v) in map {
                out.push((format!("RONDINE_{prefix}_{k}"), v.clone()));
            }
        }
        out.sort();
        out
    }

    fn lookup<'a>(map: &'a HashMap<String, String>, kind: &str, logical: &str) -> rondine::Result<&'a str> {
        map.get(&env_key(logical)).map(String::as_str).ok_or_else(|| {
            rondine::Error::internal(format!(
                "no binding for {} `{logical}` (RONDINE_{kind}_{})",
                kind.to_lowercase(),
                env_key(logical)
            ))
        })
    }

    pub fn container(&self, table: &str) -> rondine::Result<&str> {
        Self::lookup(&self.tables, "TABLE", table)
    }

    pub fn bucket(&self, logical: &str) -> rondine::Result<&str> {
        Self::lookup(&self.buckets, "BUCKET", logical)
    }

    pub fn queue(&self, logical: &str) -> rondine::Result<&str> {
        Self::lookup(&self.queues, "QUEUE", logical)
    }

    /// Physical container → logical table (for change feed batches).
    pub fn logical_table(&self, container: &str) -> Option<String> {
        self.tables.iter().find(|(_, p)| p.as_str() == container).map(|(k, _)| logical_of(k))
    }

    /// Blob container → logical bucket (for Event Grid's messages about new blobs).
    pub fn logical_bucket(&self, container: &str) -> Option<String> {
        self.buckets.iter().find(|(_, p)| p.as_str() == container).map(|(k, _)| logical_of(k))
    }

    /// Physical queue → logical queue (for queue trigger invocations).
    pub fn logical_queue(&self, physical: &str) -> Option<String> {
        self.queues.iter().find(|(_, p)| p.as_str() == physical).map(|(k, _)| logical_of(k))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_contract() {
        let vars = [
            ("RONDINE_REGION", "azure-eu"),
            ("RONDINE_STORAGE_ACCOUNT", "acct"),
            ("RONDINE_TABLE_RN_ITEMS", "rn-items"),
            ("RONDINE_QUEUE_RENDER_INVOICE", "orders-prod-render-invoice"),
            ("RONDINE_SECRET_TOKEN", "https://kv.vault.azure.net/secrets/token"),
            ("UNRELATED", "x"),
        ];
        let b = Bindings::from_vars(vars.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        assert_eq!(b.target, "azure-eu");
        assert_eq!(b.blob_endpoint, "https://acct.blob.core.windows.net");
        assert_eq!(b.container("rn-items").unwrap(), "rn-items");
        assert_eq!(b.logical_table("rn-items").as_deref(), Some("rn-items"));
        assert_eq!(b.logical_queue("orders-prod-render-invoice").as_deref(), Some("render-invoice"));
        assert!(b.bucket("missing").unwrap_err().message().contains("RONDINE_BUCKET_MISSING"));
        let again = Bindings::from_vars(b.to_vars());
        assert_eq!(again.queues, b.queues);
        assert_eq!(again.queue_endpoint, b.queue_endpoint);
    }
}
