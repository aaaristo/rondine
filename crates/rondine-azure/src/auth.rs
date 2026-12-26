//! Microsoft Entra ID tokens, the way `DefaultAzureCredential` finds them:
//! a service principal or workload identity from `AZURE_*` variables, the managed identity of
//! the function (`IDENTITY_ENDPOINT` / `IDENTITY_HEADER`), the VM metadata endpoint, and, for the
//! provisioner only, the signed-in Azure CLI. Tokens are cached per scope until shortly before
//! they expire.

use crate::util::{now, transport};
use async_trait::async_trait;
use rondine::{Error, Result, Timestamp};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Scope for Azure Resource Manager.
pub const ARM_SCOPE: &str = "https://management.azure.com/.default";
/// Scope for Blob and Queue Storage.
pub const STORAGE_SCOPE: &str = "https://storage.azure.com/.default";
/// Scope for Key Vault.
pub const VAULT_SCOPE: &str = "https://vault.azure.net/.default";
/// Scope for the Cosmos DB data plane (works for every account).
pub const COSMOS_SCOPE: &str = "https://cosmos.azure.com/.default";

/// A bearer token and when it expires.
#[derive(Debug, Clone)]
pub struct AccessToken {
    pub token: String,
    pub expires_at: Timestamp,
}

/// Something that hands out Entra ID bearer tokens.
#[async_trait]
pub trait TokenCredential: Send + Sync {
    /// A token for `scope`, for example [`STORAGE_SCOPE`].
    async fn token(&self, scope: &str) -> Result<AccessToken>;
}

fn resource_of(scope: &str) -> &str {
    scope.strip_suffix("/.default").unwrap_or(scope)
}

fn expiry(v: &Value) -> Timestamp {
    let num = |k: &str| v[k].as_i64().or_else(|| v[k].as_str().and_then(|s| s.parse().ok()));
    if let Some(on) = num("expires_on") {
        return Timestamp::from_millis(on * 1000);
    }
    if let Some(s) = v["expiresOn"].as_str().and_then(Timestamp::parse_rfc3339) {
        return s;
    }
    let secs = num("expires_in").unwrap_or(300);
    now() + Duration::from_secs(secs.max(0) as u64)
}

fn token_from(v: &Value, what: &str) -> Result<AccessToken> {
    let token = v["access_token"]
        .as_str()
        .or_else(|| v["accessToken"].as_str())
        .ok_or_else(|| Error::unavailable(format!("{what}: no access token in the response")))?;
    Ok(AccessToken { token: token.to_owned(), expires_at: expiry(v) })
}

async fn json_response(res: reqwest::Response, what: &str) -> Result<Value> {
    let status = res.status();
    let text = res.text().await.map_err(transport(what))?;
    if !status.is_success() {
        return Err(Error::unavailable(format!("{what}: HTTP {status}: {text}")));
    }
    serde_json::from_str(&text).map_err(|e| Error::unavailable(format!("{what}: unexpected response: {e}")))
}

/// A fixed token (tests and emulators).
pub struct StaticToken(pub String);

#[async_trait]
impl TokenCredential for StaticToken {
    async fn token(&self, _: &str) -> Result<AccessToken> {
        Ok(AccessToken { token: self.0.clone(), expires_at: now() + Duration::from_secs(3600) })
    }
}

/// The managed identity of an App Service / Functions app (`IDENTITY_ENDPOINT` and
/// `IDENTITY_HEADER`), or of a VM through the instance metadata service.
pub struct ManagedIdentity {
    http: reqwest::Client,
    endpoint: String,
    header: Option<String>,
    /// A user-assigned identity; `None` for the system-assigned one.
    client_id: Option<String>,
}

impl ManagedIdentity {
    /// `None` outside App Service / Functions.
    pub fn from_env(http: reqwest::Client) -> Option<Self> {
        let endpoint = std::env::var("IDENTITY_ENDPOINT").ok()?;
        Some(ManagedIdentity {
            http,
            endpoint,
            header: std::env::var("IDENTITY_HEADER").ok(),
            client_id: std::env::var("AZURE_CLIENT_ID").ok(),
        })
    }

    /// The VM instance metadata service.
    pub fn imds(http: reqwest::Client) -> Self {
        ManagedIdentity {
            http,
            endpoint: "http://169.254.169.254/metadata/identity/oauth2/token".into(),
            header: None,
            client_id: std::env::var("AZURE_CLIENT_ID").ok(),
        }
    }

    pub fn new(http: reqwest::Client, endpoint: &str, header: Option<&str>, client_id: Option<&str>) -> Self {
        ManagedIdentity {
            http,
            endpoint: endpoint.to_owned(),
            header: header.map(str::to_owned),
            client_id: client_id.map(str::to_owned),
        }
    }
}

#[async_trait]
impl TokenCredential for ManagedIdentity {
    async fn token(&self, scope: &str) -> Result<AccessToken> {
        let api = if self.header.is_some() { "2019-08-01" } else { "2018-02-01" };
        let mut query = vec![("api-version", api), ("resource", resource_of(scope))];
        if let Some(id) = &self.client_id {
            query.push(("client_id", id));
        }
        let mut req = self.http.get(&self.endpoint).query(&query).timeout(Duration::from_secs(10));
        req = match &self.header {
            Some(h) => req.header("X-IDENTITY-HEADER", h),
            None => req.header("Metadata", "true"),
        };
        let res = req.send().await.map_err(transport("managed identity"))?;
        token_from(&json_response(res, "managed identity").await?, "managed identity")
    }
}

/// A service principal with a client secret, or a workload identity with a federated token file.
pub struct ClientCredential {
    http: reqwest::Client,
    authority: String,
    tenant: String,
    client_id: String,
    secret: ClientSecretKind,
}

enum ClientSecretKind {
    Secret(String),
    FederatedTokenFile(String),
}

impl ClientCredential {
    /// From `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET` or `AZURE_FEDERATED_TOKEN_FILE`.
    pub fn from_env(http: reqwest::Client) -> Option<Self> {
        let tenant = std::env::var("AZURE_TENANT_ID").ok()?;
        let client_id = std::env::var("AZURE_CLIENT_ID").ok()?;
        let secret = match (std::env::var("AZURE_CLIENT_SECRET"), std::env::var("AZURE_FEDERATED_TOKEN_FILE")) {
            (Ok(s), _) => ClientSecretKind::Secret(s),
            (_, Ok(f)) => ClientSecretKind::FederatedTokenFile(f),
            _ => return None,
        };
        let authority = std::env::var("AZURE_AUTHORITY_HOST").unwrap_or_else(|_| "https://login.microsoftonline.com".into());
        Some(ClientCredential { http, authority: authority.trim_end_matches('/').to_owned(), tenant, client_id, secret })
    }
}

#[async_trait]
impl TokenCredential for ClientCredential {
    async fn token(&self, scope: &str) -> Result<AccessToken> {
        let url = format!("{}/{}/oauth2/v2.0/token", self.authority, self.tenant);
        let mut form = vec![
            ("grant_type", "client_credentials".to_owned()),
            ("client_id", self.client_id.clone()),
            ("scope", scope.to_owned()),
        ];
        match &self.secret {
            ClientSecretKind::Secret(s) => form.push(("client_secret", s.clone())),
            ClientSecretKind::FederatedTokenFile(f) => {
                let assertion = std::fs::read_to_string(f)
                    .map_err(|e| Error::unavailable(format!("cannot read the federated token file {f}: {e}")))?;
                form.push(("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer".into()));
                form.push(("client_assertion", assertion.trim().to_owned()));
            }
        }
        let body: String =
            form.iter().map(|(k, v)| format!("{k}={}", crate::util::pct(v, false))).collect::<Vec<_>>().join("&");
        let res = self
            .http
            .post(url)
            .header("content-type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .map_err(transport("Entra ID"))?;
        token_from(&json_response(res, "Entra ID").await?, "Entra ID")
    }
}

/// The account signed in to the Azure CLI (`az account get-access-token`). Used by the
/// provisioner on developer machines; never by deployed functions.
pub struct AzureCli {
    /// Ask for a token of this tenant (the target's declared tenant).
    pub tenant: Option<String>,
}

#[async_trait]
impl TokenCredential for AzureCli {
    async fn token(&self, scope: &str) -> Result<AccessToken> {
        let mut cmd = tokio::process::Command::new("az");
        cmd.args(["account", "get-access-token", "--output", "json", "--scope", scope]);
        if let Some(t) = &self.tenant {
            cmd.args(["--tenant", t]);
        }
        let out = cmd
            .output()
            .await
            .map_err(|e| Error::unavailable(format!("cannot run the Azure CLI (`az`): {e}; install it and run `az login`")))?;
        if !out.status.success() {
            return Err(Error::unavailable(format!(
                "the Azure CLI has no token; run `az login`: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        let v: Value = serde_json::from_slice(&out.stdout).map_err(|e| Error::unavailable(format!("az: unexpected output: {e}")))?;
        token_from(&v, "az")
    }
}

/// Tries credentials in order and remembers the first that works; caches tokens per scope.
pub struct DefaultCredential {
    sources: Vec<(&'static str, Box<dyn TokenCredential>)>,
    chosen: Mutex<Option<usize>>,
    cache: Mutex<HashMap<String, AccessToken>>,
}

impl DefaultCredential {
    pub fn new(sources: Vec<(&'static str, Box<dyn TokenCredential>)>) -> Self {
        DefaultCredential { sources, chosen: Mutex::new(None), cache: Mutex::new(HashMap::new()) }
    }

    /// For deployed functions: service principal / workload identity from the environment,
    /// then the app's managed identity, then the VM metadata service.
    pub fn runtime(http: reqwest::Client) -> Self {
        let mut sources: Vec<(&'static str, Box<dyn TokenCredential>)> = Vec::new();
        if let Some(c) = ClientCredential::from_env(http.clone()) {
            sources.push(("environment", Box::new(c)));
        }
        match ManagedIdentity::from_env(http.clone()) {
            Some(m) => sources.push(("managed identity", Box::new(m))),
            None => sources.push(("instance metadata", Box::new(ManagedIdentity::imds(http)))),
        }
        Self::new(sources)
    }

    /// For the provisioner: service principal / workload identity from the environment (CI),
    /// then the Azure CLI.
    pub fn developer(http: reqwest::Client, tenant: Option<&str>) -> Self {
        let mut sources: Vec<(&'static str, Box<dyn TokenCredential>)> = Vec::new();
        if let Some(c) = ClientCredential::from_env(http) {
            sources.push(("environment", Box::new(c)));
        }
        sources.push(("Azure CLI", Box::new(AzureCli { tenant: tenant.map(str::to_owned) })));
        Self::new(sources)
    }
}

#[async_trait]
impl TokenCredential for DefaultCredential {
    async fn token(&self, scope: &str) -> Result<AccessToken> {
        if let Some(t) = self.cache.lock().unwrap_or_else(|p| p.into_inner()).get(scope) {
            if t.expires_at.millis_since(now()) > 5 * 60 * 1000 {
                return Ok(t.clone());
            }
        }
        let chosen = *self.chosen.lock().unwrap_or_else(|p| p.into_inner());
        let order: Vec<usize> = match chosen {
            Some(i) => vec![i],
            None => (0..self.sources.len()).collect(),
        };
        let mut errors = Vec::new();
        for i in order {
            let (name, source) = &self.sources[i];
            match source.token(scope).await {
                Ok(t) => {
                    *self.chosen.lock().unwrap_or_else(|p| p.into_inner()) = Some(i);
                    self.cache.lock().unwrap_or_else(|p| p.into_inner()).insert(scope.to_owned(), t.clone());
                    return Ok(t);
                }
                Err(e) => errors.push(format!("{name}: {}", e.message())),
            }
        }
        Err(Error::unavailable(format!("no Azure credential worked ({})", errors.join("; "))))
    }
}

/// The credential type the adapter passes around.
pub type Credential = Arc<dyn TokenCredential>;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_token_responses() {
        let mi = json!({"access_token": "t", "expires_on": "1798397134", "resource": "https://vault.azure.net"});
        let t = token_from(&mi, "x").unwrap();
        assert_eq!((t.token.as_str(), t.expires_at.as_millis()), ("t", 1_798_397_134_000));
        let cli = json!({"accessToken": "c", "expiresOn": "2026-12-25 10:00:00.000000", "expires_on": 1798192800});
        assert_eq!(token_from(&cli, "x").unwrap().expires_at.as_millis(), 1_798_192_800_000);
        assert!(token_from(&json!({}), "x").is_err());
        assert_eq!(resource_of(VAULT_SCOPE), "https://vault.azure.net");
    }
}
