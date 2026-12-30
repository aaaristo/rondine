//! Key Vault secrets over REST (`GET {vault}/secrets/{name}?api-version=7.4`).

use crate::util::{pause, retry_after};
use rondine::pauses::Pauses;
use crate::auth::{Credential, VAULT_SCOPE};
use crate::util::{pct, transport};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::time::Duration;

const API_VERSION: &str = "7.4";

pub struct KeyVault {
    http: reqwest::Client,
    credential: Credential,
}

/// Where a secret reference points: the vault URI and the secret name (and version).
pub fn secret_url(vault_uri: &str, reference: &str) -> String {
    if reference.starts_with("https://") || reference.starts_with("http://") {
        reference.trim_end_matches('/').to_owned()
    } else {
        format!("{}/secrets/{}", vault_uri.trim_end_matches('/'), pct(reference, false))
    }
}

impl KeyVault {
    pub fn new(http: reqwest::Client, credential: Credential) -> Self {
        KeyVault { http, credential }
    }

    /// The current value, or `None` if the secret does not exist (or is disabled).
    pub async fn get(&self, url: &str) -> Result<Option<String>> {
        let token = self.credential.token(VAULT_SCOPE).await?.token;
        let mut pauses = Pauses::for_requests();
        let res = loop {
            let req = self.http.get(url).query(&[("api-version", API_VERSION)]).bearer_auth(&token).timeout(Duration::from_secs(15));
            let res = req.send().await.map_err(transport("Key Vault"))?;
            if !(matches!(res.status().as_u16(), 429 | 500 | 503) && pause(&mut pauses, retry_after(res.headers())).await) {
                break res;
            }
        };
        let status = res.status().as_u16();
        let body: Value = res.bytes().await.ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
        match status {
            200 => Ok(body["value"].as_str().map(str::to_owned)),
            404 => Ok(None),
            403 if body["error"]["code"] == "Forbidden" && body["error"]["innererror"]["code"] == "SecretDisabled" => Ok(None),
            401 | 403 => Err(Error::internal(format!("Key Vault: access denied (HTTP {status}): {}", body["error"]["message"]))),
            _ => Err(Error::unavailable(format!("Key Vault: HTTP {status}: {}", body["error"]["message"]))),
        }
    }

    /// Stores a new version of a secret, with tags. Returns the secret id (URI).
    pub async fn set(&self, url: &str, value: &str, tags: &[(String, String)]) -> Result<String> {
        let token = self.credential.token(VAULT_SCOPE).await?.token;
        let tags: serde_json::Map<String, Value> = tags.iter().map(|(k, v)| (k.clone(), Value::String(v.clone()))).collect();
        let res = self
            .http
            .put(url)
            .query(&[("api-version", API_VERSION)])
            .bearer_auth(token)
            .header("content-type", "application/json")
            .body(json!({ "value": value, "tags": tags }).to_string())
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(transport("Key Vault"))?;
        let status = res.status().as_u16();
        let body: Value = res.bytes().await.ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
        if status != 200 {
            return Err(Error::unavailable(format!("Key Vault: HTTP {status}: {}", body["error"]["message"])));
        }
        Ok(body["id"].as_str().unwrap_or(url).to_owned())
    }

    /// The tags of the current version, or `None` if the secret doesn't exist. Reads the current
    /// version (the value is dropped at once): the versions listing has no guaranteed order and
    /// only second-precision timestamps, so it can't reliably tell which version is current.
    pub async fn describe(&self, url: &str) -> Result<Option<serde_json::Map<String, Value>>> {
        let token = self.credential.token(VAULT_SCOPE).await?.token;
        let res = self
            .http
            .get(url)
            .query(&[("api-version", API_VERSION)])
            .bearer_auth(token)
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(transport("Key Vault"))?;
        let status = res.status().as_u16();
        let mut body: Value = res.bytes().await.ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
        if let Some(o) = body.as_object_mut() {
            o.remove("value");
        }
        match status {
            200 => Ok(Some(body["tags"].as_object().cloned().unwrap_or_default())),
            404 => Ok(None),
            _ => Err(Error::unavailable(format!("Key Vault: HTTP {status}: {}", body["error"]["message"]))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn references() {
        assert_eq!(secret_url("https://kv.vault.azure.net/", "TOKEN"), "https://kv.vault.azure.net/secrets/TOKEN");
        assert_eq!(secret_url("https://kv.vault.azure.net", "https://other.vault.azure.net/secrets/x/v1"), "https://other.vault.azure.net/secrets/x/v1");
    }
}
