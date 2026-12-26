//! Secret values: Secret Manager in production, any [`SecretSource`] in tests (Secret
//! Manager has no emulator).

use crate::rest::{ApiError, Rest};
use async_trait::async_trait;
use base64::Engine;
use rondine::{Error, Result};
use std::collections::HashMap;

/// Reads a secret version by its resource name (`projects/p/secrets/s/versions/latest`).
#[async_trait]
pub trait SecretSource: Send + Sync {
    /// `Ok(None)` when the secret or version does not exist.
    async fn access(&self, version: &str) -> Result<Option<String>>;
}

/// Secret Manager's `versions.access`.
pub struct SecretManager {
    rest: Rest,
    endpoint: String,
}

impl SecretManager {
    pub fn new(rest: Rest, endpoint: &str) -> Self {
        SecretManager { rest, endpoint: endpoint.to_owned() }
    }
}

#[async_trait]
impl SecretSource for SecretManager {
    async fn access(&self, version: &str) -> Result<Option<String>> {
        let out = match self.rest.get(&format!("{}/v1/{version}:access", self.endpoint)).await {
            Ok(v) => v,
            Err(ApiError { status: 404, .. }) => return Ok(None),
            Err(e) if e.code == "FAILED_PRECONDITION" => return Ok(None), // version disabled or destroyed
            Err(e) => return Err(e.into_error("Secret Manager")),
        };
        let data = out["payload"]["data"].as_str().ok_or_else(|| Error::internal("Secret Manager returned no payload"))?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(data)
            .map_err(|e| Error::internal(format!("Secret Manager payload: {e}")))?;
        String::from_utf8(bytes).map(Some).map_err(|_| Error::internal("secret value is not UTF-8"))
    }
}

/// Fixed values by version resource name. For tests and emulators only.
#[derive(Default)]
pub struct StaticSecrets(pub HashMap<String, String>);

#[async_trait]
impl SecretSource for StaticSecrets {
    async fn access(&self, version: &str) -> Result<Option<String>> {
        Ok(self.0.get(version).cloned())
    }
}
