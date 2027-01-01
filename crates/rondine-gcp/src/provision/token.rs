//! Token sources for the provisioner. Each is a [`TokenSource`], so the CLI can also plug
//! in its own (a keychain, workload identity federation in CI, ...).

use crate::rest::{enc, FnToken, TokenSource};
use crate::sign::{KeySigner, Signer};
use base64::Engine;
use rondine::{BoxFuture, Error, Result};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

/// gcloud prints the token that it stored earlier, and only gets a new one when that has less than 5 minutes left.
const GCLOUD_TOKEN_LASTS: Duration = Duration::from_secs(5 * 60);

/// Tokens from `gcloud auth print-access-token` (the signed-in gcloud account).
pub fn gcloud_token() -> Arc<dyn TokenSource> {
    Arc::new(FnToken::new(|| -> BoxFuture<'static, Result<(String, Duration)>> {
        Box::pin(async {
            let out = tokio::task::spawn_blocking(|| std::process::Command::new("gcloud").args(["auth", "print-access-token"]).output())
                .await
                .map_err(|e| Error::internal(e.to_string()))?
                .map_err(|e| Error::unavailable(format!("cannot run gcloud (is the Google Cloud CLI installed?): {e}")))?;
            if !out.status.success() {
                return Err(Error::unavailable(format!(
                    "gcloud auth print-access-token failed; run `rondine login`: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
            let token = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            Ok((token, GCLOUD_TOKEN_LASTS))
        })
    }))
}

/// Who is signed in to gcloud, for services that only accept some callers.
pub(super) async fn gcloud_identity_token() -> Result<String> {
    let out = tokio::task::spawn_blocking(|| std::process::Command::new("gcloud").args(["auth", "print-identity-token"]).output())
        .await
        .map_err(|e| Error::internal(e.to_string()))?
        .map_err(|e| Error::unavailable(format!("cannot run gcloud (is the Google Cloud CLI installed?): {e}")))?;
    if !out.status.success() {
        return Err(Error::unavailable(format!("gcloud auth print-identity-token failed: {}", String::from_utf8_lossy(&out.stderr).trim())));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn form(pairs: &[(&str, &str)]) -> String {
    pairs.iter().map(|(k, v)| format!("{}={}", enc(k), enc(v))).collect::<Vec<_>>().join("&")
}

async fn token_request(token_uri: &str, body: String) -> Result<(String, Duration)> {
    let res = crate::rest::http_client()
        .post(token_uri)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await
        .map_err(|e| Error::unavailable(format!("OAuth token request: {e}")))?;
    let status = res.status();
    let bytes = res.bytes().await.map_err(|e| Error::unavailable(format!("OAuth token request: {e}")))?;
    let v: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    if !status.is_success() {
        return Err(Error::unavailable(format!("OAuth token request failed ({status}): {}", v["error_description"].as_str().or(v["error"].as_str()).unwrap_or("?"))));
    }
    let token = v["access_token"].as_str().ok_or_else(|| Error::unavailable("OAuth response has no access_token"))?.to_owned();
    Ok((token, Duration::from_secs(v["expires_in"].as_u64().unwrap_or(3600))))
}

/// The signed JWT a service account exchanges for an access token (RFC 7523).
pub(crate) async fn assertion(signer: &KeySigner, token_uri: &str, now_secs: i64) -> Result<String> {
    let b64 = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
    let claims = json!({ "iss": signer.email().await?, "scope": SCOPE, "aud": token_uri, "iat": now_secs, "exp": now_secs + 3600 });
    let input = format!("{}.{}", b64(br#"{"alg":"RS256","typ":"JWT"}"#), b64(claims.to_string().as_bytes()));
    let sig = signer.sign(input.as_bytes()).await?;
    Ok(format!("{input}.{}", b64(&sig)))
}

/// Tokens for a service account key file's contents (`"type": "service_account"`).
pub fn service_account_token(key_json: &str) -> Result<Arc<dyn TokenSource>> {
    let v: Value = serde_json::from_str(key_json)?;
    let token_uri = v["token_uri"].as_str().unwrap_or("https://oauth2.googleapis.com/token").to_owned();
    let signer = Arc::new(KeySigner::from_service_account_json(key_json)?);
    Ok(Arc::new(FnToken::new(move || -> BoxFuture<'static, Result<(String, Duration)>> {
        let (signer, token_uri) = (signer.clone(), token_uri.clone());
        Box::pin(async move {
            let now = crate::docs::now().as_millis() / 1000;
            let jwt = assertion(&signer, &token_uri, now).await?;
            token_request(&token_uri, form(&[("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"), ("assertion", &jwt)])).await
        })
    })))
}

/// Application Default Credentials: the file named by `GOOGLE_APPLICATION_CREDENTIALS`, or
/// the one `gcloud auth application-default login` writes. Supports `authorized_user`
/// (refresh token) and `service_account` (key) files. The file is read when this is called.
pub fn adc_token() -> Result<Arc<dyn TokenSource>> {
    let path = match std::env::var("GOOGLE_APPLICATION_CREDENTIALS") {
        Ok(p) => std::path::PathBuf::from(p),
        Err(_) => {
            let base = if cfg!(windows) {
                std::env::var("APPDATA").map(std::path::PathBuf::from)
            } else {
                std::env::var("HOME").map(|h| std::path::PathBuf::from(h).join(".config"))
            }
            .map_err(|_| Error::unavailable("cannot find the Application Default Credentials file"))?;
            base.join("gcloud").join("application_default_credentials.json")
        }
    };
    let text = std::fs::read_to_string(&path)
        .map_err(|e| Error::unavailable(format!("cannot read {}: {e}; run `gcloud auth application-default login`", path.display())))?;
    adc_from_json(&text)
}

pub(crate) fn adc_from_json(text: &str) -> Result<Arc<dyn TokenSource>> {
    let v: Value = serde_json::from_str(text)?;
    match v["type"].as_str() {
        Some("service_account") => service_account_token(text),
        Some("authorized_user") => {
            let get = |k: &str| v[k].as_str().map(str::to_owned).ok_or_else(|| Error::invalid(format!("credentials file has no `{k}`")));
            let (id, secret, refresh) = (get("client_id")?, get("client_secret")?, get("refresh_token")?);
            Ok(Arc::new(FnToken::new(move || -> BoxFuture<'static, Result<(String, Duration)>> {
                let body = form(&[("grant_type", "refresh_token"), ("client_id", &id), ("client_secret", &secret), ("refresh_token", &refresh)]);
                Box::pin(token_request("https://oauth2.googleapis.com/token", body))
            })))
        }
        other => Err(Error::invalid(format!("unsupported credentials type {other:?}; use gcloud_token() instead"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_files() {
        assert!(adc_from_json(r#"{"type":"authorized_user","client_id":"a","client_secret":"b","refresh_token":"c"}"#).is_ok());
        assert!(adc_from_json(r#"{"type":"authorized_user","client_id":"a"}"#).is_err());
        assert!(adc_from_json(r#"{"type":"external_account"}"#).err().unwrap().message().contains("unsupported"));
        assert_eq!(form(&[("a", "x y"), ("b", "c=d")]), "a=x%20y&b=c%3Dd");
    }
}
