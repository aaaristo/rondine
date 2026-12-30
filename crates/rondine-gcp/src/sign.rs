//! V4 signed URLs for Cloud Storage. On Cloud Run the service has no private key, so the
//! signature comes from the IAM Credentials `signBlob` API for its own service account;
//! a local RSA key (a service account key) works too.

use crate::rest::{enc, enc_path, Rest};
use async_trait::async_trait;
use base64::Engine;
use rondine::{Error, Result, Timestamp};
use serde_json::json;
use std::time::Duration;

/// Produces RSA-SHA256 (PKCS#1 v1.5) signatures for a service account.
#[async_trait]
pub trait Signer: Send + Sync {
    /// The service account email that goes into `X-Goog-Credential`.
    async fn email(&self) -> Result<String>;
    async fn sign(&self, data: &[u8]) -> Result<Vec<u8>>;
}

/// Signs with the IAM Credentials API. The service account needs
/// `iam.serviceAccounts.signBlob` on itself (`roles/iam.serviceAccountTokenCreator`).
pub struct IamSigner {
    rest: Rest,
    endpoint: String,
    email: Option<String>,
    metadata: crate::rest::MetadataServer,
    cached: tokio::sync::OnceCell<String>,
}

impl IamSigner {
    /// `email: None` asks the metadata server which service account the service runs as.
    pub fn new(rest: Rest, endpoint: &str, email: Option<String>) -> Self {
        IamSigner {
            rest,
            endpoint: endpoint.to_owned(),
            email,
            metadata: crate::rest::MetadataServer::new(),
            cached: tokio::sync::OnceCell::new(),
        }
    }
}

#[async_trait]
impl Signer for IamSigner {
    async fn email(&self) -> Result<String> {
        if let Some(e) = &self.email {
            return Ok(e.clone());
        }
        self.cached.get_or_try_init(|| self.metadata.email()).await.cloned()
    }

    async fn sign(&self, data: &[u8]) -> Result<Vec<u8>> {
        let email = self.email().await?;
        let url = format!("{}/v1/projects/-/serviceAccounts/{}:signBlob", self.endpoint, enc(&email));
        let body = json!({ "payload": base64::engine::general_purpose::STANDARD.encode(data) });
        let out = self.rest.post(&url, &body).await.map_err(|e| e.into_error("IAM signBlob"))?;
        let sig = out["signedBlob"].as_str().ok_or_else(|| Error::internal("IAM signBlob returned no signature"))?;
        base64::engine::general_purpose::STANDARD.decode(sig).map_err(|e| Error::internal(format!("IAM signBlob: {e}")))
    }
}

/// Signs with a local RSA private key (PKCS#8 DER, as in a service account key file).
pub struct KeySigner {
    email: String,
    key: ring::signature::RsaKeyPair,
}

impl KeySigner {
    pub fn from_pkcs8_der(email: &str, der: &[u8]) -> Result<Self> {
        let key = ring::signature::RsaKeyPair::from_pkcs8(der).map_err(|e| Error::invalid(format!("bad RSA key: {e}")))?;
        Ok(KeySigner { email: email.to_owned(), key })
    }

    /// From the `client_email` and `private_key` (PEM) of a service account key file.
    pub fn from_service_account_json(json: &str) -> Result<Self> {
        let v: serde_json::Value = serde_json::from_str(json)?;
        let email = v["client_email"].as_str().ok_or_else(|| Error::invalid("key file has no client_email"))?;
        let pem = v["private_key"].as_str().ok_or_else(|| Error::invalid("key file has no private_key"))?;
        let b64: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
        let der = base64::engine::general_purpose::STANDARD.decode(b64.trim()).map_err(|e| Error::invalid(format!("bad PEM: {e}")))?;
        Self::from_pkcs8_der(email, &der)
    }
}

#[async_trait]
impl Signer for KeySigner {
    async fn email(&self) -> Result<String> {
        Ok(self.email.clone())
    }

    async fn sign(&self, data: &[u8]) -> Result<Vec<u8>> {
        let mut sig = vec![0u8; self.key.public().modulus_len()];
        self.key
            .sign(&ring::signature::RSA_PKCS1_SHA256, &ring::rand::SystemRandom::new(), data, &mut sig)
            .map_err(|_| Error::internal("RSA signing failed"))?;
        Ok(sig)
    }
}

/// `2026-12-25T03:04:05.000Z` → (`20261225T030405Z`, `20261225`).
fn goog_dates(t: Timestamp) -> (String, String) {
    let s = t.to_string();
    let date = format!("{}{}{}", &s[0..4], &s[5..7], &s[8..10]);
    (format!("{date}T{}{}{}Z", &s[11..13], &s[14..16], &s[17..19]), date)
}

/// The pieces of a V4 signed URL before the signature is added.
pub struct V4Request {
    pub url_without_signature: String,
    pub string_to_sign: String,
}

/// Builds the canonical request and string to sign, with the parameters `extra` (signed headers: `host` only, so a
/// presigned GET is a plain GET and a presigned PUT needs no extra headers).
#[allow(clippy::too_many_arguments)]
pub fn v4_request(base: &str, method: &str, bucket: &str, key: &str, extra: &[(&str, String)], email: &str, now: Timestamp, expires_in: Duration) -> V4Request {
    let (datetime, date) = goog_dates(now);
    let scope = format!("{date}/auto/storage/goog4_request");
    let host = base.split("://").nth(1).unwrap_or(base).split('/').next().unwrap_or_default().to_owned();
    let path = format!("/{}/{}", enc(bucket), enc_path(key));
    let mut query = [
        ("X-Goog-Algorithm", "GOOG4-RSA-SHA256".to_owned()),
        ("X-Goog-Credential", format!("{email}/{scope}")),
        ("X-Goog-Date", datetime.clone()),
        ("X-Goog-Expires", expires_in.as_secs().clamp(1, 604_800).to_string()),
        ("X-Goog-SignedHeaders", "host".to_owned()),
    ]
    .iter()
    .chain(extra)
    .map(|(k, v)| format!("{}={}", enc(k), enc(v)))
    .collect::<Vec<_>>();
    query.sort();
    let query = query.join("&");
    let canonical = format!("{method}\n{path}\n{query}\nhost:{host}\n\nhost\nUNSIGNED-PAYLOAD");
    let string_to_sign = format!("GOOG4-RSA-SHA256\n{datetime}\n{scope}\n{}", crate::rest::sha256_hex(canonical.as_bytes()));
    V4Request { url_without_signature: format!("{base}{path}?{query}"), string_to_sign }
}

#[allow(clippy::too_many_arguments)]
pub async fn signed_url(
    signer: &dyn Signer,
    base: &str,
    method: &str,
    bucket: &str,
    key: &str,
    extra: &[(&str, String)],
    now: Timestamp,
    expires_in: Duration,
) -> Result<String> {
    let email = signer.email().await?;
    let req = v4_request(base, method, bucket, key, extra, &email, now, expires_in);
    let sig = signer.sign(req.string_to_sign.as_bytes()).await?;
    let hex: String = sig.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!("{}&X-Goog-Signature={hex}", req.url_without_signature))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_request() {
        let t = Timestamp::parse_rfc3339("2026-12-25T03:04:05Z").unwrap();
        assert_eq!(goog_dates(t), ("20261225T030405Z".into(), "20261225".into()));
        let r = v4_request("https://storage.googleapis.com", "GET", "bkt", "dir/a b.txt", &[], "sa@p.iam.gserviceaccount.com", t, Duration::from_secs(300));
        assert!(r.url_without_signature.starts_with("https://storage.googleapis.com/bkt/dir/a%20b.txt?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=sa%40p.iam.gserviceaccount.com%2F20261225%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20261225T030405Z&X-Goog-Expires=300&X-Goog-SignedHeaders=host"), "{}", r.url_without_signature);
        let lines: Vec<&str> = r.string_to_sign.lines().collect();
        assert_eq!(lines[..3], ["GOOG4-RSA-SHA256", "20261225T030405Z", "20261225/auto/storage/goog4_request"]);
        assert_eq!(lines[3].len(), 64);
    }
}
