//! Requests signed with the function's own role, to services the adapter has no SDK for: an SDK would make every
//! app larger.

use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_sigv4::http_request::{sign, SignableBody, SignableRequest, SigningSettings};
use aws_sigv4::sign::v4::SigningParams;
use rondine::fetch::FetchRequest;
use rondine::http::HeaderValue;
use rondine::{Error, Result};
use std::time::SystemTime;

pub(crate) struct Signer {
    region: Option<String>,
    credentials: Option<SharedCredentialsProvider>,
    /// An emulator.
    endpoint: Option<String>,
}

fn internal(what: &str, e: impl std::fmt::Display) -> Error {
    Error::internal(format!("{what}: {e}"))
}

impl Signer {
    pub fn new(sdk: &aws_config::SdkConfig) -> Self {
        Signer { region: sdk.region().map(|r| r.to_string()), credentials: sdk.credentials_provider(), endpoint: sdk.endpoint_url().map(str::to_owned) }
    }

    /// For Amazon Bedrock. `req.url` is the path. The signature is valid for five minutes, so every attempt needs a
    /// new one.
    pub async fn sign(&self, req: FetchRequest) -> Result<FetchRequest> {
        self.sign_at("bedrock", None, "bedrock-runtime", req).await
    }

    /// For any `service`, as signatures call it, whose address starts with `host`.
    pub async fn sign_for(&self, service: &str, host: &str, req: FetchRequest) -> Result<FetchRequest> {
        self.sign_at(service, self.endpoint.as_deref(), host, req).await
    }

    async fn sign_at(&self, service: &str, endpoint: Option<&str>, host: &str, req: FetchRequest) -> Result<FetchRequest> {
        let (Some(region), Some(credentials)) = (&self.region, &self.credentials) else {
            return Err(Error::internal("requests to AWS need a Region and credentials"));
        };
        let credentials = credentials.provide_credentials().await.map_err(|e| Error::unavailable(format!("AWS credentials: {e}")))?;
        let base = endpoint.map_or_else(|| format!("https://{host}.{region}.amazonaws.com"), |e| e.trim_end_matches('/').to_owned());
        signed(req, (service, &base), region, credentials, SystemTime::now())
    }
}

fn signed(mut req: FetchRequest, (service, base): (&str, &str), region: &str, credentials: aws_credential_types::Credentials, now: SystemTime) -> Result<FetchRequest> {
    req.url = format!("{base}{}", req.url);
    // a signature is only good for this address
    req.follow_redirects = false;
    let identity = credentials.into();
    let params = SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name(service)
        .time(now)
        .settings(SigningSettings::default())
        .build()
        .map_err(|e| internal("signing", e))?
        .into();
    let headers = req.headers.iter().filter_map(|(k, v)| Some((k.as_str(), v.to_str().ok()?)));
    let request = SignableRequest::new(req.method.as_str(), &req.url, headers, SignableBody::Bytes(&req.body)).map_err(|e| internal("signing", e))?;
    let (instructions, _) = sign(request, &params).map_err(|e| internal("signing", e))?.into_parts();
    let added: Vec<(String, String)> = instructions.headers().map(|(k, v)| (k.to_owned(), v.to_owned())).collect();
    for (name, value) in added {
        let name = rondine::http::HeaderName::from_bytes(name.as_bytes()).map_err(|e| internal("signing", e))?;
        req.headers.insert(name, HeaderValue::from_str(&value).map_err(|e| internal("signing", e))?);
    }
    Ok(req)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::http::{HeaderMap, Method};
    use std::time::Duration;

    #[test]
    fn requests_are_signed() {
        let headers = HeaderMap::from_iter([(rondine::http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"))]);
        let req = FetchRequest { method: Method::POST, url: "/openai/v1/chat/completions".into(), headers, body: "{}".into(), timeout: Duration::from_secs(1), follow_redirects: true, service: None, confidential: false, public_only: false };
        let credentials = aws_credential_types::Credentials::new("AKID", "secret", Some("session".into()), None, "test");
        let at = |s| signed(req.clone(), ("bedrock", "https://bedrock-runtime.eu-north-1.amazonaws.com"), "eu-north-1", credentials.clone(), SystemTime::UNIX_EPOCH + Duration::from_secs(s)).unwrap();
        let first = at(1_800_000_000);
        assert_eq!(first.url, "https://bedrock-runtime.eu-north-1.amazonaws.com/openai/v1/chat/completions");
        let auth = first.headers["authorization"].to_str().unwrap();
        assert!(auth.contains("/eu-north-1/bedrock/aws4_request") && auth.contains("content-type;host;x-amz-date;x-amz-security-token"), "{auth}");
        assert_eq!((&first.headers["x-amz-security-token"], first.follow_redirects), (&HeaderValue::from_static("session"), false));
        assert_ne!(first.headers["authorization"], at(1_800_000_600).headers["authorization"]);
    }
}
