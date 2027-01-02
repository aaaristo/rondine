//! Requests signed with the function's own role, to services the adapter has no SDK for: an SDK would make every
//! app larger.

use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_sigv4::http_request::{sign, PercentEncodingMode, SignableBody, SignableRequest, SignatureLocation, SigningSettings, UriPathNormalizationMode};
use aws_sigv4::sign::v4::SigningParams;
use rondine::fetch::FetchRequest;
use rondine::http::HeaderValue;
use rondine::{Error, Result};
use std::time::{Duration, SystemTime};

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

    /// A link that works without credentials for `expires_in`, or until the credentials end. `url` is encoded and has no query.
    #[allow(clippy::too_many_arguments)]
    pub async fn presign(&self, service: &str, method: &str, url: &str, query: &[(&str, &str)], expires_in: Duration, now: SystemTime) -> Result<String> {
        let (Some(region), Some(credentials)) = (&self.region, &self.credentials) else {
            return Err(Error::internal("requests to AWS need a Region and credentials"));
        };
        let credentials = credentials.provide_credentials().await.map_err(|e| Error::unavailable(format!("AWS credentials: {e}")))?;
        let mut settings = SigningSettings::default();
        settings.signature_location = SignatureLocation::QueryParams;
        settings.expires_in = Some(expires_in);
        // as S3 wants it
        settings.percent_encoding_mode = PercentEncodingMode::Single;
        settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
        let identity = credentials.into();
        let params = SigningParams::builder().identity(&identity).region(region).name(service).time(now).settings(settings).build().map_err(|e| internal("signing", e))?.into();
        let mut query: Vec<String> = query.iter().map(|(k, v)| format!("{}={}", encoded(k), encoded(v))).collect();
        let whole = if query.is_empty() { url.to_owned() } else { format!("{url}?{}", query.join("&")) };
        let request = SignableRequest::new(method, &whole, std::iter::empty(), SignableBody::UnsignedPayload).map_err(|e| internal("signing", e))?;
        let (instructions, _) = sign(request, &params).map_err(|e| internal("signing", e))?.into_parts();
        query.extend(instructions.params().iter().map(|(k, v)| format!("{}={}", encoded(k), encoded(v))));
        Ok(format!("{url}?{}", query.join("&")))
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

fn encoded(s: &str) -> String {
    s.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-._~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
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

    /// The same link as the SDK's, for a request that the SDK can sign too.
    #[tokio::test]
    async fn links_are_signed_as_the_sdk_does() {
        let credentials = aws_credential_types::Credentials::new("AKID", "secret", Some("a/session+token==".into()), None, "test");
        let config = aws_sdk_s3::Config::builder().behavior_version_latest().region(aws_sdk_s3::config::Region::new("eu-north-1")).credentials_provider(credentials.clone()).build();
        let expires = Duration::from_secs(600);
        let sdk = aws_sdk_s3::Client::from_conf(config).head_object().bucket("files").key("a b/ü+1.pdf").version_id("x/+=y")
            .presigned(aws_sdk_s3::presigning::PresigningConfig::builder().expires_in(expires).start_time(SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000)).build().unwrap()).await.unwrap();
        let signer = Signer { region: Some("eu-north-1".into()), credentials: Some(SharedCredentialsProvider::new(credentials)), endpoint: None };
        let (url, _) = sdk.uri().split_once('?').unwrap();
        let ours = signer.presign("s3", "HEAD", url, &[("versionId", "x/+=y")], expires, SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000)).await.unwrap();
        let sorted = |u: &str| { let mut q: Vec<String> = u.split_once('?').unwrap().1.split('&').map(str::to_owned).collect(); q.sort(); q };
        assert_eq!(sorted(&ours), sorted(sdk.uri()));
    }
}
