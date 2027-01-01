//! Requests to Vertex AI, with the access token of the service's own account.

use crate::bindings::Bindings;
use rondine::fetch::FetchRequest;
use rondine::http::header::AUTHORIZATION;
use rondine::http::HeaderValue;
use rondine::{Error, Result};

/// `req.url` is a path in the project: `/locations/eu/..`, or without the location for the service's region.
pub(crate) fn authorized(mut req: FetchRequest, b: &Bindings, token: Option<String>) -> Result<FetchRequest> {
    let (location, path) = match req.url.strip_prefix("/locations/").and_then(|r| r.split_once('/')) {
        Some((l, path)) => (l.to_owned(), path),
        None => {
            let own = b.location.clone().ok_or_else(|| Error::internal("the service doesn't know its Google Cloud region (RONDINE_GCP_LOCATION)"))?;
            (own, req.url.trim_start_matches('/'))
        }
    };
    // it becomes part of the host that gets the token
    if location.is_empty() || !location.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-') {
        return Err(Error::internal(format!("`{location}` is not a Google Cloud location")));
    }
    let host = match location.as_str() {
        "global" => "aiplatform.googleapis.com".to_owned(),
        "eu" | "us" => format!("aiplatform.{location}.rep.googleapis.com"),
        _ => format!("{location}-aiplatform.googleapis.com"),
    };
    let token = token.ok_or_else(|| Error::internal("Vertex AI needs an access token"))?;
    let mut bearer = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::internal("malformed access token"))?;
    bearer.set_sensitive(true);
    req.url = format!("https://{host}/v1/projects/{}/locations/{location}/{path}", b.project);
    req.headers.insert(AUTHORIZATION, bearer);
    // the token is for this address only
    req.follow_redirects = false;
    Ok(req)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::http::{HeaderMap, Method};
    use std::time::Duration;

    #[test]
    fn requests_go_to_the_chosen_location() {
        let b = Bindings { project: "p".into(), location: Some("europe-west1".into()), ..Default::default() };
        let send = |url: &str, b: &Bindings| {
            let req = FetchRequest { method: Method::POST, url: url.into(), headers: HeaderMap::new(), body: "{}".into(), timeout: Duration::from_secs(1), follow_redirects: true, service: None, confidential: false, public_only: false };
            authorized(req, b, Some("t".into()))
        };
        let own = send("/endpoints/openapi/chat/completions", &b).unwrap();
        assert_eq!(own.url, "https://europe-west1-aiplatform.googleapis.com/v1/projects/p/locations/europe-west1/endpoints/openapi/chat/completions");
        assert_eq!((own.headers["authorization"].to_str().unwrap(), own.follow_redirects), ("Bearer t", false));
        let claude = "publishers/anthropic/models/claude-opus-5-6:streamRawPredict";
        assert_eq!(send(&format!("/locations/eu/{claude}"), &b).unwrap().url, format!("https://aiplatform.eu.rep.googleapis.com/v1/projects/p/locations/eu/{claude}"));
        assert_eq!(send(&format!("/locations/global/{claude}"), &b).unwrap().url, format!("https://aiplatform.googleapis.com/v1/projects/p/locations/global/{claude}"));
        assert!(send("/locations/evil.example/x", &b).is_err());
        assert!(send("/endpoints/openapi", &Bindings::default()).unwrap_err().to_string().contains("RONDINE_GCP_LOCATION"));
    }
}
