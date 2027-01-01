//! Requests to models in Microsoft Foundry and Azure OpenAI, with the token of the app's managed identity.

use rondine::fetch::FetchRequest;
use rondine::http::header::AUTHORIZATION;
use rondine::http::HeaderValue;
use rondine::{Error, Result};

pub(crate) const SCOPE: &str = "https://ai.azure.com/.default";

/// `req.url` is `/<resource>/openai/v1/..` or `/<resource>/anthropic/v1/..`.
pub(crate) fn authorized(mut req: FetchRequest, token: &str) -> Result<FetchRequest> {
    let (resource, path) = req.url.strip_prefix('/').and_then(|u| u.split_once('/')).unwrap_or_default();
    // it becomes part of the host that gets the token
    if resource.is_empty() || !resource.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return Err(Error::internal(format!("`{resource}` is not the name of an Azure AI resource")));
    }
    let domain = if path.starts_with("anthropic/") { "services.ai.azure.com" } else { "openai.azure.com" };
    let mut bearer = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::internal("malformed access token"))?;
    bearer.set_sensitive(true);
    req.url = format!("https://{resource}.{domain}/{path}");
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
    fn requests_go_to_the_resource() {
        let send = |url: &str| {
            let req = FetchRequest { method: Method::POST, url: url.into(), headers: HeaderMap::new(), body: "{}".into(), timeout: Duration::from_secs(1), follow_redirects: true, service: None, confidential: false, public_only: false };
            authorized(req, "t")
        };
        let gpt = send("/acme-ai/openai/v1/chat/completions").unwrap();
        assert_eq!(gpt.url, "https://acme-ai.openai.azure.com/openai/v1/chat/completions");
        assert_eq!((gpt.headers["authorization"].to_str().unwrap(), gpt.follow_redirects), ("Bearer t", false));
        assert_eq!(send("/acme-ai/anthropic/v1/messages").unwrap().url, "https://acme-ai.services.ai.azure.com/anthropic/v1/messages");
        assert!(send("/evil.example/openai/v1").is_err() && send("//openai/v1").is_err());
    }
}
