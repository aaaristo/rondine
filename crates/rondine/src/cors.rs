//! Cross-origin requests (CORS): which websites may call the API from a browser.
//!
//! The deploy crate lists the websites, because their addresses differ per environment:
//! `Env::new().allow_origins(["https://app.acme.com"])`. The setting reaches every target as
//! [`ALLOWED_ORIGINS_VAR`], and [`crate::App::handle_http`] applies it, so apps need no code for it.
//!
//! Cookies are not allowed across origins: browsers get no `Access-Control-Allow-Credentials`.
//! Send a token in the `Authorization` header instead.

use crate::ctx::Ctx;
use crate::http::{header, HeaderMap, HeaderValue, Method, RawRequest, RawResponse, StatusCode};

/// Environment variable that carries the allowed origins, separated by spaces.
pub const ALLOWED_ORIGINS_VAR: &str = "RONDINE_ALLOWED_ORIGINS";
/// How long browsers may remember a preflight answer, in seconds (Chrome caps it at two hours).
pub const PREFLIGHT_MAX_AGE_SECS: u32 = 7200;

/// Checks an allowed origin: `*`, or exactly what browsers send in the `Origin` header, such as
/// `https://app.acme.com` or `http://localhost:5173`.
pub fn validate_origin(origin: &str) -> Result<(), String> {
    if origin == "*" {
        return Ok(());
    }
    let bad = |why: &str| Err(format!("allowed origin `{origin}` {why}"));
    let Some(rest) = origin.strip_prefix("https://").or_else(|| origin.strip_prefix("http://")) else {
        return bad("must start with `https://` or `http://`, or be `*`");
    };
    if rest.contains(['/', '?', '#', '@']) {
        return bad("must be only a scheme, host and optional port, without a path or trailing `/`");
    }
    if rest.contains('*') {
        return bad("has a wildcard; list each website, or use `*` alone to allow all of them");
    }
    let (host, port) = match rest.rsplit_once(':') {
        Some((h, p)) if !rest.ends_with(']') => (h, Some(p)),
        _ => (rest, None),
    };
    let ipv6 = host.starts_with('[') && host.ends_with(']');
    let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '.' | '_') || (ipv6 && matches!(c, '[' | ']' | ':'));
    if host.is_empty() || !host.chars().all(ok) {
        return bad("needs a lowercase ASCII host name, as browsers send it");
    }
    if let Some(p) = port {
        if p.parse::<u16>().is_err() || p.starts_with('0') {
            return bad("has an invalid port");
        }
        if (origin.starts_with("https:") && p == "443") || (origin.starts_with("http:") && p == "80") {
            return bad("names the default port, which browsers leave out");
        }
    }
    Ok(())
}

/// The CORS decision for one request. Adapters use it for responses they make themselves (a
/// timeout, a presigned URL of the local runtime); [`crate::App::handle_http`] does it for the rest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cors {
    /// Some website is allowed, so responses may differ by origin.
    varies: bool,
    /// The value of `Access-Control-Allow-Origin`, if this request's origin is allowed.
    allow: Option<HeaderValue>,
}

impl Cors {
    pub fn new(ctx: &Ctx, headers: &HeaderMap) -> Self {
        Self::with_origins(&ctx.var(ALLOWED_ORIGINS_VAR).unwrap_or_default(), headers)
    }

    fn with_origins(allowed: &str, headers: &HeaderMap) -> Self {
        let any = allowed.split_whitespace().any(|o| o == "*");
        let origin = headers.get(header::ORIGIN);
        let allow = match origin {
            Some(_) if any => Some(HeaderValue::from_static("*")),
            Some(o) if allowed.split_whitespace().any(|a| a.as_bytes() == o.as_bytes()) => Some(o.clone()),
            _ => None,
        };
        Cors { varies: !any && !allowed.trim().is_empty(), allow }
    }

    /// Whether the request comes from a website that may read the response.
    pub fn allowed(&self) -> bool {
        self.allow.is_some()
    }

    /// The answer to a browser's preflight request, or `None` if `req` isn't one or comes from a
    /// website that isn't allowed.
    pub fn preflight(&self, req: &RawRequest, methods: &[Method]) -> Option<RawResponse> {
        if req.method != Method::OPTIONS || !self.allowed() || !req.headers.contains_key(header::ACCESS_CONTROL_REQUEST_METHOD) {
            return None;
        }
        let methods: Vec<&str> = methods.iter().map(Method::as_str).collect();
        let mut res = RawResponse::new(StatusCode::NO_CONTENT)
            .with_header("access-control-allow-methods", &methods.join(", "))
            .with_header("access-control-max-age", &PREFLIGHT_MAX_AGE_SECS.to_string());
        // `*` would not cover `Authorization`, so the requested headers are repeated
        if let Some(h) = req.headers.get(header::ACCESS_CONTROL_REQUEST_HEADERS) {
            res.headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, h.clone());
        }
        Some(self.apply(res))
    }

    /// Adds the CORS headers to a response. Headers the app set itself are kept.
    pub fn apply(&self, mut res: RawResponse) -> RawResponse {
        if self.varies {
            res.headers.append(header::VARY, HeaderValue::from_static("Origin"));
        }
        if let Some(origin) = &self.allow {
            res.headers.entry(header::ACCESS_CONTROL_ALLOW_ORIGIN).or_insert_with(|| origin.clone());
            res.headers.entry(header::ACCESS_CONTROL_EXPOSE_HEADERS).or_insert(HeaderValue::from_static("*"));
        }
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SITE: &str = "https://app.acme.com";

    fn preflight(origin: &str) -> RawRequest {
        RawRequest::new(Method::OPTIONS, "/x")
            .header("origin", origin)
            .header("access-control-request-method", "PUT")
            .header("access-control-request-headers", "authorization,content-type")
    }

    #[test]
    fn origins() {
        for ok in ["*", SITE, "http://localhost:5173", "http://127.0.0.1:3000", "http://[::1]:3000", "http://[::1]"] {
            assert_eq!(validate_origin(ok), Ok(()), "{ok}");
        }
        for bad in [
            "", "app.acme.com", "https://", "https://app.acme.com/", "https://app.acme.com/x", "https://*.acme.com", "https://App.acme.com",
            "https://app.acme.com:443", "http://app.acme.com:80", "http://localhost:", "http://localhost:99999", "https://a b.com", "null",
        ] {
            assert!(validate_origin(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_allowed_website_gets_its_preflight_answered() {
        let req = preflight(SITE);
        let cors = Cors::with_origins("http://localhost:5173 https://app.acme.com", &req.headers);
        let res = cors.preflight(&req, &[Method::GET, Method::PUT]).unwrap();
        assert_eq!(res.status, StatusCode::NO_CONTENT);
        assert_eq!(res.header_str("access-control-allow-origin"), Some(SITE));
        assert_eq!(res.header_str("access-control-allow-methods"), Some("GET, PUT"));
        assert_eq!(res.header_str("access-control-allow-headers"), Some("authorization,content-type"));
        assert_eq!(res.header_str("vary"), Some("Origin"));
        assert_eq!(res.header_str("access-control-allow-credentials"), None);
    }

    #[test]
    fn other_websites_get_nothing_but_vary() {
        for origin in ["https://evil.com", "https://app.acme.com.evil.com", "null"] {
            let req = preflight(origin);
            let cors = Cors::with_origins(SITE, &req.headers);
            assert_eq!(cors.preflight(&req, &[Method::PUT]).map(|r| r.status), None);
            let res = cors.apply(RawResponse::new(StatusCode::OK));
            assert_eq!(res.header_str("access-control-allow-origin"), None);
            assert_eq!(res.header_str("vary"), Some("Origin"));
        }
    }

    #[test]
    fn without_allowed_origins_responses_do_not_change() {
        let cors = Cors::with_origins("", &preflight(SITE).headers);
        assert!(cors.apply(RawResponse::new(StatusCode::OK)).headers.is_empty());
    }

    #[test]
    fn a_star_allows_every_website_and_the_app_can_override() {
        let cors = Cors::with_origins("*", &preflight("https://any.com").headers);
        let res = cors.apply(RawResponse::new(StatusCode::OK));
        assert_eq!(res.header_str("access-control-allow-origin"), Some("*"));
        assert_eq!(res.header_str("vary"), None);
        let own = RawResponse::new(StatusCode::OK).with_header("access-control-allow-origin", "https://only.com");
        assert_eq!(cors.apply(own).header_str("access-control-allow-origin"), Some("https://only.com"));
    }
}
