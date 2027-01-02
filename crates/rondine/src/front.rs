//! What is in front of an app that has its own domain: a CDN adds a secret header, and the app refuses
//! requests without it. The names here are shared by the adapters, their provisioners and the CLI.
//!
//! `docs/design/custom-domains.md` explains the whole of it.

use crate::ctx::Ctx;
use crate::http::{ApiError, HeaderMap, IntoResponse, RawRequest, RawResponse, StatusCode};
use crate::log::{Level, Line};

/// The header that proves that a request came through the front.
pub const HEADER: &str = "x-rondine-front";
/// The secret with the header's value. `rondine up` creates it.
pub const SECRET: &str = "RONDINE_FRONT_SECRET";
/// `1` once the front works: from then on the header is required.
pub const REQUIRED_VAR: &str = "RONDINE_FRONT";
/// The domain that `rondine up` set up, as [`Setup::to_text`]. The next `up` compares it with the code.
pub const DOMAIN_VAR: &str = "RONDINE_DOMAIN";
/// The Cloudflare account with the generated Worker that receives the app's emails (see [`crate::mailbox`]).
pub const MAIL_VAR: &str = "RONDINE_MAIL";

/// Answers 204 if the request has the right header, else 404. `rondine up` asks for it at the domain, so it only
/// requires the header once all of the way works.
pub const PROBE: &str = "/_rondine/front";

/// Compares without telling by the time it takes how much was right.
pub(crate) fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && std::hint::black_box(a.iter().zip(b).fold(0u8, |d, (x, y)| d | (x ^ y))) == 0
}

/// Whether a request from outside may reach the app: `Some` is the answer to one that may not. Adapters ask
/// this before [`App::handle_http`](crate::App::handle_http), except for requests that the cloud has already
/// checked. Takes the header out of the request, so that neither the app nor the log ever sees it.
pub async fn refuse(ctx: &Ctx, req: &mut RawRequest) -> Option<RawResponse> {
    let sent = req.headers.remove(HEADER);
    if req.path == PROBE {
        let want = ctx.secret(SECRET).await.unwrap_or_default();
        let through = !want.is_empty() && sent.is_some_and(|h| same(h.as_bytes(), want.as_bytes()));
        return Some(no_store(RawResponse::new(if through { StatusCode::NO_CONTENT } else { StatusCode::NOT_FOUND })));
    }
    if ctx.var(REQUIRED_VAR).as_deref() != Some("1") {
        return None;
    }
    let no = |status, text: &str| Some(no_store(ApiError::new(status, text).into_response()));
    match ctx.secret(SECRET).await {
        Ok(want) if want.is_empty() => no(StatusCode::SERVICE_UNAVAILABLE, "the app is not set up completely"),
        Ok(want) if sent.is_some_and(|h| same(h.as_bytes(), want.as_bytes())) => None,
        Ok(_) => no(StatusCode::FORBIDDEN, "this address is not open to the public; use the app's domain"),
        // never let requests in because of an error
        Err(e) => {
            ctx.write(Line::new(ctx, Level::Error, format!("the secret of the app's domain can't be read: {}", e.message())));
            no(StatusCode::SERVICE_UNAVAILABLE, "the app is not set up completely")
        }
    }
}

/// CDNs disagree about answers that say nothing about caching, and some keep them for hours. So an answer
/// without `cache-control` or `expires` gets `no-store`.
pub fn no_store(mut res: RawResponse) -> RawResponse {
    default_no_store(&mut res.headers);
    res
}

pub fn default_no_store(headers: &mut HeaderMap) {
    if !headers.contains_key("cache-control") && !headers.contains_key("expires") {
        headers.insert("cache-control", crate::http::HeaderValue::from_static("no-store"));
    }
}

/// What a target has set up: the domain, and the Cloudflare account if a generated Worker has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Setup {
    pub domain: String,
    pub cloudflare: Option<String>,
}

impl Setup {
    /// `app.example.com`, or `app.example.com@<account>`.
    pub fn to_text(&self) -> String {
        match &self.cloudflare {
            Some(account) => format!("{}@{account}", self.domain),
            None => self.domain.clone(),
        }
    }
    pub fn parse(text: &str) -> Option<Self> {
        let (domain, account) = text.split_once('@').map_or((text, None), |(d, a)| (d, Some(a)));
        (!domain.is_empty()).then(|| Setup { domain: domain.to_owned(), cloudflare: account.map(str::to_owned) })
    }
}

/// What a deployed app says about its domain, and about what else is in front of it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Deployed {
    pub setup: Option<Setup>,
    /// Whether the app already requires the secret header.
    pub required: bool,
    /// The Cloudflare account with the Worker for its emails.
    pub mail: Option<String>,
}

impl Deployed {
    /// From the variables of the deployed app.
    pub fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        Deployed { setup: var(DOMAIN_VAR).as_deref().and_then(Setup::parse), required: var(REQUIRED_VAR).as_deref() == Some("1"), mail: var(MAIL_VAR).filter(|a| !a.is_empty()) }
    }
}

/// The variables of a target with a domain; the opposite of [`Deployed::from_vars`].
pub fn vars(d: &Deployed) -> Vec<(&'static str, String)> {
    let mut out: Vec<_> = d.setup.iter().map(|s| (DOMAIN_VAR, s.to_text())).collect();
    if d.required {
        out.push((REQUIRED_VAR, "1".to_owned()));
    }
    out.extend(d.mail.iter().map(|account| (MAIL_VAR, account.clone())));
    out
}

/// Who does what about a DNS record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordState {
    /// The zone isn't in the target's account.
    AddIt,
    /// `rondine up` adds it.
    Added,
    Present,
    /// The name has something else, which Rondine doesn't touch.
    Conflict(String),
    /// Things work without it, but better with it.
    Recommended,
}

/// One DNS record that a domain needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub kind: String,
    pub name: String,
    /// `None` until the cloud says it.
    pub value: Option<String>,
    pub why: &'static str,
    pub state: RecordState,
}

/// How far setting up a domain got.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Progress {
    /// Everything exists; only DNS records that Rondine can't add may still be missing.
    pub ready: bool,
    pub records: Vec<Record>,
}

pub const PROVES: &str = "proves that the domain is yours";
pub const SENDS: &str = "sends visitors to the app";

impl Record {
    pub fn new(kind: &str, name: &str, value: Option<String>, why: &'static str, state: RecordState) -> Self {
        Record { kind: kind.to_owned(), name: bare(name), value, why, state }
    }
}

/// Without the dot at the end, in lower case: DNS names are the same with and without.
pub fn bare(name: &str) -> String {
    name.trim_end_matches('.').to_ascii_lowercase()
}

/// The zones that could contain `domain`, the closest one first: `a.b.example.com`, `b.example.com`, `example.com`.
pub fn zones(domain: &str) -> Vec<&str> {
    let mut out = vec![domain];
    let mut rest = domain;
    while let Some((_, parent)) = rest.split_once('.') {
        if !parent.contains('.') {
            break;
        }
        out.push(parent);
        rest = parent;
    }
    out
}

/// The closest of `have` (zone name and anything about it) that contains `domain`.
pub fn zone_of<T>(domain: &str, have: impl IntoIterator<Item = (String, T)>) -> Option<(String, T)> {
    let candidates = zones(domain);
    let at = |name: &str| candidates.iter().position(|z| *z == bare(name));
    have.into_iter().filter_map(|(name, x)| Some((at(&name)?, (bare(&name), x)))).min_by_key(|(at, _)| *at).map(|(_, z)| z)
}

/// Why `domain` can't be a target's domain.
pub fn check_domain(domain: &str) -> Result<(), String> {
    let no = |why: &str| Err(format!("`{domain}` is not a domain: {why}"));
    if domain.contains("://") || domain.contains('/') || domain.contains(':') {
        return no("give only the name, like `app.example.com`");
    }
    if domain.contains('*') {
        return no("a target has one name, without `*`");
    }
    if domain.len() > 253 || !domain.contains('.') {
        return no("it needs at least two parts, like `example.com`");
    }
    for label in domain.split('.') {
        if label.is_empty() || label.len() > 63 || label.starts_with('-') || label.ends_with('-') {
            return no("a part of it is empty, too long, or starts or ends with `-`");
        }
        if !label.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
            return no("use lower case letters, digits and `-`; write other letters as punycode (`xn--…`)");
        }
    }
    if domain.rsplit('.').next().is_some_and(|tld| tld.bytes().all(|b| b.is_ascii_digit())) {
        return no("it looks like an IP address");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domains() {
        for ok in ["example.com", "app.example.com", "xn--bcher-kva.example", "a-b.example.co.uk"] {
            assert_eq!(check_domain(ok), Ok(()), "{ok}");
        }
        for bad in ["", "localhost", "https://app.example.com", "app.example.com/x", "app.example.com:443", "*.example.com", "App.example.com", "bücher.example", "a..example.com", "-a.example.com", "app.example.com.", "10.0.0.1"] {
            assert!(check_domain(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_closest_zone_wins() {
        assert_eq!(zones("a.b.example.com"), ["a.b.example.com", "b.example.com", "example.com"]);
        let have = |names: &[&str]| names.iter().enumerate().map(|(i, n)| (n.to_string(), i)).collect::<Vec<_>>();
        assert_eq!(zone_of("a.b.example.com", have(&["example.com.", "B.example.com.", "other.com."])), Some(("b.example.com".into(), 1)));
        assert_eq!(zone_of("a.example.com", have(&["ample.com", "x.a.example.com", "com"])), None);
    }

    #[test]
    fn what_is_deployed_survives_the_variables() {
        for setup in [None, Some(Setup { domain: "a.example.com".into(), cloudflare: None }), Some(Setup { domain: "a.example.com".into(), cloudflare: Some("0123".into()) })] {
            for required in [false, true] {
                let d = Deployed { setup: setup.clone(), required, mail: required.then(|| "acc".to_owned()) };
                let vars = vars(&d);
                assert_eq!(Deployed::from_vars(|k| vars.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone())), d);
            }
        }
    }

    #[test]
    fn only_silence_becomes_no_store() {
        let cc = |r: RawResponse| no_store(r).header_str("cache-control").map(str::to_owned);
        let ok = || RawResponse::new(StatusCode::OK);
        assert_eq!(cc(ok()).as_deref(), Some("no-store"));
        assert_eq!(cc(ok().with_header("cache-control", "public, max-age=60")).as_deref(), Some("public, max-age=60"));
        assert_eq!(cc(ok().with_header("expires", "Thu, 01 Jan 2099 00:00:00 GMT")), None);
    }

    #[test]
    fn comparison() {
        assert!(same(b"abc", b"abc"));
        assert!(!same(b"abc", b"abd") && !same(b"abc", b"ab") && !same(b"", b"a"));
    }
}
