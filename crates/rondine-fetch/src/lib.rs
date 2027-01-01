//! `ctx.fetch` for adapters that run natively (local, AWS, Azure, GCP): shared HTTP clients, with rustls. Cloudflare uses the Workers runtime's `fetch` instead.

#[cfg(feature = "images")]
pub mod image;
#[cfg(feature = "jobs")]
pub mod job;
mod public;
#[cfg(feature = "server")]
pub mod server;

use rondine::fetch::{FetchRequest, FetchResponse, FetchStream};
use rondine::limits::MAX_FETCH_RESPONSE_BYTES;
use rondine::{BoxFuture, Error, Result};
use std::sync::{Arc, OnceLock};

/// Which client a request needs.
enum Kind {
    Following,
    Direct,
    /// Without redirects, and only to addresses on the public internet.
    PublicOnly,
}

fn client(follow_redirects: bool) -> &'static reqwest::Client {
    client_of(if follow_redirects { Kind::Following } else { Kind::Direct })
}

fn client_of(kind: Kind) -> &'static reqwest::Client {
    static FOLLOWING: OnceLock<reqwest::Client> = OnceLock::new();
    static DIRECT: OnceLock<reqwest::Client> = OnceLock::new();
    static PUBLIC: OnceLock<reqwest::Client> = OnceLock::new();
    let builder = || reqwest::Client::builder().user_agent(concat!("rondine/", env!("CARGO_PKG_VERSION")));
    let none = reqwest::redirect::Policy::none;
    let (client, builder): (_, Box<dyn FnOnce() -> reqwest::ClientBuilder>) = match kind {
        Kind::Following => (&FOLLOWING, Box::new(move || builder().redirect(reqwest::redirect::Policy::limited(10)))),
        Kind::Direct => (&DIRECT, Box::new(move || builder().redirect(none()))),
        // a proxy would resolve the name itself
        Kind::PublicOnly => (&PUBLIC, Box::new(move || builder().redirect(none()).no_proxy().dns_resolver(Arc::new(public::Resolver)))),
    };
    client.get_or_init(|| builder().build().expect("the HTTP client builds"))
}

/// The client for a request whose address is allowed.
fn client_for(req: &FetchRequest) -> Result<&'static reqwest::Client> {
    req.check_address()?;
    Ok(client_of(match (req.public_only, req.follow_redirects) {
        (true, _) => Kind::PublicOnly,
        (false, true) => Kind::Following,
        (false, false) => Kind::Direct,
    }))
}

/// What to add to an error, if a proxy may be the only way out of this network. Everything else uses it.
fn ignored_proxy(public_only: bool) -> String {
    let set = |name: &&str| std::env::var_os(name).is_some_and(|v| !v.is_empty());
    let proxy = ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"].iter().any(set);
    if public_only && proxy { format!(" ({})", rondine::public_address::PROXY_IGNORED) } else { String::new() }
}

/// Sends `req` and returns when the answer starts. The core applies the timeouts and limits.
pub fn fetch_stream(req: FetchRequest) -> BoxFuture<'static, Result<FetchStream>> {
    Box::pin(async move {
        let (url, public_only) = (req.url.clone(), req.public_only);
        let fail = move |e: reqwest::Error| public::refused(&e).unwrap_or_else(|| Error::unavailable(format!("request to {url} failed: {e}{}", ignored_proxy(public_only))));
        let res = client_for(&req)?.request(req.method, &req.url).headers(req.headers).body(req.body).send().await.map_err(fail.clone())?;
        let (status, headers) = (res.status(), res.headers().clone());
        let body = futures::stream::unfold(Some(res), move |res| {
            let fail = fail.clone();
            async move {
                let mut res = res?;
                match res.chunk().await {
                    Ok(chunk) => chunk.map(|c| (Ok(c), Some(res))),
                    Err(e) => Some((Err(fail(e)), None)),
                }
            }
        });
        Ok(FetchStream { status, headers, body: Box::pin(body) })
    })
}

/// Sends `req`; network failures and timeouts are `Unavailable`.
pub fn fetch(req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
    Box::pin(async move {
        let (url, public_only) = (req.url.clone(), req.public_only);
        let fail = move |e: reqwest::Error| {
            if let Some(refused) = public::refused(&e) {
                return refused;
            }
            let what = if e.is_timeout() { "timed out" } else { "failed" };
            Error::unavailable(format!("request to {url} {what}: {e}{}", ignored_proxy(public_only)))
        };
        let mut res = client_for(&req)?
            .request(req.method, &req.url)
            .headers(req.headers)
            .body(req.body)
            .timeout(req.timeout)
            .send()
            .await
            .map_err(fail.clone())?;
        if res.content_length().is_some_and(|n| n as usize > MAX_FETCH_RESPONSE_BYTES) {
            return Err(Error::limit_exceeded("fetch response is larger than the portable 20 MB"));
        }
        let (status, headers) = (res.status(), res.headers().clone());
        let mut body = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(fail.clone())? {
            body.extend_from_slice(&chunk);
            if body.len() > MAX_FETCH_RESPONSE_BYTES {
                return Err(Error::limit_exceeded("fetch response is larger than the portable 20 MB"));
            }
        }
        Ok(FetchResponse { status, headers, body: body.into() })
    })
}

/// Sends a piece of a fan-out to the app's own address (`https://...`), with `headers` that prove who calls.
pub async fn run_piece(service: &str, headers: rondine::http::HeaderMap, call: rondine::fan_out::PieceCall) -> rondine::fan_out::Outcome {
    use rondine::fan_out::{Outcome, ROUTE};
    let url = format!("{}{ROUTE}", service.trim_end_matches('/'));
    let sent = client(false).post(url).headers(headers).header("content-type", "application/json").body(call.body).send().await;
    // the address is of no use to whoever reads the error
    let failed = |e: reqwest::Error| {
        // without a connection, nothing was sent
        let refused = e.is_connect();
        let why = format!("no connection to the app itself: {}", e.without_url());
        if refused { Outcome::Refused(why) } else { Outcome::Failed(Error::unavailable(why)) }
    };
    let res = match sent {
        Ok(res) => res,
        Err(e) => return failed(e),
    };
    match res.status().as_u16() {
        200 => match res.bytes().await {
            Ok(body) => Outcome::Answer(body),
            Err(e) => Outcome::Failed(Error::unavailable(format!("the answer broke off: {}", e.without_url()))),
        },
        429 => Outcome::Refused("too many requests are running (HTTP 429)".into()),
        // permissions take some minutes to work after the first deployment
        status @ (401 | 403) => Outcome::Refused(format!("the app may not call itself yet (HTTP {status})")),
        status => Outcome::Failed(Error::unavailable(format!("the call of the app to itself failed (HTTP {status})"))),
    }
}
