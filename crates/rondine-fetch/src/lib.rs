//! `ctx.fetch` for adapters that run natively (local, AWS, Azure, GCP): shared HTTP clients, with rustls. Cloudflare uses the Workers runtime's `fetch` instead.

#[cfg(feature = "images")]
pub mod image;
#[cfg(feature = "jobs")]
pub mod job;

use rondine::fetch::{FetchRequest, FetchResponse, FetchStream};
use rondine::limits::MAX_FETCH_RESPONSE_BYTES;
use rondine::{BoxFuture, Error, Result};
use std::sync::OnceLock;

fn client(follow_redirects: bool) -> &'static reqwest::Client {
    static FOLLOWING: OnceLock<reqwest::Client> = OnceLock::new();
    static DIRECT: OnceLock<reqwest::Client> = OnceLock::new();
    let (client, policy) = if follow_redirects {
        (&FOLLOWING, reqwest::redirect::Policy::limited(10))
    } else {
        (&DIRECT, reqwest::redirect::Policy::none())
    };
    client.get_or_init(|| {
        reqwest::Client::builder()
            .user_agent(concat!("rondine/", env!("CARGO_PKG_VERSION")))
            .redirect(policy)
            .build()
            .expect("the HTTP client builds")
    })
}

/// Sends `req` and returns when the answer starts. The core applies the timeouts and limits.
pub fn fetch_stream(req: FetchRequest) -> BoxFuture<'static, Result<FetchStream>> {
    Box::pin(async move {
        let url = req.url.clone();
        let fail = move |e: reqwest::Error| Error::unavailable(format!("request to {url} failed: {e}"));
        let res = client(req.follow_redirects).request(req.method, &req.url).headers(req.headers).body(req.body).send().await.map_err(fail.clone())?;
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
        let url = req.url.clone();
        let fail = move |e: reqwest::Error| {
            let what = if e.is_timeout() { "timed out" } else { "failed" };
            Error::unavailable(format!("request to {url} {what}: {e}"))
        };
        let mut res = client(req.follow_redirects)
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
