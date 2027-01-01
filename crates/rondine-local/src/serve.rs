use crate::blobs::SqliteBlobStore;
use crate::runtime::LocalRuntime;
use crate::test_users::TOKEN_PATH;
use bytes::Bytes;
use rondine::app::percent_decode;
use rondine::blob::BlobStore;
use rondine::http::{ApiError, IntoResponse, RawRequest, RawResponse, StatusCode};
use rondine::limits::{MAX_BODY_BYTES, MAX_PART_BYTES};
use rondine::{Error, Result, Timestamp};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use tokio::net::TcpListener;

pub(crate) const BLOB_PREFIX: &str = "/_rondine/blobs/";
/// What one request can upload to a bucket, as on Cloudflare's Free and Pro plans. A larger file needs parts.
const MAX_LINK_BYTES: usize = 100_000_000;
const _: () = assert!(MAX_PART_BYTES <= MAX_LINK_BYTES as u64);
const REPLICATE_PREFIX: &str = "/_rondine/replicate";

#[derive(serde::Deserialize)]
struct ReplicateBody {
    writes: Vec<rondine::store::ReplicatedWrite>,
}

impl LocalRuntime {
    /// Serves HTTP on `addr` and runs schedules, the change feed and queues in the background.
    pub async fn serve(&self, addr: SocketAddr) -> Result<()> {
        let listener = TcpListener::bind(addr).await.map_err(|e| Error::unavailable(format!("cannot listen on {addr}: {e}")))?;
        self.serve_listener(listener).await
    }

    /// Like [`LocalRuntime::serve`], on a listener the caller bound (port 0 in tests).
    pub async fn serve_listener(&self, listener: TcpListener) -> Result<()> {
        let local = listener.local_addr().map_err(|e| Error::internal(e.to_string()))?;
        self.set_base_url(format!("http://{local}"));
        let bg = self.clone();
        tokio::spawn(async move { bg.run_background().await });
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("rondine-local: accept failed: {e}");
                    continue;
                }
            };
            let rt = self.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req| {
                    let rt = rt.clone();
                    async move { Ok::<_, Infallible>(rt.handle_hyper(req).await) }
                });
                if let Err(e) = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await {
                    eprintln!("rondine-local: connection error: {e}");
                }
            });
        }
    }

    async fn handle_hyper(&self, req: hyper::Request<Incoming>) -> hyper::Response<ResBody> {
        let (parts, body) = req.into_parts();
        let uri = parts.uri.path_and_query().map(|p| p.as_str().to_owned()).unwrap_or_else(|| "/".to_owned());
        let to_bucket = uri.starts_with(BLOB_PREFIX);
        let res = match Limited::new(body, if to_bucket { MAX_LINK_BYTES } else { MAX_BODY_BYTES }).collect().await {
            Ok(collected) => {
                let mut raw = RawRequest::new(parts.method.clone(), &uri);
                raw.headers = parts.headers;
                raw.body = collected.to_bytes();
                if let Some(proof) = raw.headers.remove(crate::test_users::APP_HEADER) {
                    if proof.to_str().is_ok_and(|p| crate::test_users::is_app(p, self.now())) {
                        raw.set_from_app();
                    }
                }
                if raw.path.starts_with(BLOB_PREFIX) {
                    let cors = self.cors(&raw.headers);
                    match cors.preflight(&raw, &[rondine::http::Method::GET, rondine::http::Method::PUT]) {
                        Some(res) => res,
                        None => cors.apply(presigned(&self.platform().blobs, self.now(), raw).await),
                    }
                } else if raw.path.starts_with(REPLICATE_PREFIX) {
                    self.handle_replicate(raw).await
                } else if raw.path == TOKEN_PATH && self.has_test_users() {
                    let cors = self.cors(&raw.headers);
                    match cors.preflight(&raw, &[rondine::http::Method::POST]) {
                        Some(res) => res,
                        None => cors.apply(self.hand_out_token(&raw)),
                    }
                } else if raw.path == crate::emails::PAGE || raw.path.starts_with(&format!("{}/", crate::emails::PAGE)) {
                    self.platform().outbox.page(&raw)
                } else {
                    self.call(raw).await
                }
            }
            Err(_) if to_bucket => ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "one request uploads up to 100 MB; upload larger files in parts").into_response(),
            Err(_) => ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "request body is larger than the portable 6 MB").into_response(),
        };
        let mut builder = hyper::Response::builder().status(res.status);
        if let Some(h) = builder.headers_mut() {
            h.extend(res.headers);
        }
        builder.body(hyper_body(res.body)).unwrap_or_else(|_| hyper::Response::new(hyper_body(Bytes::new().into())))
    }

    /// A token of a test user, from its claims as JSON; only `sub` has to be there.
    fn hand_out_token(&self, req: &RawRequest) -> RawResponse {
        if req.method != rondine::http::Method::POST {
            return ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "use POST").into_response();
        }
        match serde_json::from_slice::<serde_json::Value>(&req.body) {
            Ok(claims) if claims["sub"].as_str().is_some_and(|s| !s.is_empty()) => {
                let id = claims["sub"].as_str().unwrap_or_default().to_owned();
                RawResponse::text(StatusCode::OK, self.test_token_with(&id, claims))
            }
            _ => ApiError::bad_request("send the claims of a test user as JSON, such as `{\"sub\":\"ada\"}`").into_response(),
        }
    }

    /// Endpoints peers call to replicate documents and blobs into this region.
    async fn handle_replicate(&self, req: RawRequest) -> RawResponse {
        let authorized = match self.replication_token() {
            Some(t) => req.header_str("authorization") == Some(format!("Bearer {t}").as_str()),
            None => false,
        };
        if !authorized {
            return ApiError::forbidden("replication requires the shared replication token").into_response();
        }
        let platform = self.platform();
        match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/_rondine/replicate") => {
                let body: ReplicateBody = match serde_json::from_slice(&req.body) {
                    Ok(b) => b,
                    Err(e) => return ApiError::bad_request(format!("invalid replication payload: {e}")).into_response(),
                };
                let mut applied = 0;
                for w in body.writes {
                    match rondine::store::DocStore::apply_replicated(&*platform.docs, w).await {
                        Ok(true) => applied += 1,
                        Ok(false) => {}
                        Err(e) => return e.into_response(),
                    }
                }
                RawResponse::json(StatusCode::OK, &serde_json::json!({ "applied": applied }))
            }
            (m @ ("PUT" | "DELETE"), "/_rondine/replicate/blob") => {
                let q: HashMap<String, String> =
                    serde_urlencoded::from_str(req.query.as_deref().unwrap_or("")).unwrap_or_default();
                let (Some(bucket), Some(key)) = (q.get("bucket"), q.get("key")) else {
                    return ApiError::bad_request("bucket and key are required").into_response();
                };
                if let Err(e) = rondine::names::validate_blob_key(key) {
                    return ApiError::bad_request(e).into_response();
                }
                let r = if m == "PUT" {
                    let ct = req.header_str("content-type").map(str::to_owned);
                    platform.blobs.put_inner(bucket, key, req.body, ct, false).map(|_| ())
                } else {
                    platform.blobs.delete_inner(bucket, key, false)
                };
                match r {
                    Ok(()) => RawResponse::new(StatusCode::NO_CONTENT),
                    Err(e) => e.into_response(),
                }
            }
            _ => ApiError::not_found("unknown replication endpoint").into_response(),
        }
    }
}

/// Answers a presigned request to a bucket.
pub(crate) async fn presigned(blobs: &SqliteBlobStore, now: Timestamp, req: RawRequest) -> RawResponse {
    let forbidden = || ApiError::forbidden("invalid or expired presigned URL").into_response();
    let rest = &req.path[BLOB_PREFIX.len()..];
    let Some((bucket, enc_key)) = rest.split_once('/') else { return forbidden() };
    let Some(key) = percent_decode(enc_key) else { return forbidden() };
    let q: HashMap<String, String> = serde_urlencoded::from_str(req.query.as_deref().unwrap_or("")).unwrap_or_default();
    let (Some(method), Some(exp), Some(sig)) = (q.get("method"), q.get("exp").and_then(|e| e.parse().ok()), q.get("sig")) else {
        return forbidden();
    };
    if method != req.method.as_str() {
        return forbidden();
    }
    if let Some(id) = q.get("upload") {
        let Some(number) = q.get("part").and_then(|n| n.parse().ok()) else { return forbidden() };
        if method != "PUT" || !blobs.presigner.verify(&crate::blobs::part_scope(id, number), bucket, &key, exp, sig, now) {
            return forbidden();
        }
        return match blobs.put_part(rondine::upload::UploadAt { bucket, key: &key, id }, number, req.body).await {
            Ok(()) => RawResponse::new(StatusCode::OK),
            Err(e) => e.into_response(),
        };
    }
    if !blobs.presigner.verify(method, bucket, &key, exp, sig, now) {
        return forbidden();
    }
    match method.as_str() {
        "GET" if req.headers.contains_key("range") => {
            let Some(range) = req.header_str("range").and_then(parse_range) else {
                return ApiError::new(StatusCode::RANGE_NOT_SATISFIABLE, "unsupported Range header").into_response();
            };
            match blobs.get_range(bucket, &key, range).await {
                Ok(Some(r)) => {
                    let end = r.start + r.bytes.len() as u64;
                    let mut res = RawResponse::new(StatusCode::PARTIAL_CONTENT)
                        .with_header("content-range", &format!("bytes {}-{}/{}", r.start, end.saturating_sub(1), r.total_size))
                        .with_header("etag", &r.etag)
                        .with_body(r.bytes);
                    if let Some(ct) = &r.content_type {
                        res = res.with_header("content-type", ct);
                    }
                    res
                }
                Ok(None) => ApiError::not_found("blob not found").into_response(),
                Err(e) if e.kind() == rondine::ErrorKind::Invalid => {
                    ApiError::new(StatusCode::RANGE_NOT_SATISFIABLE, e.message()).into_response()
                }
                Err(e) => e.into_response(),
            }
        }
        "GET" => match blobs.get(bucket, &key).await {
            Ok(Some(b)) => {
                let mut res = RawResponse::new(StatusCode::OK).with_body(b.bytes).with_header("etag", &b.etag);
                if let Some(ct) = &b.content_type {
                    res = res.with_header("content-type", ct);
                }
                res
            }
            Ok(None) => ApiError::not_found("blob not found").into_response(),
            Err(e) => e.into_response(),
        },
        "PUT" => {
            let ct = req.header_str("content-type").map(str::to_owned);
            match blobs.put(bucket, &key, req.body, ct).await {
                Ok(info) => RawResponse::new(StatusCode::OK).with_header("etag", &info.etag),
                Err(e) => e.into_response(),
            }
        }
        _ => forbidden(),
    }
}

/// The response body hyper sends: buffered, or chunked and flushed chunk by chunk.
type ResBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

fn hyper_body(body: rondine::http::Body) -> ResBody {
    use futures::StreamExt;
    match body {
        rondine::http::Body::Full(b) => Full::new(b).map_err(|never| match never {}).boxed_unsync(),
        rondine::http::Body::Stream(s) => http_body_util::StreamBody::new(
            s.map(|chunk| chunk.map(hyper::body::Frame::data).map_err(|e| std::io::Error::other(e.to_string()))),
        )
        .boxed_unsync(),
    }
}

/// A single-range `Range` header: `bytes=0-99`, `bytes=100-` or `bytes=-512`.
fn parse_range(h: &str) -> Option<rondine::blob::ByteRange> {
    use rondine::blob::ByteRange;
    let spec = h.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (a, b) = spec.split_once('-')?;
    match (a.trim(), b.trim()) {
        ("", n) => n.parse().ok().filter(|n| *n > 0).map(ByteRange::Last),
        (s, "") => Some(ByteRange::From { start: s.parse().ok()?, end: None }),
        (s, e) => {
            let (s, e): (u64, u64) = (s.parse().ok()?, e.parse().ok()?);
            (e >= s).then_some(ByteRange::From { start: s, end: Some(e + 1) })
        }
    }
}
