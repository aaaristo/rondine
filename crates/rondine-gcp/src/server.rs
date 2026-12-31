//! The Cloud Run container: an HTTP/1.1 server on `PORT` that serves the app's endpoints
//! and receives every internal event on `/_rondine/events/...` (OIDC-authenticated).

use crate::events::{dispatch, EVENTS_PREFIX};
use crate::oidc::OidcVerifier;
use crate::platform::GcpPlatform;
use bytes::Bytes;
use rondine::http::{ApiError, IntoResponse, RawRequest, RawResponse, StatusCode};
use rondine::limits::MAX_BODY_BYTES;
use rondine::{App, Ctx, Error, Result};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

/// How internal deliveries are authenticated.
pub enum EventAuth {
    /// Google-signed OIDC tokens for the configured audience and invoker (production).
    Oidc(OidcVerifier),
    /// No check at all. Only for local experiments and tests; never deploy this.
    InsecureNone,
}

/// The app, its context and the event router: everything one request needs.
#[derive(Clone)]
pub struct Service {
    app: Arc<App>,
    ctx: Ctx,
    platform: Arc<GcpPlatform>,
    auth: Arc<EventAuth>,
    /// For the calls of this service to itself.
    own: Arc<OidcVerifier>,
}

impl Service {
    pub fn new(app: Arc<App>, platform: Arc<GcpPlatform>, auth: EventAuth) -> Self {
        let ctx = Ctx::new(platform.clone());
        let b = platform.bindings();
        let own = OidcVerifier::new(&b.endpoints.google_certs, b.service_url.clone().into_iter().collect(), b.service_account.clone());
        Service { app, ctx, platform, auth: Arc::new(auth), own: Arc::new(own) }
    }

    /// OIDC verification configured from the bindings.
    pub fn oidc_from_bindings(platform: &GcpPlatform) -> EventAuth {
        let b = platform.bindings();
        EventAuth::Oidc(OidcVerifier::new(&b.endpoints.google_certs, b.events_audience.clone(), b.events_invoker.clone()))
    }

    pub fn ctx(&self) -> &Ctx {
        &self.ctx
    }

    pub fn app(&self) -> &Arc<App> {
        &self.app
    }

    pub fn platform(&self) -> &Arc<GcpPlatform> {
        &self.platform
    }

    /// Routes an internal event without authentication (the caller vouches for it).
    pub async fn dispatch_event(&self, path: &str, headers: &rondine::http::HeaderMap, body: &[u8]) -> RawResponse {
        dispatch(&self.app, &self.ctx, &self.platform, path, headers, body).await
    }

    /// Handles one request: internal events after authentication, everything else as an app
    /// endpoint with the portable response deadline.
    pub async fn handle(&self, mut req: RawRequest) -> RawResponse {
        if req.path.starts_with(EVENTS_PREFIX) {
            if req.method != rondine::http::Method::POST {
                return ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "events are POSTed").into_response();
            }
            if let EventAuth::Oidc(v) = self.auth.as_ref() {
                if let Err(why) = v.check(req.header_str("authorization"), req.header_str("host"), &req.path).await {
                    eprintln!("rondine-gcp: rejected an event delivery to {}: {why}", req.path);
                    return ApiError::new(StatusCode::UNAUTHORIZED, "event deliveries must carry a valid token").into_response();
                }
            }
            return self.dispatch_event(&req.path, &req.headers, &req.body).await;
        }
        if let Some(key) = rondine::operate::key(&req) {
            return match self.platform.may_operate(key, self.ctx.now()).await {
                Ok(true) => self.app.handle_operation_http(&self.ctx, &req).await,
                Ok(false) => rondine::operate::refused(),
                Err(e) => {
                    rondine::warn!(self.ctx, "could not check who sends a `rondine` command", error = e.message());
                    rondine::operate::refused()
                }
            };
        }
        if req.path == rondine::fan_out::ROUTE && req.method == rondine::http::Method::POST && !self.app.piece_defs().is_empty() {
            // only for its own address, not for any host the request names
            if let Err(why) = self.own.check(req.header_str(crate::platform::OWN_TOKEN), None, &req.path).await {
                eprintln!("rondine-gcp: rejected a piece of a fan-out: {why}");
                return ApiError::forbidden("only the app itself starts pieces").into_response();
            }
            let answer = self.app.handle_piece(&self.ctx, &req.body).await;
            let mut res = RawResponse::new(StatusCode::OK);
            res.body = Bytes::from(answer).into();
            return res;
        }
        if req.path.starts_with("/_rondine/") && req.path != rondine::front::PROBE {
            return ApiError::not_found(format!("no route for {}", req.path)).into_response();
        }
        if let Some(res) = rondine::front::refuse(&self.ctx, &mut req).await {
            return res;
        }
        let deadline = self.app.deadline(&req);
        // a little longer than the deadline, which the app's own code should meet
        let cors = rondine::cors::Cors::new(&self.ctx, &req.headers);
        match tokio::time::timeout(deadline + Duration::from_secs(5), self.app.handle_http(&self.ctx, req)).await {
            Ok(res) => res,
            Err(_) => rondine::front::no_store(cors.apply(ApiError::new(StatusCode::GATEWAY_TIMEOUT, rondine::app::too_late(deadline)).into_response())),
        }
    }

    async fn handle_hyper(&self, req: hyper::Request<Incoming>) -> hyper::Response<ResBody> {
        let (parts, body) = req.into_parts();
        let uri = parts.uri.path_and_query().map(|p| p.as_str().to_owned()).unwrap_or_else(|| "/".to_owned());
        let res = match Limited::new(body, MAX_BODY_BYTES).collect().await {
            Ok(collected) => {
                let mut raw = RawRequest::new(parts.method, &uri);
                raw.headers = parts.headers;
                raw.body = collected.to_bytes();
                let res = self.handle(raw).await;
                // Cloud Run takes the CPU away once the response is complete
                self.app.flush_with(&self.ctx, res).await
            }
            Err(_) => ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "request body is larger than the portable 6 MB").into_response(),
        };
        let mut builder = hyper::Response::builder().status(res.status);
        if let Some(h) = builder.headers_mut() {
            h.extend(res.headers);
        }
        builder.body(hyper_body(res.body)).unwrap_or_else(|_| hyper::Response::new(hyper_body(Bytes::new().into())))
    }

    /// Serves until the process ends.
    pub async fn serve(self, addr: SocketAddr) -> Result<()> {
        let listener = TcpListener::bind(addr).await.map_err(|e| Error::unavailable(format!("cannot listen on {addr}: {e}")))?;
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("rondine-gcp: accept failed: {e}");
                    continue;
                }
            };
            let svc = self.clone();
            tokio::spawn(async move {
                let handler = service_fn(move |req| {
                    let svc = svc.clone();
                    async move { Ok::<_, Infallible>(svc.handle_hyper(req).await) }
                });
                if let Err(e) = http1::Builder::new().serve_connection(TokioIo::new(stream), handler).await {
                    eprintln!("rondine-gcp: connection error: {e}");
                }
            });
        }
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
