//! What runs in the app's pods: a server for requests, and in `work` also the handlers of changes, messages and schedules.

use crate::platform::K8sPlatform;
use crate::sign::{allows, Purpose};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use rondine::http::{ApiError, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use rondine::limits::MAX_BODY_BYTES;
use rondine::{App, Ctx, Platform, Result};
use rondine_fetch::server::{self, Stop};
use rondine_postgres::{Kind, Uploads, Worker};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::{interval, MissedTickBehavior};

const NAME: &str = "rondine-k8s";
/// Makes the version that answers the only one that counts, see [`Worker::settle`].
pub const SETTLE: &str = "/_rondine/settle";

/// How often `work` asks the database whether anything is due, for each kind of work.
const ASK: Duration = Duration::from_secs(1);
/// How often it looks for new files, and removes expired documents.
const LOOK: Duration = Duration::from_secs(10);
const PURGE: Duration = Duration::from_secs(60);

/// How many of each kind run at the same time in one process.
fn at_once(kind: Kind) -> usize {
    match kind {
        Kind::Changes => 5,
        Kind::Message => 10,
        Kind::Schedule => 4,
    }
}

/// The app with everything one request or one piece of work needs.
#[derive(Clone)]
pub struct Service {
    app: Arc<App>,
    ctx: Ctx,
    platform: Arc<K8sPlatform>,
    worker: Arc<Worker>,
    uploads: Arc<Uploads>,
}

impl Service {
    /// `leader` says whether schedules that run once globally run here.
    pub fn new(app: App, platform: K8sPlatform, leader: bool) -> Self {
        let (app, platform) = (Arc::new(app), Arc::new(platform));
        let ctx = Ctx::new(platform.clone());
        let worker = Worker::new(app.clone(), ctx.clone(), platform.db().clone(), leader);
        let uploads = Uploads::new(&app, platform.db().clone(), platform.blobs());
        Service { app, ctx, platform, worker: Arc::new(worker), uploads: Arc::new(uploads) }
    }

    pub fn ctx(&self) -> &Ctx {
        &self.ctx
    }

    pub fn app(&self) -> &App {
        &self.app
    }

    pub fn worker(&self) -> &Worker {
        &self.worker
    }

    /// Before the first request: creates or updates the tables, and says which handlers this version has.
    pub async fn prepare(&self) -> Result<()> {
        self.platform.db().migrate().await?;
        self.worker.announce().await?;
        self.uploads.start().await
    }

    /// Answers one request.
    pub async fn handle(&self, mut req: RawRequest) -> RawResponse {
        if req.path.starts_with("/_rondine/") && req.path != rondine::front::PROBE {
            return self.own(&req).await.unwrap_or_else(|| ApiError::not_found(format!("no route for {}", req.path)).into_response());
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

    /// What only the app itself and the `rondine` command may ask. To everyone else these routes don't exist.
    async fn own(&self, req: &RawRequest) -> Option<RawResponse> {
        let purpose = match req.path.as_str() {
            rondine::fan_out::ROUTE => Purpose::Piece,
            rondine::operate::ROUTE => Purpose::Operate,
            SETTLE => Purpose::Settle,
            _ => return None,
        };
        if req.method != Method::POST || !allows(self.platform.key(), purpose, req, self.platform.now()) {
            return None;
        }
        Some(match purpose {
            Purpose::Piece => {
                let mut res = RawResponse::new(StatusCode::OK);
                res.body = bytes::Bytes::from(self.app.handle_piece(&self.ctx, &req.body).await).into();
                res
            }
            Purpose::Operate => self.app.handle_operation_http(&self.ctx, req).await,
            Purpose::Settle => match self.worker.settle().await {
                Ok(()) => RawResponse::new(StatusCode::NO_CONTENT),
                Err(e) => ApiError::new(StatusCode::SERVICE_UNAVAILABLE, e.message()).into_response(),
            },
        })
    }

    async fn handle_hyper(&self, req: hyper::Request<Incoming>) -> RawResponse {
        let (parts, body) = req.into_parts();
        let uri = parts.uri.path_and_query().map_or_else(|| "/".to_owned(), |p| p.as_str().to_owned());
        match Limited::new(body, MAX_BODY_BYTES).collect().await {
            Ok(collected) => {
                let mut raw = RawRequest::new(parts.method, &uri);
                raw.headers = parts.headers;
                raw.body = collected.to_bytes();
                let res = self.handle(raw).await;
                self.app.flush_with(&self.ctx, res).await
            }
            Err(_) => ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "request body is larger than the portable 6 MB").into_response(),
        }
    }

    /// Serves until `stop` returns. Then it accepts no more connections, ends event streams, and gives running requests and
    /// handlers up to `limit`. With `work`, it also runs what is due in the database.
    pub async fn serve_until(self, listener: TcpListener, work: bool, stop: impl Future<Output = ()>, limit: Duration) {
        let flush = self.app.flush(&self.ctx);
        let worker = self.clone();
        let handle = move |req| {
            let svc = self.clone();
            async move { svc.handle_hyper(req).await }
        };
        let background = move |stop: Stop| async move {
            if work {
                tokio::join!(worker.kind(Kind::Changes, &stop), worker.kind(Kind::Message, &stop), worker.kind(Kind::Schedule, &stop), worker.housekeeping(&stop));
            }
        };
        server::serve(NAME, listener, stop, limit, handle, background, flush).await
    }

    /// Runs one kind of work. An idle app costs one question a second; when there is work, twice as many run with each second,
    /// and a new one starts with every one that ends.
    async fn kind(&self, kind: Kind, stop: &Stop) {
        let max = at_once(kind);
        let mut running = JoinSet::new();
        let mut ask = interval(ASK);
        ask.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let more = tokio::select! {
                () = stop.stopping() => break,
                _ = ask.tick() => running.len() + 1,
                Some(done) = running.join_next() => usize::from(matches!(done, Ok(true))),
            };
            for _ in 0..more.min(max - running.len()) {
                let (svc, stop) = (self.clone(), stop.clone());
                running.spawn(async move {
                    svc.worker.run_one(kind, &stop).await.unwrap_or_else(|e| {
                        rondine::warn!(svc.ctx, "could not ask the database for work", error = e.message());
                        false
                    })
                });
            }
        }
        while running.join_next().await.is_some() {}
    }

    async fn housekeeping(&self, stop: &Stop) {
        let (mut look, mut purge) = (interval(LOOK), interval(PURGE));
        for i in [&mut look, &mut purge] {
            i.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        loop {
            let (what, done) = tokio::select! {
                () = stop.stopping() => return,
                _ = look.tick() => ("look for new files", self.uploads.look().await),
                _ = purge.tick() => ("remove expired documents", self.purge(stop).await),
            };
            if let Err(e) = done {
                rondine::warn!(self.ctx, "could not keep the app in order; trying again", doing = what, error = e.message());
            }
        }
    }

    async fn purge(&self, stop: &Stop) -> Result<usize> {
        const PAGE: u32 = 1000;
        let mut all = 0;
        while !stop.is_stopping() {
            let n = self.platform.postgres_docs().purge_expired(PAGE).await?;
            all += n;
            if n < PAGE as usize {
                break;
            }
        }
        Ok(all)
    }

    /// Runs all work that is due, for tests.
    #[doc(hidden)]
    pub async fn drain(&self) -> Result<()> {
        self.uploads.look().await?;
        self.worker.drain(&Stop::never()).await?;
        self.purge(&Stop::never()).await.map(drop)
    }
}
