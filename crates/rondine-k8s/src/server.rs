//! What runs in the app's pods: a server for requests. Those of the dispatcher run the handlers of changes, messages and schedules.

use crate::platform::K8sPlatform;
use crate::sign::{allows, is_call, sign, waking, Purpose, CALLER, HEADER};
use futures::{FutureExt, StreamExt};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use rondine::fetch::FetchRequest;
use rondine::http::{ApiError, Body, HeaderMap, HeaderName, HeaderValue, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use rondine::limits::MAX_BODY_BYTES;
use rondine::{App, BoxFuture, Ctx, Platform, Result};
use rondine_fetch::server::{self, Stop};
use rondine_postgres::{Kind, Uploads, Worker, UPKEEP};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

const NAME: &str = "rondine-k8s";
/// Makes the version that answers the only one that counts, see [`Worker::settle`].
pub const SETTLE: &str = "/_rondine/settle";

/// Runs one piece of work of the kind that the last part of the path names: a [`Kind`], or [`UPKEEP`].
pub(crate) const EVENTS: &str = "/_rondine/events/";

/// The user of the database for whoever wakes the app.
pub(crate) const DISPATCHER: &str = "dispatcher";

/// How often a pod that is awake removes expired documents.
const PURGE: Duration = Duration::from_secs(60);
/// The app tells the dispatcher again and again, with longer and longer pauses, until it hears it. What it commits within `GAP` needs
/// one call.
const AGAIN: Duration = Duration::from_millis(250);
const AGAIN_MAX: Duration = Duration::from_secs(10);
const GAP: Duration = Duration::from_millis(20);
const TELL: Duration = Duration::from_secs(2);

/// Work that goes on when whoever asked for it is gone.
type Task = Box<dyn FnOnce(Stop) -> BoxFuture<'static, ()> + Send>;

/// The app with everything one request or one piece of work needs.
#[derive(Clone)]
pub struct Service {
    app: Arc<App>,
    ctx: Ctx,
    platform: Arc<K8sPlatform>,
    worker: Arc<Worker>,
    uploads: Arc<Uploads>,
    /// What [`serve_until`](Self::serve_until) waits for at its end.
    tasks: Option<mpsc::UnboundedSender<Task>>,
}

impl Service {
    /// `leader` says whether schedules that run once globally run here.
    pub fn new(app: App, platform: K8sPlatform, leader: bool) -> Self {
        let (app, platform) = (Arc::new(app), Arc::new(platform));
        let ctx = Ctx::new(platform.clone());
        let worker = Worker::new(app.clone(), ctx.clone(), platform.db().clone(), leader);
        let uploads = Uploads::new(&app, platform.db().clone(), platform.blobs());
        Service { app, ctx, platform, worker: Arc::new(worker), uploads: Arc::new(uploads), tasks: None }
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
        self.platform.db().let_ask(DISPATCHER).await?;
        self.worker.announce().await?;
        self.uploads.start().await
    }

    /// Answers one request.
    pub async fn handle(&self, mut req: RawRequest) -> RawResponse {
        if req.path.starts_with("/_rondine/") && req.path != rondine::front::PROBE {
            return self.own(&req).await.unwrap_or_else(|| ApiError::not_found(format!("no route for {}", req.path)).into_response());
        }
        // every pod in the cluster can get here
        if self.ctx.var(rondine::calls::PRIVATE_VAR).as_deref() == Some("1") && !is_call(self.platform.key(), &req, self.platform.now()) {
            return ApiError::new(StatusCode::FORBIDDEN, "this app is private: only apps that declare a call to it can reach it").into_response();
        }
        // neither the app nor its log needs to see them
        for h in [HEADER, CALLER] {
            req.headers.remove(h);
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
            p if p.starts_with(EVENTS) => Purpose::Work,
            _ => return None,
        };
        let key = if purpose == Purpose::Work { waking(self.platform.key()).into_bytes() } else { self.platform.key().to_vec() };
        if req.method != Method::POST || !allows(&key, purpose, req, self.platform.now()) {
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
            Purpose::Work => self.work(&req.path[EVENTS.len()..]).await?,
            Purpose::Tell | Purpose::Call => return None,
        })
    }

    /// Runs one piece of work. The answer begins as soon as there is one, with 200, and ends with it; it is 204 if there is none. The
    /// work goes on if the dispatcher is gone.
    async fn work(&self, name: &str) -> Option<RawResponse> {
        let kind = Kind::named(name);
        if kind.is_none() && name != UPKEEP {
            return None;
        }
        let unavailable = |why: &str| ApiError::new(StatusCode::SERVICE_UNAVAILABLE, why).into_response();
        let (began, begins) = oneshot::channel();
        let (ended, ends) = oneshot::channel::<()>();
        let svc = self.clone();
        let task = async move |stop: Stop| {
            let mut began = Some(began);
            let done = match kind {
                Some(kind) => svc.worker.run_one_and(kind, &stop, || drop(began.take().map(|b| b.send(Ok(true))))).await,
                None => svc.upkeep(&stop).await,
            };
            if let Err(e) = &done {
                rondine::warn!(svc.ctx, "could not ask the database for work", error = e.message());
            }
            svc.app.flush(&svc.ctx).await;
            drop(began.map(|b| b.send(done)));
            drop(ended);
        };
        if !self.tasks.as_ref().is_some_and(|t| t.send(Box::new(|stop| Box::pin(task(stop)))).is_ok()) {
            return Some(unavailable("this pod is stopping"));
        }
        Some(match begins.await {
            Ok(Ok(true)) => {
                let mut res = RawResponse::new(StatusCode::OK);
                res.body = Body::stream::<_, bytes::Bytes>(futures::stream::once(ends).filter_map(|_| async { None }));
                res
            }
            Ok(Ok(false)) => RawResponse::new(StatusCode::NO_CONTENT),
            Ok(Err(e)) => unavailable(e.message()),
            Err(_) => unavailable("the work broke off"),
        })
    }

    /// Looks for new files if it is time to, and removes expired documents. Whether there was anything to do.
    async fn upkeep(&self, stop: &Stop) -> Result<bool> {
        let looked = self.uploads.look_if_due().await?;
        Ok(self.purge(stop).await? + usize::from(looked.is_some()) > 0)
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
    /// handlers up to `limit`.
    pub async fn serve_until(mut self, listener: TcpListener, stop: impl Future<Output = ()>, limit: Duration) {
        let (tasks, mut new) = mpsc::unbounded_channel::<Task>();
        let svc = self.clone();
        let flush = async move {
            // what the last requests have left
            if svc.platform.db().work().notified().now_or_never().is_some() {
                svc.tell().await;
            }
            svc.app.flush(&svc.ctx).await
        };
        let background = {
            let svc = self.clone();
            move |stop: Stop| async move {
                let keep = async { tokio::join!(svc.telling(&stop), svc.purging(&stop)) };
                let work = async {
                    let mut running = JoinSet::new();
                    loop {
                        tokio::select! {
                            () = stop.stopping() => break,
                            Some(task) = new.recv() => drop(running.spawn(task(stop.clone()))),
                            Some(_) = running.join_next() => {}
                        }
                    }
                    new.close();
                    while let Some(task) = new.recv().await {
                        running.spawn(task(stop.clone()));
                    }
                    while running.join_next().await.is_some() {}
                };
                tokio::join!(keep, work);
            }
        };
        self.tasks = Some(tasks);
        let handle = move |req| {
            let svc = self.clone();
            async move { svc.handle_hyper(req).await }
        };
        server::serve(NAME, listener, stop, limit, handle, background, flush).await
    }

    /// Tells the dispatcher about every commit that left work.
    async fn telling(&self, stop: &Stop) {
        if self.platform.tell().is_none() {
            return;
        }
        let work = self.platform.db().work();
        loop {
            tokio::select! {
                () = stop.stopping() => return,
                () = work.notified() => {}
            }
            let mut pause = AGAIN;
            while !self.tell().await {
                tokio::select! {
                    // once more at the very end
                    () = stop.stopping() => return work.notify_one(),
                    () = tokio::time::sleep(pause) => pause = (pause * 2).min(AGAIN_MAX),
                }
            }
            tokio::time::sleep(GAP).await;
        }
    }

    /// Whether the dispatcher heard it.
    async fn tell(&self) -> bool {
        let Some(url) = self.platform.tell() else { return true };
        let signature = sign(waking(self.platform.key()).as_bytes(), Purpose::Tell, b"", self.platform.now());
        let mut headers = HeaderMap::new();
        headers.extend(HeaderValue::from_str(&signature).ok().map(|v| (HeaderName::from_static(HEADER), v)));
        let req = FetchRequest { method: Method::POST, url: url.to_owned(), headers, body: Default::default(), timeout: TELL, follow_redirects: false, service: None, confidential: true, public_only: false };
        rondine_fetch::fetch(req).await.is_ok_and(|r| r.status.is_success())
    }

    async fn purging(&self, stop: &Stop) {
        loop {
            tokio::select! {
                () = stop.stopping() => return,
                () = tokio::time::sleep(PURGE) => {}
            }
            if let Err(e) = self.purge(stop).await {
                rondine::warn!(self.ctx, "could not remove expired documents; trying again", error = e.message());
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
