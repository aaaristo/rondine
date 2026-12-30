//! A stand-in for Azure's front end, which passes requests on to the app in this process.

use http_body_util::{BodyExt, Full};
use rondine::http::RawRequest;
use rondine_azure::handler::Handler;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};

pub struct Front {
    pub handler: OnceLock<Arc<Handler>>,
    limit: usize,
    running: AtomicUsize,
    pub most: AtomicUsize,
    pub refused: AtomicUsize,
}

impl Front {
    /// With at most `limit` requests at once. Returns the address of the app too.
    pub async fn start(limit: usize) -> (Arc<Front>, String) {
        let front = Arc::new(Front { handler: OnceLock::new(), limit, running: Default::default(), most: Default::default(), refused: Default::default() });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let f = front.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let f = f.clone();
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req| {
                        let f = f.clone();
                        async move { Ok::<_, std::convert::Infallible>(f.answer(req).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new().serve_connection(hyper_util::rt::TokioIo::new(stream), service).await;
                });
            }
        });
        (front, address)
    }

    async fn answer(&self, req: hyper::Request<hyper::body::Incoming>) -> hyper::Response<Full<bytes::Bytes>> {
        let reply = |status: u16, body: Vec<u8>| hyper::Response::builder().status(status).body(Full::new(body.into())).unwrap();
        let running = self.running.fetch_add(1, SeqCst) + 1;
        if running > self.limit {
            self.running.fetch_sub(1, SeqCst);
            self.refused.fetch_add(1, SeqCst);
            return reply(429, Vec::new());
        }
        self.most.fetch_max(running, SeqCst);
        let (parts, body) = req.into_parts();
        let mut raw = RawRequest::new(parts.method, &parts.uri.to_string());
        raw.headers = parts.headers;
        raw.headers.insert("x-forwarded-for", "192.0.2.1".parse().unwrap());
        raw.body = body.collect().await.unwrap().to_bytes();
        let res = self.handler.get().expect("the app").route(raw).await;
        self.running.fetch_sub(1, SeqCst);
        reply(res.status.as_u16(), res.body.collect().await.unwrap().to_vec())
    }
}
