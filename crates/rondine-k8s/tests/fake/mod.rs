//! The APIs of DigitalOcean and Infomaniak, as far as Rondine uses them, made from their documentation on 2027-01-01:
//! <https://github.com/digitalocean/openapi> and <https://developer.infomaniak.com/docs/api>.
//!
//! They refuse what the documentation doesn't have: unknown paths, unknown fields, values that are out of range. And they keep a
//! bill: what would cost money if it were left behind.

mod digitalocean;
mod infomaniak;
mod s3;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const TOKEN: &str = "right-token";

/// What a provider does inside a cluster.
pub trait Machines: Send + Sync {
    fn kubeconfig(&self) -> String;
    /// Nodes of a pool that should be there now.
    fn set(&self, pool: &str, zone: Option<&str>, count: u64);
    /// Disks that Kubernetes ordered.
    fn disks(&self) -> Vec<String>;
    fn balancers(&self) -> Vec<String>;
}

#[derive(Default)]
pub struct State {
    pub next: u64,
    /// Looks at something new until it is ready.
    pub slow: u32,
    pub clusters: Vec<Value>,
    /// Cluster → what was ordered for it and is still there.
    pub disks: BTreeSet<String>,
    pub balancers: BTreeSet<String>,
    pub users: Vec<Value>,
    /// Infomaniak: `access`, `secret`, `user`. DigitalOcean: as in the API.
    pub keys: Vec<Value>,
    /// Bucket → its files.
    pub buckets: BTreeMap<String, BTreeMap<String, String>>,
    /// Names of buckets that somebody else has.
    pub taken: BTreeSet<String>,
    /// Requests of a key that the storage still refuses.
    pub unknown: BTreeMap<String, u32>,
    /// Everything that wasn't a GET.
    pub writes: Vec<String>,
    /// The next answers are these instead.
    pub trouble: Vec<(u16, &'static str)>,
    /// The next order is carried out, and its answer gets lost.
    pub lose_answer: bool,
    /// What the next new pool ends as.
    pub pool_ends: Option<(&'static str, &'static str)>,
}

impl State {
    pub fn id(&mut self) -> u64 {
        self.next += 1;
        1000 + self.next
    }
}

#[derive(Clone)]
pub struct Fake {
    pub state: Arc<Mutex<State>>,
    pub machines: Option<Arc<dyn Machines>>,
    pub address: String,
}

pub type Answer = (u16, Value);

/// The fields of a body: every one has to be known, and those with `*` have to be there.
pub fn fields(body: &Value, known: &[&str]) -> Result<(), String> {
    let o = body.as_object().ok_or("the body is no object")?;
    let name = |k: &str| k.trim_start_matches('*').to_owned();
    if let Some(k) = o.keys().find(|k| !known.iter().any(|x| name(x) == **k)) {
        return Err(format!("unknown field {k}"));
    }
    match known.iter().find(|k| k.starts_with('*') && o.get(&name(k)).is_none_or(Value::is_null)) {
        Some(k) => Err(format!("{} is missing", name(k))),
        None => Ok(()),
    }
}

impl Fake {
    pub async fn start(machines: Option<Arc<dyn Machines>>) -> Fake {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fake = Fake { state: Arc::default(), machines, address: format!("http://{}", listener.local_addr().unwrap()) };
        let served = fake.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { return };
                let fake = served.clone();
                let service = hyper::service::service_fn(move |r: Request<hyper::body::Incoming>| {
                    let fake = fake.clone();
                    async move { Ok::<_, std::convert::Infallible>(fake.answer(r).await) }
                });
                tokio::spawn(hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), service));
            }
        });
        fake
    }

    pub fn endpoints(&self) -> rondine_k8s::provision::Endpoints {
        let poll = Duration::from_millis(if self.machines.is_some() { 1000 } else { 10 });
        rondine_k8s::provision::Endpoints { api: Some(self.address.clone()), s3: Some(format!("{}/s3", self.address)), poll: Some(poll) }
    }

    pub fn writes(&self) -> Vec<String> {
        std::mem::take(&mut self.state.lock().unwrap().writes)
    }

    /// What costs money now.
    pub fn bill(&self) -> Vec<String> {
        let s = self.state.lock().unwrap();
        let clusters = s.clusters.iter().map(|c| format!("cluster {}", c["name"].as_str().unwrap()));
        let pools = s.clusters.iter().flat_map(|c| c["node_pools"].as_array().unwrap()).map(|p| format!("nodes {}", p["name"].as_str().unwrap()));
        let rest = s.disks.iter().map(|d| format!("disk {d}")).chain(s.balancers.iter().map(|d| format!("load balancer {d}")));
        clusters.chain(pools).chain(rest).chain(s.buckets.keys().map(|b| format!("bucket {b}"))).collect()
    }

    /// Takes over what Kubernetes has ordered and given back. Without a cluster, nobody gives anything back.
    fn look_inside(&self) {
        let Some(m) = &self.machines else { return };
        if !self.state.lock().unwrap().clusters.is_empty() {
            let (disks, balancers) = (m.disks(), m.balancers());
            let mut s = self.state.lock().unwrap();
            s.disks = disks.into_iter().collect();
            s.balancers = balancers.into_iter().collect();
        }
    }

    async fn answer(&self, r: Request<hyper::body::Incoming>) -> Response<Full<Bytes>> {
        let (method, uri, headers) = (r.method().clone(), r.uri().clone(), r.headers().clone());
        let bytes = r.into_body().collect().await.unwrap().to_bytes();
        let query = uri.query().unwrap_or_default().to_owned();
        if let Some(path) = uri.path().strip_prefix("/s3") {
            let (status, xml) = self.s3(&method, path, &query, &headers, &bytes);
            return Response::builder().status(status).header("content-type", "application/xml").body(Full::new(Bytes::from(xml))).unwrap();
        }
        if method != Method::GET {
            self.state.lock().unwrap().writes.push(format!("{method} {}", uri.path()));
        }
        let lost = method == Method::POST && std::mem::take(&mut self.state.lock().unwrap().lose_answer);
        let fake = self.clone();
        // kubectl takes its time
        let (status, value) = tokio::task::spawn_blocking(move || fake.api(&method, uri.path(), &query, &headers, &bytes)).await.unwrap();
        let (status, value) = if lost { (502, Value::Null) } else { (status, value) };
        let b = Response::builder().status(status);
        match value {
            Value::String(yaml) => b.header("content-type", "application/yaml").body(Full::new(Bytes::from(yaml))).unwrap(),
            Value::Null => b.body(Full::default()).unwrap(),
            v => b.header("content-type", "application/json").body(Full::new(Bytes::from(v.to_string()))).unwrap(),
        }
    }

    fn api(&self, method: &Method, path: &str, query: &str, headers: &hyper::HeaderMap, bytes: &[u8]) -> Answer {
        let trouble = self.state.lock().unwrap().trouble.pop();
        if let Some((status, text)) = trouble {
            return (status, if text.is_empty() { Value::Null } else { json!(text) });
        }
        let allowed = headers.get("authorization").is_some_and(|h| h == &format!("Bearer {TOKEN}"));
        let body: Value = if bytes.is_empty() { Value::Null } else { serde_json::from_slice(bytes).expect("a body that is JSON") };
        let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
        self.look_inside();
        let query: BTreeMap<&str, &str> = query.split('&').filter_map(|p| p.split_once('=')).collect();
        if parts[0] == "v2" { self.digitalocean(method, &parts[1..], &query, &body, allowed) } else { self.infomaniak(method, &parts, &query, &body, allowed) }
    }
}
