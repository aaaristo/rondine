//! Requests to the Kubernetes API. Objects are plain JSON: most kinds here belong to Knative or CloudNativePG.

use super::{diff, Result, PART};
use futures::stream::{self, StreamExt, TryStreamExt};
use kube::config::{KubeConfigOptions, Kubeconfig};
use kube::core::{ApiResource, GroupVersionKind};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::io::AsyncReadExt;

/// Who set a field, as the API server records it.
const MANAGER: &str = "rondine";
/// Requests at the same time.
const PARALLEL: usize = 16;
/// How long to try again while the webhook of something just installed doesn't answer yet.
const WEBHOOK: u32 = 90;
const NO_WEBHOOK: &str = "failed calling webhook";

/// Where an object is, or would be.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Ref {
    pub(super) api: String,
    pub(super) kind: String,
    pub(super) namespace: Option<String>,
    pub(super) name: String,
}

impl Ref {
    pub(super) fn new(api: &str, kind: &str, namespace: Option<&str>, name: &str) -> Ref {
        Ref { api: api.to_owned(), kind: kind.to_owned(), namespace: namespace.map(str::to_owned), name: name.to_owned() }
    }

    pub(super) fn of(object: &Value) -> Ref {
        let text = |v: &Value| v.as_str().unwrap_or_default().to_owned();
        let meta = &object["metadata"];
        Ref { api: text(&object["apiVersion"]), kind: text(&object["kind"]), namespace: meta["namespace"].as_str().map(str::to_owned), name: text(&meta["name"]) }
    }

    /// Without the version of the API: an upgrade may use a newer one for the same object.
    pub(super) fn same(&self, o: &Ref) -> bool {
        (self.group(), &self.kind, &self.namespace, &self.name) == (o.group(), &o.kind, &o.namespace, &o.name)
    }

    fn group(&self) -> &str {
        self.api.split_once('/').map_or("", |(g, _)| g)
    }

    fn path(&self) -> String {
        format!("{}/{}", collection(&self.api, &plural(&self.api, &self.kind), self.namespace.as_deref()), self.name)
    }
}

impl std::fmt::Display for Ref {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.namespace {
            Some(ns) => write!(f, "{ns}/{}", self.name),
            None => write!(f, "{}", self.name),
        }
    }
}

fn plural(api: &str, kind: &str) -> String {
    let (group, version) = api.split_once('/').unwrap_or(("", api));
    ApiResource::from_gvk(&GroupVersionKind::gvk(group, version, kind)).plural
}

fn collection(api: &str, plural: &str, namespace: Option<&str>) -> String {
    let root = if api.contains('/') { "apis" } else { "api" };
    match namespace {
        Some(ns) => format!("/{root}/{api}/namespaces/{ns}/{plural}"),
        None => format!("/{root}/{api}/{plural}"),
    }
}

/// What applying an object does.
pub(super) struct Applied {
    pub(super) object: Value,
    /// Another tool has set the same fields to something else: what the API server says about it.
    pub(super) conflict: Option<String>,
}

/// What an object in the cluster is, compared with what it should be.
pub(super) enum State {
    New,
    Same,
    /// The fields that change, and what the API server says if another tool has set some of them.
    Differs(Vec<String>, Option<String>),
}

#[derive(Clone)]
pub(super) struct Api {
    client: kube::Client,
    /// For connections to pods, where nothing may come for a while.
    patient: kube::Client,
    pub(super) address: String,
}

/// A port of this computer that leads to one of a pod, for as long as this exists.
pub(super) struct Forward {
    pub(super) address: std::net::SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Forward {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn text(e: kube::Error) -> String {
    match e {
        kube::Error::Api(s) => s.message.clone(),
        e => {
            // kube's own text leaves out the cause
            let mut out = e.to_string();
            let mut cause = std::error::Error::source(&e);
            while let Some(c) = cause {
                let c_text = c.to_string();
                if !out.contains(&c_text) {
                    out = format!("{out}: {c_text}");
                }
                cause = c.source();
            }
            out
        }
    }
}

fn code(e: &kube::Error) -> u16 {
    if let kube::Error::Api(s) = e { s.code } else { 0 }
}

impl Api {
    pub(super) async fn connect(context: &str) -> Result<Api> {
        let file = Kubeconfig::read().map_err(|e| format!("no kubeconfig: {e}"))?;
        if !file.contexts.iter().any(|c| c.name == context) {
            let names: Vec<&str> = file.contexts.iter().map(|c| c.name.as_str()).collect();
            return Err(format!("your kubeconfig has no context `{context}`; it has: {}", if names.is_empty() { "none".into() } else { names.join(", ") }));
        }
        let options = KubeConfigOptions { context: Some(context.to_owned()), ..Default::default() };
        Api::open(file, &options, &format!("context `{context}`")).await
    }

    /// With a kubeconfig that a provider gave, which is never written to a file.
    pub(super) async fn with_kubeconfig(yaml: &str, name: &str) -> Result<Api> {
        let what = format!("the cluster `{name}`");
        let file = Kubeconfig::from_yaml(yaml).map_err(|e| format!("the kubeconfig of {what}: {e}"))?;
        Api::open(file, &KubeConfigOptions::default(), &what).await
    }

    async fn open(file: Kubeconfig, options: &KubeConfigOptions, what: &str) -> Result<Api> {
        let mut config = kube::Config::from_custom_kubeconfig(file, options).await.map_err(|e| format!("{what}: {e}"))?;
        config.connect_timeout = Some(Duration::from_secs(10));
        config.read_timeout = Some(Duration::from_secs(60));
        let address = config.cluster_url.to_string();
        // with the SDKs of the clouds, more than one is compiled in, and then there is no default. One that is set stays
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let client = |config| kube::Client::try_from(config).map_err(|e| format!("{what}: {}", text(e)));
        let mut longer = config.clone();
        longer.read_timeout = Some(Duration::from_secs(900));
        let patient = client(longer)?;
        let api = Api { client: client(config)?, patient, address };
        api.request("GET", "/version", None, "").await.map_err(|e| format!("cannot reach {what}: {}", text(e)))?;
        Ok(api)
    }

    async fn request(&self, method: &str, path: &str, body: Option<&Value>, content_type: &str) -> std::result::Result<Value, kube::Error> {
        let mut b = http::Request::builder().method(method).uri(path);
        if body.is_some() {
            b = b.header("content-type", content_type);
        }
        let body = body.map(|v| v.to_string().into_bytes()).unwrap_or_default();
        self.client.request(b.body(body).map_err(kube::Error::HttpError)?).await
    }

    pub(super) async fn raw(&self, path: &str) -> Result<Value> {
        self.request("GET", path, None, "").await.map_err(text)
    }

    /// The log of a pod's own container.
    pub(super) async fn log(&self, namespace: &str, pod: &str, container: &str, more: &str) -> Result<String> {
        let path = format!("/api/v1/namespaces/{namespace}/pods/{pod}/log?container={container}{more}");
        let request = http::Request::get(path).body(Vec::new()).map_err(|e| e.to_string())?;
        self.client.request_text(request).await.map_err(|e| format!("the log of {namespace}/{pod}: {}", text(e)))
    }

    /// What applying `o` would change.
    pub(super) async fn state(&self, o: &Value) -> Result<State> {
        let r = Ref::of(o);
        let Some(live) = self.get(&r).await? else { return Ok(State::New) };
        let Some(next) = self.try_out(o).await? else { return Ok(State::Differs(vec!["can't be compared now, because a webhook doesn't answer".into()], None)) };
        let mut changes = diff::changes(&live, &next.object);
        if r.kind == "Secret" {
            // only which field it is
            changes.iter_mut().for_each(|c| *c = c.split(": ").next().unwrap_or_default().to_owned());
        }
        Ok(if changes.is_empty() { State::Same } else { State::Differs(changes, next.conflict) })
    }

    /// Makes a port of a pod reachable from this computer only, through the API server.
    pub(super) async fn forward(&self, namespace: &str, pod: &str, port: u16) -> Result<Forward> {
        let pods: kube::Api<k8s_openapi::api::core::v1::Pod> = kube::Api::namespaced(self.patient.clone(), namespace);
        let here = |e: std::io::Error| format!("cannot open a port on this computer: {e}");
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.map_err(here)?;
        let address = listener.local_addr().map_err(here)?;
        let pod = pod.to_owned();
        let task = tokio::spawn(async move {
            while let Ok((mut from, _)) = listener.accept().await {
                let (pods, pod) = (pods.clone(), pod.clone());
                tokio::spawn(async move {
                    // whoever connected sees that it ends
                    let Ok(mut to) = pods.portforward(&pod, &[port]).await else { return };
                    if let Some(mut stream) = to.take_stream(port) {
                        let _ = tokio::io::copy_bidirectional(&mut from, &mut stream).await;
                    }
                    to.abort();
                });
            }
        });
        Ok(Forward { address, task })
    }

    pub(super) async fn get(&self, r: &Ref) -> Result<Option<Value>> {
        match self.request("GET", &r.path(), None, "").await {
            Ok(v) => Ok(Some(v)),
            Err(e) if code(&e) == 404 => Ok(None),
            Err(e) => Err(format!("{} {r}: {}", r.kind, text(e))),
        }
    }

    /// Creates or changes an object. Fields that Rondine doesn't name stay as they are, and those that it no longer names go.
    pub(super) async fn apply(&self, object: &Value) -> Result<()> {
        let mut tries = 0;
        while !self.apply_now(object).await? {
            tries += 1;
            if tries > WEBHOOK {
                return Err(format!("{} {}: the webhook for it doesn't answer", object["kind"].as_str().unwrap_or_default(), Ref::of(object)));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Ok(())
    }

    /// The same, but without waiting. `false`: the webhook of Knative or CloudNativePG, which has to agree, doesn't answer.
    pub(super) async fn apply_now(&self, object: &Value) -> Result<bool> {
        match self.send(object, false).await {
            Ok(_) => Ok(true),
            Err((_, why)) if why.contains(NO_WEBHOOK) => Ok(false),
            Err((_, why)) => Err(format!("{} {}: {why}", object["kind"].as_str().unwrap_or_default(), Ref::of(object))),
        }
    }

    /// What applying an object would do. `None`: it can't be tried out, because its namespace, its kind or its webhook isn't there.
    pub(super) async fn try_out(&self, object: &Value) -> Result<Option<Applied>> {
        match self.send(object, true).await {
            Ok(a) => Ok(Some(a)),
            Err((404, _)) => Ok(None),
            Err((_, why)) if why.contains(NO_WEBHOOK) => Ok(None),
            Err((_, why)) => Err(format!("{} {}: {why}", object["kind"].as_str().unwrap_or_default(), Ref::of(object))),
        }
    }

    async fn send(&self, object: &Value, try_out: bool) -> std::result::Result<Applied, (u16, String)> {
        let mut conflict = None;
        loop {
            let path = format!("{}?fieldManager={MANAGER}&force={}&fieldValidation=Strict{}", Ref::of(object).path(), conflict.is_some(), if try_out { "&dryRun=All" } else { "" });
            match self.request("PATCH", &path, Some(object), "application/apply-patch+yaml").await {
                Ok(object) => return Ok(Applied { object, conflict }),
                Err(e) if code(&e) == 409 && conflict.is_none() => conflict = Some(text(e)),
                Err(e) => return Err((code(&e), text(e))),
            }
        }
    }

    /// Changes some fields of an object that somebody else installed.
    pub(super) async fn patch(&self, r: &Ref, patch: &Value) -> Result<()> {
        self.merge(r, "", patch).await
    }

    pub(super) async fn patch_status(&self, r: &Ref, patch: &Value) -> Result<()> {
        self.merge(r, "/status", patch).await
    }

    async fn merge(&self, r: &Ref, sub: &str, patch: &Value) -> Result<()> {
        let path = format!("{}{sub}?fieldManager={MANAGER}", r.path());
        self.request("PATCH", &path, Some(patch), "application/merge-patch+json").await.map(drop).map_err(|e| format!("{} {r}: {}", r.kind, text(e)))
    }

    /// Deletes an object with what belongs to it. One that is gone is fine.
    pub(super) async fn delete(&self, r: &Ref) -> Result<()> {
        let options = json!({ "kind": "DeleteOptions", "apiVersion": "v1", "propagationPolicy": "Background" });
        match self.request("DELETE", &r.path(), Some(&options), "application/json").await {
            Ok(_) => Ok(()),
            Err(e) if code(&e) == 404 => Ok(()),
            Err(e) => Err(format!("{} {r}: {}", r.kind, text(e))),
        }
    }

    /// Runs a script in a pod, and returns what it prints.
    pub(super) async fn exec(&self, namespace: &str, pod: &str, script: &str) -> Result<String> {
        let pods: kube::Api<k8s_openapi::api::core::v1::Pod> = kube::Api::namespaced(self.client.clone(), namespace);
        let options = kube::api::AttachParams::default().stdin(false).stdout(true).stderr(true);
        let run = async {
            let mut p = pods.exec(pod, ["sh", "-c", script], &options).await.map_err(text)?;
            let (Some(status), Some(mut stdout), Some(mut stderr)) = (p.take_status(), p.stdout(), p.stderr()) else { return Err("no answer".to_owned()) };
            let (mut out, mut log) = (Vec::new(), Vec::new());
            tokio::try_join!(stdout.read_to_end(&mut out), stderr.read_to_end(&mut log)).map_err(|e| e.to_string())?;
            if status.await.is_some_and(|s| s.status.as_deref() == Some("Success")) {
                return Ok(String::from_utf8_lossy(&out).into_owned());
            }
            // the last line says why
            Err([log, out].iter().filter_map(|t| String::from_utf8_lossy(t).lines().rfind(|l| !l.trim().is_empty()).map(str::to_owned)).next().unwrap_or_else(|| "it failed without a word".into()))
        };
        tokio::time::timeout(Duration::from_secs(120), run).await.unwrap_or_else(|_| Err("no answer after two minutes".into())).map_err(|e| format!("{namespace}/{pod}: {e}"))
    }

    /// Objects of one kind, in one namespace or in all. A kind that the cluster doesn't have has none.
    pub(super) async fn list(&self, api: &str, kind: &str, namespace: Option<&str>, selector: &str) -> Result<Vec<Value>> {
        self.list_at(api, kind, &collection(api, &plural(api, kind), namespace), selector).await
    }

    async fn list_at(&self, api: &str, kind: &str, path: &str, selector: &str) -> Result<Vec<Value>> {
        let selector = selector.replace('/', "%2F").replace('=', "%3D").replace(',', "%2C");
        let mut out = Vec::new();
        let mut next = String::new();
        loop {
            let path = format!("{path}?limit=500&labelSelector={selector}&continue={next}");
            let page = match self.request("GET", &path, None, "").await {
                Ok(v) => v,
                Err(e) if code(&e) == 404 => return Ok(out),
                Err(e) => return Err(format!("{kind}: {}", text(e))),
            };
            for item in page["items"].as_array().into_iter().flatten() {
                // the items of a list don't say what they are
                let mut item = item.clone();
                item["apiVersion"] = json!(api);
                item["kind"] = json!(kind);
                out.push(item);
            }
            match page["metadata"]["continue"].as_str() {
                Some(c) if !c.is_empty() => next = c.to_owned(),
                _ => return Ok(out),
            }
        }
    }

    /// Everything that Rondine installed. There is no list of it anywhere, so this asks for every kind that the cluster has.
    pub(super) async fn installed(&self) -> Result<Vec<Value>> {
        let mut apis = vec![("/api/v1".to_owned(), "v1".to_owned())];
        for g in self.raw("/apis").await?["groups"].as_array().into_iter().flatten() {
            let v = g["preferredVersion"]["groupVersion"].as_str().unwrap_or_default();
            apis.push((format!("/apis/{v}"), v.to_owned()));
        }
        let kinds: Vec<(String, String, String)> = stream::iter(apis)
            .map(|(path, api)| async move {
                let found = match self.request("GET", &path, None, "").await {
                    Ok(v) => v,
                    // an API whose own server is down, such as that of metrics, has nothing of ours
                    Err(e) if matches!(code(&e), 404 | 503) => Value::Null,
                    Err(e) => return Err(format!("{api}: {}", text(e))),
                };
                let kinds = found["resources"].as_array().into_iter().flatten().filter(|r| {
                    let verb = |v: &str| r["verbs"].as_array().is_some_and(|a| a.iter().any(|x| x == v));
                    // Kubernetes copies the labels of a Service to these two, and they go with it
                    let copies = ["Endpoints", "EndpointSlice"].iter().any(|k| r["kind"] == *k);
                    verb("list") && verb("delete") && !copies && !r["name"].as_str().is_some_and(|n| n.contains('/'))
                });
                let name = |r: &Value, k: &str| r[k].as_str().unwrap_or_default().to_owned();
                Ok(kinds.map(|r| (api.clone(), name(r, "kind"), format!("{path}/{}", name(r, "name")))).collect::<Vec<_>>())
            })
            .buffer_unordered(PARALLEL)
            .try_concat()
            .await?;
        let mut all: Vec<Value> = stream::iter(kinds)
            .map(|(api, kind, path)| async move { self.list_at(&api, &kind, &path, PART).await })
            .buffer_unordered(PARALLEL)
            .try_concat()
            .await?;
        // those go with their owner
        all.retain(|o| !o["metadata"]["ownerReferences"].as_array().is_some_and(|a| !a.is_empty()));
        all.sort_by_key(Ref::of);
        Ok(all)
    }
}

/// Does the same for many objects at a time, in no order.
pub(super) async fn each<T, R, F: std::future::Future<Output = Result<R>>>(items: impl IntoIterator<Item = T>, f: impl FnMut(T) -> F) -> Result<Vec<R>> {
    stream::iter(items).map(f).buffered(PARALLEL).try_collect().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths() {
        let path = |api, kind, ns| Ref::new(api, kind, ns, "x").path();
        assert_eq!(path("v1", "Namespace", None), "/api/v1/namespaces/x");
        assert_eq!(path("apps/v1", "Deployment", Some("n")), "/apis/apps/v1/namespaces/n/deployments/x");
        assert_eq!(path("policy/v1", "PodDisruptionBudget", Some("n")), "/apis/policy/v1/namespaces/n/poddisruptionbudgets/x");
        assert_eq!(path("networking.k8s.io/v1", "IngressClass", None), "/apis/networking.k8s.io/v1/ingressclasses/x");
        let v = |api| Ref::new(api, "HorizontalPodAutoscaler", Some("n"), "x");
        assert!(v("autoscaling/v2").same(&v("autoscaling/v1")) && !v("autoscaling/v2").same(&v("other/v2")));
    }
}
