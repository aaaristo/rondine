//! The images of the shared parts in a registry of one's own, for clusters that can't or may not reach those of others.

use super::api::{Api, Ref};
use super::app::ship::{login, sign_in};
use super::dispatcher;
use super::{ClusterSpec, Result, NAMESPACE};
use rondine_fetch::image;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Where the releases have their images.
const ORIGINS: [&str; 3] = ["docker.io/", "gcr.io/", "ghcr.io/"];
/// The one that this version of CloudNativePG takes if nobody says another.
const PGBOUNCER: &str = "ghcr.io/cloudnative-pg/pgbouncer:1.26.1";

/// An annotation that changes with the certificate.
pub(super) const CERTIFICATE: &str = "rondine/certificate";

/// An image that the cluster gets from its own registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Moved {
    pub(super) from: String,
    pub(super) to: String,
}

impl Moved {
    /// The address keeps the whole name, so nothing collides. A digest becomes a tag, because only what runs on amd64 is copied, and that
    /// has another digest than all versions together.
    fn new(from: &str, mirror: &str) -> Moved {
        let (name, tag) = match from.split_once('@') {
            Some((name, digest)) => (name, digest.replace(':', "-")),
            None => from.rsplit_once(':').map(|(n, t)| (n, t.to_owned())).unwrap_or((from, "latest".into())),
        };
        Moved { from: from.to_owned(), to: format!("{}/{name}:{tag}", mirror.trim_end_matches('/')) }
    }

    fn path_and_tag(&self) -> (&str, &str) {
        self.to.rsplit_once(':').unwrap_or((&self.to, "latest"))
    }

    async fn auth(&self) -> Result<String> {
        let path = self.path_and_tag().0;
        sign_in(path, login(path.split('/').next().unwrap_or_default()).await?).await
    }

    pub(super) async fn is_there(&self) -> Result<bool> {
        let (path, tag) = self.path_and_tag();
        image::has(path, &self.auth().await?, tag).await.map_err(|e| e.message().to_owned())
    }

    /// From registry to registry, by this computer.
    pub(super) async fn copy(&self) -> Result<()> {
        let (path, tag) = self.path_and_tag();
        let hint = |e: rondine::Error| format!("the image {} isn't in your registry, and copying it to {} failed: {}. Without the internet, copy it there yourself, for amd64", self.from, self.to, e.message());
        image::copy(&self.from, "amd64", path, &self.auth().await?, tag).await.map_err(hint)
    }
}

fn is_image(text: &str) -> bool {
    let after = ORIGINS.iter().find_map(|o| text.strip_prefix(o));
    after.is_some_and(|a| a.contains([':', '@']) && !a.contains(|c: char| c.is_whitespace() || c == ','))
}

fn change(v: &mut Value, mirror: &str, found: &mut BTreeMap<String, Moved>) {
    match v {
        Value::String(s) if is_image(s) => {
            let m = Moved::new(s, mirror);
            s.clone_from(&m.to);
            found.insert(m.to.clone(), m);
        }
        Value::Array(all) => all.iter_mut().for_each(|v| change(v, mirror, found)),
        Value::Object(all) => all.values_mut().for_each(|v| change(v, mirror, found)),
        _ => {}
    }
}

/// Names the images in `mirror` instead, and the secret `pull` for getting them. Returns which images these are.
pub(super) fn use_mirror(all: &mut [Value], mirror: Option<&str>, pull: Option<&str>) -> Vec<Moved> {
    let Some(mirror) = mirror else { return Vec::new() };
    let mut found = BTreeMap::new();
    for o in all.iter_mut() {
        let kind = o["kind"].as_str().unwrap_or_default().to_owned();
        if kind == "Pooler" {
            o["spec"]["template"]["spec"]["containers"] = json!([{ "name": "pgbouncer", "image": PGBOUNCER }]);
        }
        change(o, mirror, &mut found);
        let pod = match kind.as_str() {
            "Deployment" | "StatefulSet" | "Pooler" => &mut o["spec"]["template"]["spec"],
            "Cluster" => &mut o["spec"],
            _ => continue,
        };
        if let Some(pull) = pull {
            pod["imagePullSecrets"] = json!([{ "name": pull }]);
        }
    }
    found.into_values().collect()
}

/// The secret for pulling, in every other namespace whose pods need it.
pub(super) async fn secrets(api: &Api, spec: &ClusterSpec, all: &[Value]) -> Result<Vec<Value>> {
    let (Some(_), Some(name)) = (&spec.images_from, &spec.pull_secret) else { return Ok(Vec::new()) };
    let found = dispatcher::pull_secret(api, name).await?;
    // each part has the namespaces of its pods, or comes after the one that has them
    let places = all.iter().filter(|o| o["kind"] == "Namespace").filter_map(|o| o["metadata"]["name"].as_str());
    Ok(places.map(|n| json!({ "apiVersion": "v1", "kind": "Secret", "metadata": { "name": name, "namespace": n }, "type": found["type"], "data": found["data"] })).collect())
}

/// Checks that there is a certificate for the addresses of the apps. Returns what tells it from another one.
pub(super) async fn certificate(api: &Api, name: &str) -> Result<String> {
    let found = api.get(&Ref::new("v1", "Secret", Some(NAMESPACE), name)).await?;
    let of = |k: &str| found.as_ref().and_then(|s| s["data"][k].as_str()).filter(|v| !v.is_empty());
    let missing = || format!("there is no secret `{name}` in the namespace `{NAMESPACE}` with a certificate. After `kubectl create namespace {NAMESPACE}`, if that is missing, make one with `kubectl create secret tls {name} -n {NAMESPACE} --cert=.. --key=..`, or let cert-manager make it");
    let (cert, _) = of("tls.crt").zip(of("tls.key")).ok_or_else(missing)?;
    Ok(Sha256::digest(cert).iter().take(6).map(|b| format!("{b:02x}")).collect())
}

/// The gateway only reads the certificate when something changes in the cluster, or after ten hours. With this, `up` has it read a new one
/// at once, because the part that reads it starts again. The one that answers requests goes on.
pub(super) fn mark(all: &mut [Value], certificate: &str) {
    for o in all.iter_mut().filter(|o| o["kind"] == "Deployment" && o["metadata"]["name"] == "net-kourier-controller") {
        o["spec"]["template"]["metadata"]["annotations"][CERTIFICATE] = json!(certificate);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn images_get_an_address_in_the_registry() {
        let digest = format!("sha256:{}", "ab".repeat(32));
        let mut all = vec![
            json!({ "kind": "Deployment", "spec": { "template": { "spec": { "containers": [{ "image": format!("gcr.io/a/b@{digest}"), "env": [{ "value": "ghcr.io/x/y:1.2" }, { "value": "see ghcr.io/x/y:1.2" }] }] } } } }),
            json!({ "kind": "Pooler", "spec": { "template": { "spec": { "containers": [] } } } }),
            json!({ "kind": "ConfigMap", "data": { "image": "docker.io/c/d:latest", "url": "https://gcr.io/a:b" } }),
        ];
        let before = all.clone();
        assert!(use_mirror(&mut all, None, Some("pull")).is_empty() && all == before);
        let moved = use_mirror(&mut all, Some("reg.acme.com/mirror/"), Some("pull"));
        let to: Vec<&str> = moved.iter().map(|m| m.to.as_str()).collect();
        let b = format!("reg.acme.com/mirror/gcr.io/a/b:sha256-{}", "ab".repeat(32));
        assert_eq!(to, ["reg.acme.com/mirror/docker.io/c/d:latest", b.as_str(), "reg.acme.com/mirror/ghcr.io/cloudnative-pg/pgbouncer:1.26.1", "reg.acme.com/mirror/ghcr.io/x/y:1.2"]);
        let pod = &all[0]["spec"]["template"]["spec"];
        assert_eq!((&pod["containers"][0]["image"], &pod["containers"][0]["env"][1]["value"]), (&json!(b), &json!("see ghcr.io/x/y:1.2")));
        assert_eq!(pod["imagePullSecrets"][0]["name"], "pull");
        assert_eq!(all[1]["spec"]["template"]["spec"]["containers"][0]["name"], "pgbouncer");
        assert_eq!(all[2]["data"]["url"], "https://gcr.io/a:b");
    }
}
