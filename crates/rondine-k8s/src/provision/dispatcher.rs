//! The [dispatcher](crate::dispatcher) in the cluster, and what it knows about each app.
//!
//! The `rondine` command builds its program, as it builds that of an app, so there is no image that somebody has to publish.

use super::api::{Api, Ref};
use super::app::ship;
use super::cluster::texts;
use super::files::random;
use super::parts::{budget, spread, CLUSTER};
use super::placement::{Placement, Spread};
use super::{ClusterSpec, Result, NAMESPACE};
use crate::dispatcher::{Entry, APPS, INTERVAL, INTERVAL_VAR, READY, ROLE, TELL};
use base64::{engine::general_purpose::STANDARD, Engine};
use rondine_fetch::image::ContainerImage;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The name of everything that it consists of, and of the secret with its password for the databases.
pub(super) const NAME: &str = "dispatcher";
const PORT: u16 = 8080;

/// Its program in an image.
#[derive(Clone)]
pub struct Program(Arc<ContainerImage>);

impl Program {
    pub fn from_binary(binary: &[u8]) -> Result<Self> {
        Ok(Program(Arc::new(rondine_fetch::image::build(binary, "amd64").map_err(|e| e.message().to_owned())?)))
    }
}

impl std::fmt::Debug for Program {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.digest)
    }
}

impl PartialEq for Program {
    fn eq(&self, other: &Self) -> bool {
        self.0.digest == other.0.digest
    }
}

/// The image in the cluster, or why there can't be one.
pub(super) fn reference(spec: &ClusterSpec, program: &Program) -> Result<String> {
    ship::place(spec.registry.as_deref(), spec.context.as_deref().unwrap_or_default(), NAME, &program.0.digest)
        .ok_or_else(|| format!("the cluster `{}` needs a registry that it can pull the image of the dispatcher from, which wakes the apps: `.registry(\"ghcr.io/acme\")`", spec.name))
}

/// `have`: what the secret of its password says now.
pub(super) fn objects(spec: &ClusterSpec, program: &Program, p: &Placement, have: &BTreeMap<String, String>) -> Result<Vec<Value>> {
    let password = match have.get("password") {
        Some(p) => p.clone(),
        None => random()?,
    };
    let meta = |name: &str| json!({ "name": name, "namespace": NAMESPACE });
    let selector = json!({ "matchLabels": { "app": NAME } });
    let mut pod = json!({
        "serviceAccountName": NAME,
        "enableServiceLinks": false,
        "containers": [{
            "name": NAME,
            "image": reference(spec, program)?,
            "env": [
                { "name": "PORT", "value": PORT.to_string() },
                { "name": INTERVAL_VAR, "value": spec.dispatcher_interval.map_or(INTERVAL.as_secs(), u64::from).to_string() },
            ],
            "ports": [{ "containerPort": PORT }],
            "readinessProbe": { "httpGet": { "path": READY, "port": PORT }, "periodSeconds": 2 },
            "livenessProbe": { "tcpSocket": { "port": PORT }, "periodSeconds": 20 },
            "resources": { "requests": { "cpu": "50m", "memory": "64Mi" }, "limits": { "memory": "512Mi" } },
            "securityContext": { "runAsNonRoot": true, "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": { "drop": ["ALL"] }, "seccompProfile": { "type": "RuntimeDefault" } },
        }],
    });
    if let Some(secret) = &spec.pull_secret {
        pod["imagePullSecrets"] = json!([{ "name": secret }]);
    }
    spread(&mut pod, &selector, p);
    let mut all = vec![
        json!({ "apiVersion": "v1", "kind": "Secret", "metadata": meta(NAME), "data": { "username": STANDARD.encode(ROLE), "password": STANDARD.encode(password) } }),
        role(NAME, CLUSTER),
        // without data, which `up` and `down` of each app change
        json!({ "apiVersion": "v1", "kind": "Secret", "metadata": meta(APPS) }),
        json!({ "apiVersion": "v1", "kind": "ServiceAccount", "metadata": meta(NAME) }),
        json!({ "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": meta(NAME), "rules": [{ "apiGroups": [""], "resources": ["secrets"], "resourceNames": [APPS], "verbs": ["get"] }] }),
        json!({
            "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": meta(NAME),
            "roleRef": { "apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": NAME },
            "subjects": [{ "kind": "ServiceAccount", "name": NAME, "namespace": NAMESPACE }],
        }),
        json!({ "apiVersion": "v1", "kind": "Service", "metadata": meta(NAME), "spec": { "selector": { "app": NAME }, "ports": [{ "port": 80, "targetPort": PORT }] } }),
        json!({
            "apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta(NAME),
            "spec": { "replicas": p.copies(), "selector": selector, "template": { "metadata": { "labels": { "app": NAME } }, "spec": pod } },
        }),
    ];
    if p.spread != Spread::None {
        all.push(budget(&format!("{NAME}-pdb"), NAMESPACE, &selector));
    }
    Ok(all)
}

/// Its user in a PostgreSQL. Each app lets it see when something is due, and nothing else.
pub(super) fn role(name: &str, cluster: &str) -> Value {
    json!({
        "apiVersion": "postgresql.cnpg.io/v1", "kind": "DatabaseRole", "metadata": { "name": name, "namespace": NAMESPACE },
        "spec": { "name": ROLE, "cluster": { "name": cluster }, "login": true, "passwordSecret": { "name": NAME }, "databaseRoleReclaimPolicy": "delete" },
    })
}

pub(super) async fn install(api: &Api, spec: &ClusterSpec, program: &Program, all: &[&Value], log: fn(String)) -> Result<()> {
    let image = reference(spec, program)?;
    if let Some(secret) = &spec.pull_secret {
        pull_secret(api, secret).await?;
    }
    ship::deliver(spec.registry.as_deref(), spec.context.as_deref().unwrap_or_default(), &image, &program.0).await?;
    for o in all {
        api.apply(o).await?;
        let r = Ref::of(o);
        match r.kind.as_str() {
            "DatabaseRole" => applied(api, &r, log).await?,
            "Deployment" => api.rollout(&r, o["spec"]["replicas"].as_u64().unwrap_or(1), log).await?,
            _ => {}
        }
    }
    Ok(())
}

/// The secret with which the cluster pulls images.
pub(super) async fn pull_secret(api: &Api, name: &str) -> Result<Value> {
    let found = api.get(&Ref::new("v1", "Secret", Some(NAMESPACE), name)).await?;
    found.ok_or_else(|| format!("there is no secret `{name}` in the namespace `{NAMESPACE}` to pull images with. After `kubectl create namespace {NAMESPACE}`, if that is missing, make one with `kubectl create secret docker-registry {name} -n {NAMESPACE} ..`"))
}

/// Waits until CloudNativePG has done what a role or a database says.
pub(super) async fn applied(api: &Api, r: &Ref, log: fn(String)) -> Result<()> {
    api.wait(&format!("{} {}", r.kind, r.name), 300, log, || async {
        let live = api.get(r).await?.unwrap_or_default();
        let (status, generation) = (&live["status"], &live["metadata"]["generation"]);
        let done = status["applied"] == true && status["observedGeneration"] == *generation;
        Ok((!done).then(|| status["message"].as_str().unwrap_or("not there yet").to_owned()))
    })
    .await
}

/// Where an app says that it has left work.
pub(super) fn tell(app: &str) -> String {
    format!("http://{NAME}.{NAMESPACE}.svc.cluster.local{TELL}{app}")
}

fn apps() -> Ref {
    Ref::new("v1", "Secret", Some(NAMESPACE), APPS)
}

/// What the dispatcher knows about an app.
pub(super) async fn entry(api: &Api, app: &str) -> Result<Option<Entry>> {
    let all = api.get(&apps()).await?.ok_or("the cluster has nothing that wakes apps yet; run `rondine cluster up` again")?;
    Ok(texts(&all["data"]).get(app).and_then(|e| serde_json::from_str(e).ok()))
}

/// Tells it about an app, or with `None` that there is none any more. It may need some seconds to see that.
pub(super) async fn set_entry(api: &Api, app: &str, entry: Option<&Entry>) -> Result<()> {
    let value = entry.map(|e| STANDARD.encode(json!(e).to_string()));
    if value.is_none() && api.get(&apps()).await?.is_none() {
        return Ok(());
    }
    api.patch(&apps(), &json!({ "data": { app: value } })).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provision::placement::Node;

    #[test]
    fn what_it_consists_of() {
        let program = Program::from_binary(b"x").unwrap();
        let zones = ["a", "b", "c"].map(|z| Node { name: z.into(), zone: Some(z.into()) });
        let p = Placement::new(&zones, None).unwrap();
        let spec = ClusterSpec { name: "own".into(), registry: Some("ghcr.io/acme/".into()), pull_secret: Some("pull".into()), dispatcher_interval: Some(30), ..Default::default() };
        let all = objects(&spec, &program, &p, &[("password".to_owned(), "secret".to_owned())].into()).unwrap();
        let of = |kind: &str| all.iter().find(|o| o["kind"] == kind).unwrap();
        let pod = &of("Deployment")["spec"]["template"]["spec"];
        assert_eq!(pod["containers"][0]["image"], format!("ghcr.io/acme/dispatcher@{}", program.0.digest));
        assert!(of("Deployment")["spec"]["replicas"] == 2 && pod["topologySpreadConstraints"][0]["topologyKey"] == "topology.kubernetes.io/zone");
        assert!(pod["imagePullSecrets"][0]["name"] == "pull" && pod["containers"][0]["env"][1]["value"] == "30");
        assert_eq!(of("Secret")["data"]["password"], STANDARD.encode("secret"));
        assert_eq!(of("Role")["rules"], json!([{ "apiGroups": [""], "resources": ["secrets"], "resourceNames": [APPS], "verbs": ["get"] }]));
        assert!(all.iter().any(|o| o["kind"] == "PodDisruptionBudget"));
        // one on this computer needs no registry, and every other one does
        let at = |context: Option<&str>| reference(&ClusterSpec { context: context.map(str::to_owned), ..Default::default() }, &program);
        assert!(at(Some("kind-x")).unwrap().starts_with("kind.local/dispatcher:"));
        assert!(at(Some("prod")).unwrap_err().contains(".registry(") && at(None).is_err());
    }
}
