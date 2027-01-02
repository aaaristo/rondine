//! Long jobs: a Kubernetes Job for every container. `rondine up` has written down what a Job of each size is like, and this starts one
//! under a name of its own, asks how it is doing, and deletes it.

use async_trait::async_trait;
use reqwest::{Method, StatusCode};
use rondine::jobs::{place, ContainerState, JobRunner, JobStart};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;

/// [`place`] → a Job without a name (JSON).
pub const JOBS_VAR: &str = "RONDINE_JOBS";
/// The label that Kubernetes gives to the pod of a Job.
const JOB_OF: &str = "batch.kubernetes.io/job-name";
/// Where Kubernetes puts the token of the pod and the certificate of its own server.
pub const ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const KUBERNETES: &str = "https://kubernetes.default.svc";

/// The app's Jobs, in its own namespace.
pub struct KubernetesJobs {
    namespace: String,
    templates: BTreeMap<String, Value>,
    server: String,
    account: String,
}

impl KubernetesJobs {
    /// `templates`: what is in [`JOBS_VAR`].
    pub fn new(namespace: &str, templates: &str) -> Result<Self> {
        let templates = serde_json::from_str(templates).map_err(|e| Error::internal(format!("{JOBS_VAR}: {e}")))?;
        Ok(KubernetesJobs { namespace: namespace.to_owned(), templates, server: KUBERNETES.into(), account: ACCOUNT.into() })
    }

    /// Another server, and another folder with `token` and `ca.crt`, for tests.
    #[doc(hidden)]
    pub fn at(mut self, server: &str, account: &str) -> Self {
        (self.server, self.account) = (server.to_owned(), account.to_owned());
        self
    }

    fn jobs(&self) -> String {
        format!("/apis/batch/v1/namespaces/{}/jobs", self.namespace)
    }

    /// The token and the certificate are read each time: Kubernetes changes the token every hour. Requests are rare.
    async fn ask(&self, method: Method, path: &str, body: Option<&Value>) -> Result<(StatusCode, Value)> {
        let read = |name: &str| std::fs::read_to_string(format!("{}/{name}", self.account)).map_err(|e| Error::unavailable(format!("this pod can't ask Kubernetes: {name}: {e}")));
        let failed = |e: reqwest::Error| Error::unavailable(format!("Kubernetes doesn't answer: {}", e.without_url()));
        let ca = reqwest::Certificate::from_pem(read("ca.crt")?.as_bytes()).map_err(|e| Error::internal(format!("the certificate of Kubernetes: {e}")))?;
        let http = reqwest::Client::builder().no_proxy().add_root_certificate(ca).timeout(Duration::from_secs(20)).build().map_err(|e| Error::internal(format!("the HTTP client: {e}")))?;
        let mut req = http.request(method, format!("{}{path}", self.server)).bearer_auth(read("token")?.trim());
        if let Some(b) = body {
            req = req.json(b);
        }
        let res = req.send().await.map_err(failed)?;
        let status = res.status();
        Ok((status, serde_json::from_slice(&res.bytes().await.map_err(failed)?).unwrap_or_default()))
    }
}

/// What Kubernetes says about a request that it refuses. Only a wrong one stays wrong.
fn refused(what: &str, status: StatusCode, answer: &Value) -> Error {
    let why = format!("{what}: {} ({status})", answer["message"].as_str().unwrap_or("no reason"));
    if matches!(status.as_u16(), 400 | 422) { Error::invalid(why) } else { Error::unavailable(why) }
}

/// Of a Job and its pod, if it has one.
fn state(job: Option<&Value>, pod: Option<&Value>) -> ContainerState {
    let over = |j: &Value| j["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["status"] == "True" && matches!(c["type"].as_str(), Some("Failed" | "Complete")));
    match pod.map(|p| (p, p["status"]["phase"].as_str().unwrap_or_default())) {
        Some((_, "Running")) => ContainerState::Running,
        Some((_, "Succeeded")) => ContainerState::Exited(Some(0)),
        // without a code if it never ran, or if its node is gone
        Some((p, "Failed")) => {
            let code = p["status"]["containerStatuses"].as_array().into_iter().flatten().find_map(|s| s["state"]["terminated"]["exitCode"].as_i64());
            ContainerState::Exited(code.map(|c| c as i32))
        }
        _ => match job {
            None => ContainerState::Gone,
            Some(j) if over(j) => ContainerState::Exited(None),
            Some(_) => ContainerState::Starting,
        },
    }
}

#[async_trait]
impl JobRunner for KubernetesJobs {
    async fn start(&self, start: JobStart) -> Result<String> {
        let place = place(start.size, start.base.as_deref());
        let mut job = self.templates.get(&place).cloned().ok_or_else(|| Error::unavailable(format!("this version has no Job for {place}; run `rondine up` again")))?;
        // the name of a Job becomes a label, so it has at most 63 characters
        let short: String = start.job.chars().take(30).collect();
        let name = format!("{}-{}", short.trim_end_matches('-'), start.token);
        job["metadata"]["name"] = json!(name);
        let env = &mut job["spec"]["template"]["spec"]["containers"][0]["env"];
        let mut all = env.as_array().cloned().unwrap_or_default();
        all.extend(start.env.iter().map(|(k, v)| json!({ "name": k, "value": v })));
        *env = json!(all);
        match self.ask(Method::POST, &self.jobs(), Some(&job)).await? {
            (s, _) if s.is_success() => Ok(name),
            // an earlier request with this token has worked after all
            (_, a) if a["reason"] == "AlreadyExists" => Ok(name),
            (s, a) => Err(refused("the Job could not be created", s, &a)),
        }
    }

    async fn state(&self, handle: &str) -> Result<ContainerState> {
        let pods = format!("/api/v1/namespaces/{}/pods?labelSelector={JOB_OF}%3D{handle}", self.namespace);
        let job = match self.ask(Method::GET, &format!("{}/{handle}", self.jobs()), None).await? {
            (s, j) if s.is_success() => Some(j),
            (StatusCode::NOT_FOUND, _) => None,
            (s, a) => return Err(refused("the Job can't be read", s, &a)),
        };
        let pods = match self.ask(Method::GET, &pods, None).await? {
            (s, p) if s.is_success() => p,
            (s, a) => return Err(refused("the pods of the Job can't be read", s, &a)),
        };
        Ok(state(job.as_ref(), pods["items"].get(0)))
    }

    /// Kubernetes sends the container SIGTERM, and ends it after half a minute.
    async fn stop(&self, handle: &str) -> Result<()> {
        let options = json!({ "apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Background" });
        match self.ask(Method::DELETE, &format!("{}/{handle}", self.jobs()), Some(&options)).await? {
            (s, _) if s.is_success() || s == StatusCode::NOT_FOUND => Ok(()),
            (s, a) => Err(refused("the Job can't be deleted", s, &a)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn how_a_container_is_doing() {
        let job = json!({ "status": { "active": 1 } });
        let failed = json!({ "status": { "conditions": [{ "type": "Failed", "status": "True" }] } });
        let pod = |phase: &str, state: Value| json!({ "status": { "phase": phase, "containerStatuses": [{ "state": state }] } });
        let killed = pod("Failed", json!({ "terminated": { "exitCode": 137, "reason": "OOMKilled" } }));
        for (j, p, expected) in [
            (None, None, ContainerState::Gone),
            (Some(&job), None, ContainerState::Starting),
            (Some(&job), Some(pod("Pending", json!({ "waiting": {} }))), ContainerState::Starting),
            (Some(&job), Some(pod("Running", json!({ "running": {} }))), ContainerState::Running),
            // deleted, and still ending
            (None, Some(pod("Running", json!({ "running": {} }))), ContainerState::Running),
            (Some(&failed), Some(killed), ContainerState::Exited(Some(137))),
            (Some(&failed), Some(json!({ "status": { "phase": "Failed", "reason": "Evicted" } })), ContainerState::Exited(None)),
            // its node is gone, and its pod with it
            (Some(&failed), None, ContainerState::Exited(None)),
            (Some(&job), Some(pod("Succeeded", json!({ "terminated": { "exitCode": 0 } }))), ContainerState::Exited(Some(0))),
        ] {
            assert_eq!(state(j, p.as_ref()), expected, "{j:?} {p:?}");
        }
    }

    #[test]
    fn what_can_work_later() {
        let kind = |s| refused("x", s, &json!({ "message": "y" })).kind();
        assert_eq!(kind(StatusCode::UNPROCESSABLE_ENTITY), rondine::ErrorKind::Invalid);
        // a quota, or rights that are on their way
        assert_eq!((kind(StatusCode::FORBIDDEN), kind(StatusCode::INTERNAL_SERVER_ERROR)), (rondine::ErrorKind::Unavailable, rondine::ErrorKind::Unavailable));
    }
}
