//! Jobs as executions of Container Apps jobs, of which there is one per size and base image, all with the program
//! of the function.

use crate::auth::{Credential, ARM_SCOPE};
use crate::util::transport;
use async_trait::async_trait;
use reqwest::Method;
use rondine::jobs::{place, ContainerState, JobRunner, JobStart};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::time::Duration;

/// The variable with the start of the addresses of the Container Apps jobs; the place follows.
pub(crate) const JOBS_VAR: &str = "RONDINE_JOBS";
pub(crate) const API: &str = "2026-07-01";

pub(crate) struct ContainerJobs {
    pub http: reqwest::Client,
    pub credential: Credential,
    pub base: String,
}

fn refused(what: &str, status: u16, body: &Value) -> Error {
    let e = &body["error"];
    let message = format!("{what}: HTTP {status}: {}: {}", e["code"].as_str().unwrap_or("error"), e["message"].as_str().unwrap_or_default());
    match status {
        400 => Error::invalid(message),
        404 => Error::not_found(message),
        // a new permission can take minutes to work
        _ => Error::unavailable(message),
    }
}

/// The settings of an execution replace the job's own, so they repeat its image and its size.
fn request(job: &Value, s: &JobStart) -> Result<Value> {
    let own = &job["properties"]["template"]["containers"][0];
    if !own["image"].is_string() {
        return Err(Error::unavailable("the Container Apps job has no image"));
    }
    let env: Vec<Value> = s.env.iter().map(|(k, v)| json!({ "name": k, "value": v })).collect();
    let resources = json!({ "cpu": own["resources"]["cpu"], "memory": own["resources"]["memory"] });
    Ok(json!({ "containers": [{ "name": own["name"], "image": own["image"], "resources": resources, "env": env }] }))
}

fn state_of(execution: &Value) -> ContainerState {
    let p = &execution["properties"];
    let container = &p["detailedStatus"]["replicas"][0]["containers"][0];
    // -1: it was stopped, or never started
    let code = container["code"].as_i64().filter(|c| *c >= 0).map(|c| c as i32);
    match p["status"].as_str().unwrap_or_default() {
        "Succeeded" => ContainerState::Exited(code.or(Some(0))),
        "Failed" | "Stopped" | "Degraded" => ContainerState::Exited(code),
        "Running" if container["status"] == "Running" => ContainerState::Running,
        _ => ContainerState::Starting,
    }
}

impl ContainerJobs {
    /// `None` if it doesn't exist.
    async fn ask(&self, what: &str, method: Method, path: &str, body: Option<&Value>) -> Result<Option<Value>> {
        let token = self.credential.token(ARM_SCOPE).await?.token;
        let body = body.map(Value::to_string).unwrap_or_default();
        let req = self
            .http
            .request(method, format!("{}{path}?api-version={API}", self.base))
            .bearer_auth(token)
            .header("content-type", "application/json")
            // Azure wants to know the length also if there is nothing
            .header("content-length", body.len().to_string())
            .timeout(Duration::from_secs(30))
            .body(body);
        let res = req.send().await.map_err(transport(what))?;
        let status = res.status();
        let answer = serde_json::from_slice(&res.bytes().await.map_err(transport(what))?).unwrap_or(Value::Null);
        match status.as_u16() {
            404 => Ok(None),
            _ if status.is_success() => Ok(Some(answer)),
            s => Err(refused(what, s, &answer)),
        }
    }
}

/// `<place>/<execution>`
fn path(handle: &str) -> Result<String> {
    let (place, name) = handle.split_once('/').ok_or_else(|| Error::invalid("not a job of Container Apps"))?;
    Ok(format!("{place}/executions/{name}"))
}

#[async_trait]
impl JobRunner for ContainerJobs {
    async fn start(&self, start: JobStart) -> Result<String> {
        let (what, place) = ("start a Container Apps job", place(start.size, start.base.as_deref()));
        let missing = || Error::not_found("there is no Container Apps job for this size and image; run `rondine up` again");
        let job = self.ask(what, Method::GET, &place, None).await?.ok_or_else(missing)?;
        let started = self.ask(what, Method::POST, &format!("{place}/start"), Some(&request(&job, &start)?)).await?.ok_or_else(missing)?;
        let name = started["name"].as_str().ok_or_else(|| Error::unavailable("Container Apps did not say what it started"))?;
        Ok(format!("{place}/{name}"))
    }

    async fn state(&self, handle: &str) -> Result<ContainerState> {
        let found = self.ask("look at a Container Apps job", Method::GET, &path(handle)?, None).await?;
        Ok(found.as_ref().map_or(ContainerState::Gone, state_of))
    }

    async fn stop(&self, handle: &str) -> Result<()> {
        match self.ask("stop a Container Apps job", Method::POST, &format!("{}/stop", path(handle)?), None).await {
            Ok(_) => Ok(()),
            Err(e) => match self.state(handle).await? {
                // there is nothing left to stop
                ContainerState::Exited(_) | ContainerState::Gone => Ok(()),
                _ => Err(e),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn states() {
        // as Container Apps answered on 2026-12-30
        let of = |status: &str, detail: Value| state_of(&json!({ "properties": { "status": status, "detailedStatus": detail } }));
        let one = |status: &str, code: i64| json!({ "replicas": [{ "containers": [{ "name": "job", "code": code, "status": status }] }] });
        assert_eq!(of("Running", json!({})), ContainerState::Starting);
        assert_eq!(of("Running", one("Running", 0)), ContainerState::Running);
        assert_eq!(of("Succeeded", one("Terminated", 0)), ContainerState::Exited(Some(0)));
        assert_eq!(of("Failed", one("Terminated", 3)), ContainerState::Exited(Some(3)));
        assert_eq!(of("Stopped", one("", -1)), ContainerState::Exited(None));
        assert_eq!(of("Stopped", json!({})), ContainerState::Exited(None), "stopped before it started");
    }

    #[test]
    fn requests() {
        let job = json!({ "properties": { "template": { "containers": [{ "name": "job", "image": "r/app@sha256:a", "resources": { "cpu": 2.0, "memory": "4Gi", "ephemeralStorage": "4Gi" } }] } } });
        let start = JobStart { job: "clean".into(), token: "t".into(), size: rondine::jobs::Size::Medium, base: None, env: [("A".to_owned(), "1".to_owned())].into() };
        let want = json!({ "containers": [{ "name": "job", "image": "r/app@sha256:a", "resources": { "cpu": 2.0, "memory": "4Gi" }, "env": [{ "name": "A", "value": "1" }] }] });
        assert_eq!(request(&job, &start).unwrap(), want);
        assert!(request(&json!({}), &start).is_err());
        assert_eq!(path("small/orders-small-x1").unwrap(), "small/executions/orders-small-x1");
        assert!(path("x").is_err());
    }
}
