//! Jobs as ECS tasks on Fargate: one task per attempt, from the app's own task definition.

use crate::signer::Signer;
use async_trait::async_trait;
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::{header, HeaderMap, HeaderName, HeaderValue, Method};
use rondine::jobs::{ContainerState, JobRunner, JobStart};
use rondine::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

/// The variable that tells the function where its jobs run, as a [`Place`].
pub(crate) const JOBS_VAR: &str = "RONDINE_JOBS";
/// The container in the task definition.
pub(crate) const CONTAINER: &str = "job";
/// ECS takes no more than this for all that a task gets when it starts.
const MAX_OVERRIDES: usize = 8192;

/// Where jobs run. The provisioner writes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Place {
    pub cluster: String,
    /// The family of the task definition; its newest revision is used. See [`family`].
    pub task: String,
    pub subnets: Vec<String>,
}

/// The task definition for jobs whose image has a base.
pub(crate) fn family(task: &str, base: Option<&str>) -> String {
    base.map_or_else(|| task.to_owned(), |key| format!("{task}_{key}"))
}

/// A failed request to a service that speaks JSON.
#[derive(Debug)]
pub(crate) struct Refused {
    /// Without the namespace, such as `ThrottlingException`; the status if there is none.
    pub code: String,
    pub message: String,
}

impl Refused {
    /// Whether the request itself is wrong, so that sending it again is of no use.
    fn hopeless(&self) -> bool {
        matches!(self.code.as_str(), "InvalidParameterException" | "UnsupportedFeatureException" | "PlatformUnknownException")
    }
}

pub(crate) async fn post(signer: &Signer, service: &str, host: &str, headers: HeaderMap, body: String) -> Result<FetchResponse> {
    let req = FetchRequest { method: Method::POST, url: "/".into(), headers, body: body.into(), timeout: Duration::from_secs(20), follow_redirects: false, service: None, confidential: false, public_only: false };
    rondine_fetch::fetch(signer.sign_for(service, host, req).await?).await
}

/// Calls `action` of a service with the protocol "AWS JSON 1.1", such as ECS.
pub(crate) async fn call(signer: &Signer, service: &str, host: &str, action: &str, body: &Value) -> Result<std::result::Result<Value, Refused>> {
    let target = HeaderValue::from_str(action).map_err(|e| Error::internal(e.to_string()))?;
    let headers = HeaderMap::from_iter([
        (header::CONTENT_TYPE, HeaderValue::from_static("application/x-amz-json-1.1")),
        (HeaderName::from_static("x-amz-target"), target),
    ]);
    let res = post(signer, service, host, headers, body.to_string()).await?;
    let answer: Value = serde_json::from_slice(&res.body).unwrap_or_default();
    if res.status.is_success() {
        return Ok(Ok(answer));
    }
    let text = |names: [&str; 2]| names.iter().find_map(|n| answer[*n].as_str()).unwrap_or_default().to_owned();
    let code = text(["__type", "code"]);
    let code = code.rsplit('#').next().filter(|c| !c.is_empty()).map_or_else(|| res.status.to_string(), str::to_owned);
    Ok(Err(Refused { code, message: text(["message", "Message"]) }))
}

pub(crate) struct FargateJobs {
    signer: Arc<Signer>,
    place: Place,
}

impl FargateJobs {
    /// `None` if the app has no jobs.
    pub fn from_env(signer: &Arc<Signer>) -> Option<Self> {
        let place = serde_json::from_str(&std::env::var(JOBS_VAR).ok()?).ok()?;
        Some(FargateJobs { signer: signer.clone(), place })
    }

    async fn ecs(&self, action: &str, body: Value) -> Result<std::result::Result<Value, Refused>> {
        call(&self.signer, "ecs", "ecs", &format!("AmazonEC2ContainerServiceV20141113.{action}"), &body).await
    }
}

fn run_task(place: &Place, s: &JobStart) -> Result<Value> {
    let env: Vec<Value> = s.env.iter().map(|(k, v)| json!({ "name": k, "value": v })).collect();
    let (cpu, memory) = (s.size.cpus() * 1024, s.size.memory_mb());
    let overrides = json!({
        "cpu": cpu.to_string(), "memory": memory.to_string(),
        "containerOverrides": [{ "name": CONTAINER, "environment": env }],
    });
    let length = overrides.to_string().len();
    if length > MAX_OVERRIDES {
        return Err(Error::limit_exceeded(format!("starting a job needs {length} characters of settings, and ECS takes {MAX_OVERRIDES}")));
    }
    Ok(json!({
        "cluster": place.cluster,
        "taskDefinition": family(&place.task, s.base.as_deref()),
        "launchType": "FARGATE",
        "clientToken": s.token,
        // there is no NAT gateway to pay for, so the task needs an address of its own to reach the bucket
        "networkConfiguration": { "awsvpcConfiguration": { "subnets": place.subnets, "assignPublicIp": "ENABLED" } },
        "overrides": overrides,
    }))
}

fn started(answer: std::result::Result<Value, Refused>) -> Result<String> {
    let v = match answer {
        Ok(v) => v,
        Err(e) if e.hopeless() => return Err(Error::invalid(format!("ECS refused to start the job: {}: {}", e.code, e.message))),
        Err(e) => return Err(Error::unavailable(format!("ECS could not start the job: {}: {}", e.code, e.message))),
    };
    match v["tasks"][0]["taskArn"].as_str() {
        Some(arn) => Ok(arn.to_owned()),
        // no room at the moment, for example
        None => Err(Error::unavailable(format!("ECS could not start the job: {}", v["failures"][0]["reason"].as_str().unwrap_or("no reason given")))),
    }
}

fn state_of(answer: &Value) -> ContainerState {
    let task = &answer["tasks"][0];
    let code = || task["containers"][0]["exitCode"].as_i64().map(|c| c as i32);
    match task["lastStatus"].as_str() {
        None => ContainerState::Gone,
        Some("STOPPED") => ContainerState::Exited(code()),
        // the program has ended; ECS needs up to half a minute more to clean up
        Some(_) if code().is_some() => ContainerState::Exited(code()),
        Some("PROVISIONING" | "PENDING" | "ACTIVATING") => ContainerState::Starting,
        Some(_) => ContainerState::Running,
    }
}

#[async_trait]
impl JobRunner for FargateJobs {
    async fn start(&self, start: JobStart) -> Result<String> {
        started(self.ecs("RunTask", run_task(&self.place, &start)?).await?)
    }

    async fn state(&self, handle: &str) -> Result<ContainerState> {
        match self.ecs("DescribeTasks", json!({ "cluster": self.place.cluster, "tasks": [handle] })).await? {
            Ok(v) => Ok(state_of(&v)),
            Err(e) => Err(Error::unavailable(format!("ECS DescribeTasks: {}: {}", e.code, e.message))),
        }
    }

    async fn stop(&self, handle: &str) -> Result<()> {
        match self.ecs("StopTask", json!({ "cluster": self.place.cluster, "task": handle, "reason": "stopped by the app" })).await? {
            Ok(_) => Ok(()),
            // ECS forgets a task about an hour after its end
            Err(e) if e.code == "InvalidParameterException" && e.message.contains("not found") => Ok(()),
            Err(e) => Err(Error::unavailable(format!("ECS StopTask: {}: {}", e.code, e.message))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::ErrorKind;

    fn start(link: String) -> JobStart {
        JobStart { job: "clean".into(), token: "t1".into(), size: rondine::jobs::Size::Medium, base: None, env: [("RONDINE_JOB_LINK".to_owned(), link)].into() }
    }

    #[test]
    fn starting() {
        let place = Place { cluster: "c".into(), task: "f".into(), subnets: vec!["subnet-1".into()] };
        let r = run_task(&place, &start("https://x".into())).unwrap();
        assert_eq!((&r["overrides"]["cpu"], &r["overrides"]["memory"], &r["clientToken"]), (&json!("2048"), &json!("4096"), &json!("t1")));
        assert_eq!(r["overrides"]["containerOverrides"][0]["environment"], json!([{ "name": "RONDINE_JOB_LINK", "value": "https://x" }]));
        assert_eq!(r["taskDefinition"], "f");
        assert_eq!(run_task(&place, &JobStart { base: Some("0a1b2".into()), ..start("https://x".into()) }).unwrap()["taskDefinition"], "f_0a1b2");
        assert_eq!(run_task(&place, &start("x".repeat(9000))).unwrap_err().kind(), ErrorKind::LimitExceeded);

        assert_eq!(started(Ok(json!({ "tasks": [{ "taskArn": "arn" }], "failures": [] }))).unwrap(), "arn");
        let full = started(Ok(json!({ "tasks": [], "failures": [{ "reason": "Capacity is unavailable at this time" }] }))).unwrap_err();
        assert!(full.kind() == ErrorKind::Unavailable && full.message().contains("Capacity"), "{full}");
        let refused = |code: &str| started(Err(Refused { code: code.into(), message: "m".into() })).unwrap_err().kind();
        assert_eq!((refused("ThrottlingException"), refused("InvalidParameterException")), (ErrorKind::Unavailable, ErrorKind::Invalid));
    }

    #[test]
    fn states() {
        // as ECS answered on 2026-12-30
        let at = |status: &str, code: Option<i32>| state_of(&json!({ "tasks": [{ "lastStatus": status, "containers": [{ "name": "job", "exitCode": code }] }] }));
        assert_eq!(at("PROVISIONING", None), ContainerState::Starting);
        assert_eq!(at("RUNNING", None), ContainerState::Running);
        assert_eq!(at("DEPROVISIONING", Some(3)), ContainerState::Exited(Some(3)));
        assert_eq!((at("STOPPED", Some(137)), at("STOPPED", None)), (ContainerState::Exited(Some(137)), ContainerState::Exited(None)));
        assert_eq!(state_of(&json!({ "tasks": [], "failures": [{ "reason": "MISSING" }] })), ContainerState::Gone);
    }
}
