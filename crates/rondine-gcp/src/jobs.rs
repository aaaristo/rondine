//! Jobs as executions of Cloud Run jobs, of which there is one per size, all with the image of the service.

use crate::rest::{ApiError, Rest};
use async_trait::async_trait;
use rondine::jobs::{ContainerState, JobRunner, JobStart};
use rondine::{Error, Result};
use serde_json::{json, Value};

/// The variable with the start of the addresses of the Cloud Run jobs; the size follows.
pub(crate) const JOBS_VAR: &str = "RONDINE_JOBS";

pub(crate) struct CloudRunJobs {
    pub rest: Rest,
    pub base: String,
}

fn failed(what: &'static str) -> impl Fn(ApiError) -> Error {
    move |e| match e.status {
        // a new permission can take minutes to work
        403 | 409 => Error::unavailable(format!("{what}: {e}")),
        400 => Error::invalid(format!("{what}: {e}")),
        _ => e.into_error(what),
    }
}

fn request(s: &JobStart) -> Value {
    let env: Vec<Value> = s.env.iter().map(|(k, v)| json!({ "name": k, "value": v })).collect();
    json!({ "overrides": { "containerOverrides": [{ "env": env }] } })
}

/// Before its end; the exit code is with the task.
fn state_of(execution: &Value) -> Option<ContainerState> {
    match execution {
        e if e["completionTime"].is_string() => None,
        e if e["runningCount"].as_i64().unwrap_or(0) > 0 => Some(ContainerState::Running),
        _ => Some(ContainerState::Starting),
    }
}

/// Google leaves out a code of 0, but only a container that ran until its end has one.
fn exit_code(tasks: &Value) -> Option<i32> {
    let result = &tasks["tasks"][0]["lastAttemptResult"];
    let ended_well = result.is_object() && result["status"]["code"].as_i64().unwrap_or(0) == 0;
    result["exitCode"].as_i64().map(|c| c as i32).or(ended_well.then_some(0))
}

impl CloudRunJobs {
    /// The address of an execution, whose name begins with `projects/`.
    fn execution(&self, handle: &str) -> String {
        format!("{}{handle}", self.base.split("projects/").next().unwrap_or_default())
    }
}

#[async_trait]
impl JobRunner for CloudRunJobs {
    async fn start(&self, start: JobStart) -> Result<String> {
        let url = format!("{}{}:run", self.base, start.size.name());
        let op = self.rest.post(&url, &request(&start)).await.map_err(failed("start a Cloud Run job"))?;
        op["metadata"]["name"].as_str().map(str::to_owned).ok_or_else(|| Error::unavailable("Cloud Run did not say what it started"))
    }

    async fn state(&self, handle: &str) -> Result<ContainerState> {
        let url = self.execution(handle);
        let Some(e) = self.rest.get_opt(&url).await.map_err(failed("look at a Cloud Run job"))? else { return Ok(ContainerState::Gone) };
        if let Some(s) = state_of(&e) {
            return Ok(s);
        }
        let tasks = self.rest.get(&format!("{url}/tasks")).await.map_err(failed("look at a Cloud Run job"))?;
        Ok(ContainerState::Exited(exit_code(&tasks)))
    }

    async fn stop(&self, handle: &str) -> Result<()> {
        match self.rest.post(&format!("{}:cancel", self.execution(handle)), &json!({})).await {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            // it says so as well if there is nothing left to stop
            Err(e) if e.status == 400 || e.is_conflict() => match self.state(handle).await? {
                ContainerState::Exited(_) | ContainerState::Gone => Ok(()),
                _ => Err(Error::unavailable(format!("stop a Cloud Run job: {e}"))),
            },
            Err(e) => Err(failed("stop a Cloud Run job")(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn states() {
        // as Cloud Run answered on 2026-12-30
        assert_eq!(state_of(&json!({ "createTime": "t" })), Some(ContainerState::Starting));
        assert_eq!(state_of(&json!({ "runningCount": 1 })), Some(ContainerState::Running));
        assert_eq!(state_of(&json!({ "completionTime": "t", "failedCount": 1 })), None);
        let task = |result: Value| exit_code(&json!({ "tasks": [{ "lastAttemptResult": result }] }));
        assert_eq!(task(json!({ "status": {} })), Some(0));
        assert_eq!(task(json!({ "status": { "code": 10, "message": "The container exited with an error." }, "exitCode": 3 })), Some(3));
        assert_eq!(task(json!({ "status": { "code": 1, "message": "Cancelled by user." } })), None);
        assert_eq!(exit_code(&json!({})), None, "it never started");
    }

    #[test]
    fn requests() {
        let jobs = CloudRunJobs { rest: Rest::new(Arc::new(crate::rest::NoAuth)), base: "https://run.googleapis.com/v2/projects/p/locations/r/jobs/app-".into() };
        assert_eq!(jobs.execution("projects/p/locations/r/jobs/app-small/executions/x"), "https://run.googleapis.com/v2/projects/p/locations/r/jobs/app-small/executions/x");
        let start = JobStart { job: "clean".into(), token: "t".into(), size: rondine::jobs::Size::Small, env: [("A".to_owned(), "1".to_owned())].into() };
        assert_eq!(request(&start), json!({ "overrides": { "containerOverrides": [{ "env": [{ "name": "A", "value": "1" }] }] } }));
    }
}
