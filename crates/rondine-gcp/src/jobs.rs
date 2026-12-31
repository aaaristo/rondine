//! Jobs as executions of Cloud Run jobs, of which there is one per size, all with the image of the service.

use crate::rest::{ApiError, Rest};
use async_trait::async_trait;
use rondine::jobs::{place, ContainerState, JobRunner, JobStart};
use rondine::{Error, Result};
use serde_json::{json, Value};

/// The variable with the start of the addresses of the Cloud Run jobs; the place follows.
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

/// Google has the exit code as a number only with the task, and the right to list the tasks can't be given for one
/// job alone. The execution says it in words.
fn state_of(e: &Value) -> ContainerState {
    let some = |count: &str| e[count].as_i64().unwrap_or(0) > 0;
    if !e["completionTime"].is_string() {
        return if some("runningCount") { ContainerState::Running } else { ContainerState::Starting };
    }
    let end = e["conditions"].as_array().and_then(|c| c.iter().find(|c| c["type"] == "Completed"));
    let code = end.and_then(|c| c["message"].as_str()?.split_once("exit code: ")).and_then(|(_, rest)| {
        let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
        rest[..digits].parse().ok()
    });
    ContainerState::Exited(if some("succeededCount") { Some(0) } else { code })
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
        let url = format!("{}{}:run", self.base, place(start.size, start.base.as_deref()));
        let op = self.rest.post(&url, &request(&start)).await.map_err(failed("start a Cloud Run job"))?;
        op["metadata"]["name"].as_str().map(str::to_owned).ok_or_else(|| Error::unavailable("Cloud Run did not say what it started"))
    }

    async fn state(&self, handle: &str) -> Result<ContainerState> {
        let url = self.execution(handle);
        let e = self.rest.get_opt(&url).await.map_err(failed("look at a Cloud Run job"))?;
        Ok(e.map_or(ContainerState::Gone, |e| state_of(&e)))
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
        assert_eq!(state_of(&json!({ "createTime": "t" })), ContainerState::Starting);
        assert_eq!(state_of(&json!({ "runningCount": 1 })), ContainerState::Running);
        let ended = |count: &str, message: &str| {
            state_of(&json!({ "completionTime": "t", count: 1, "conditions": [{ "type": "Started" }, { "type": "Completed", "message": message }] }))
        };
        assert_eq!(ended("succeededCount", "Execution completed successfully in 35.69s."), ContainerState::Exited(Some(0)));
        let failed = "Task app-small-rdqq7-task0 failed with exit code: 7 and message: The container exited with an error.";
        assert_eq!(ended("failedCount", failed), ContainerState::Exited(Some(7)));
        assert_eq!(ended("cancelledCount", "Cancelled by user."), ContainerState::Exited(None));
        assert_eq!(state_of(&json!({ "completionTime": "t" })), ContainerState::Exited(None));
    }

    #[test]
    fn requests() {
        let jobs = CloudRunJobs { rest: Rest::new(Arc::new(crate::rest::NoAuth)), base: "https://run.googleapis.com/v2/projects/p/locations/r/jobs/app-".into() };
        assert_eq!(jobs.execution("projects/p/locations/r/jobs/app-small/executions/x"), "https://run.googleapis.com/v2/projects/p/locations/r/jobs/app-small/executions/x");
        let start = JobStart { job: "clean".into(), token: "t".into(), size: rondine::jobs::Size::Small, base: None, env: [("A".to_owned(), "1".to_owned())].into() };
        assert_eq!(request(&start), json!({ "overrides": { "containerOverrides": [{ "env": [{ "name": "A", "value": "1" }] }] } }));
    }
}
