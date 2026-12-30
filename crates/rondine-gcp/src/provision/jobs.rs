//! What jobs need: a Cloud Run job for every size in use, with the image of the service, and an identity without
//! permissions for the containers. It costs nothing while no job runs.

use super::function::code_label;
use super::permissions::ensure_service_account;
use super::spec::ManifestSpec;
use super::target::{create, get_opt, step, Change, Clients, Step, Target};
use super::{api_err, check_owner, delete as remove, labels_of, object, wait_op, Labels};
use reqwest::Method;
use rondine::jobs::Size;
use rondine::Result;
use serde_json::{json, Value};

/// The longest that Cloud Run lets a task run: 7 days.
const LONGEST: &str = "604800s";

/// The sizes the app's jobs have.
pub(super) fn sizes(m: &ManifestSpec) -> Vec<Size> {
    Size::ALL.into_iter().filter(|s| m.jobs.iter().any(|j| j.size == *s)).collect()
}

fn name(x: &Target<'_>, size: Size) -> String {
    format!("{}{}", x.n.jobs(), size.name())
}

pub(super) fn url(c: &Clients, x: &Target<'_>, size: Size) -> String {
    format!("{}/v2/{}/jobs/{}", c.apis.run, x.location(), name(x, size))
}

fn body(x: &Target<'_>, size: Size, image: &str, code: &str) -> Value {
    let mut labels = Labels::of(x.t).pairs("jobs");
    labels.push(("rondine-code".into(), code_label(code)));
    json!({
        "labels": object(labels),
        "template": { "taskCount": 1, "parallelism": 1, "template": {
            // Rondine tries again by itself, from the last checkpoint
            "maxRetries": 0,
            "timeout": LONGEST,
            "serviceAccount": x.email(&x.n.jobs_account()),
            "containers": [{ "image": image, "resources": { "limits": { "cpu": size.cpus().to_string(), "memory": format!("{}Mi", size.memory_mb()) } } }],
        } },
    })
}

async fn existing(c: &Clients, x: &Target<'_>, size: Size) -> Result<Option<Value>> {
    let found = get_opt(c, &url(c, x, size), "get Cloud Run job").await?;
    if let Some(v) = &found {
        check_owner("Cloud Run job", &name(x, size), &labels_of(v), x.t)?;
    }
    Ok(found)
}

pub(super) async fn plan(c: &Clients, x: &Target<'_>, m: &ManifestSpec, code: Option<&str>, steps: &mut Vec<Step>) -> Result<()> {
    let wanted = sizes(m);
    let found = futures::future::try_join_all(Size::ALL.map(|s| existing(c, x, s))).await?;
    for (size, found) in Size::ALL.into_iter().zip(found) {
        let change = match (wanted.contains(&size), &found) {
            (false, None) => continue,
            (false, Some(_)) => Change::Delete,
            (true, None) => Change::Create,
            (true, Some(v)) if code.is_some_and(|h| labels_of(v).get("rondine-code") != Some(&code_label(h))) => Change::Update("new code".into()),
            _ => Change::Keep,
        };
        steps.push(step("jobs", size.name(), &name(x, size), change));
    }
    Ok(())
}

pub(super) async fn apply(c: &Clients, x: &Target<'_>, m: &ManifestSpec, image: &str, code: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let wanted = sizes(m);
    if wanted.is_empty() {
        return Ok(());
    }
    ensure_service_account(c, x, "jobs", "rondine jobs").await?;
    let run = format!("{}/v2", c.apis.run);
    for size in wanted {
        let body = body(x, size, image, code);
        let mut attempt = 0;
        loop {
            let done = match existing(c, x, size).await? {
                None => create(c, &format!("{run}/{}/jobs?jobId={}", x.location(), name(x, size)), &body, "create Cloud Run job").await,
                Some(_) => c.rest.json(Method::PATCH, &url(c, x, size), Some(&body)).await.map(Some).map_err(api_err("update Cloud Run job")),
            };
            match done {
                Ok(op) => {
                    if let Some(op) = op {
                        wait_op(&c.rest, &run, op, "deploy Cloud Run job").await?;
                    }
                    break;
                }
                // the new service account is not visible everywhere yet
                Err(e) if attempt < 20 && ["does not exist", "not found"].iter().any(|t| e.message().contains(t)) => {
                    attempt += 1;
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                }
                Err(e) => return Err(e),
            }
        }
        log(format!("jobs {}", name(x, size)));
    }
    Ok(())
}

/// Deletes the Cloud Run jobs of all sizes but `keep`; what runs in them is stopped. The identity goes with the last one.
pub(super) async fn delete(c: &Clients, x: &Target<'_>, keep: &[Size], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for size in Size::ALL.into_iter().filter(|s| !keep.contains(s)) {
        if existing(c, x, size).await?.is_none() {
            continue;
        }
        let run = format!("{}/v2", c.apis.run);
        match c.rest.json(Method::DELETE, &url(c, x, size), None).await {
            Ok(op) => drop(wait_op(&c.rest, &run, op, "delete Cloud Run job").await?),
            Err(e) if e.is_not_found() => {}
            Err(e) => return Err(api_err("delete Cloud Run job")(e)),
        }
        log(format!("jobs {}", name(x, size)));
        if keep.is_empty() {
            let email = x.email(&x.n.jobs_account());
            remove(&c.rest, &format!("{}/v1/projects/{}/serviceAccounts/{email}", c.apis.iam, x.project), "delete service account").await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::function::service_env;
    use super::super::spec::{test_target, JobSpec};
    use super::super::target::tests::{manifest, target};
    use super::*;

    #[test]
    fn one_cloud_run_job_per_size() {
        let t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        let mut m = manifest();
        assert!(sizes(&m).is_empty() && !service_env(&x, &m).contains_key(crate::jobs::JOBS_VAR));
        m.jobs = [Size::Large, Size::Small, Size::Large].map(|size| JobSpec { size }).into();
        assert_eq!(sizes(&m), [Size::Small, Size::Large]);
        let c = Clients::new(std::sync::Arc::new(crate::rest::NoAuth));
        assert_eq!(format!("{}large", service_env(&x, &m)[crate::jobs::JOBS_VAR]), url(&c, &x, Size::Large), "the app and the provisioner agree");
        let b = body(&x, Size::Large, "img@sha256:a", &"f".repeat(64));
        let task = &b["template"]["template"];
        assert_eq!((&task["maxRetries"], &task["containers"][0]["resources"]["limits"]), (&json!(0), &json!({ "cpu": "4", "memory": "8192Mi" })));
        assert_eq!(task["serviceAccount"], "orders-prod-gcp-us-job@acme-orders.iam.gserviceaccount.com");
    }
}
