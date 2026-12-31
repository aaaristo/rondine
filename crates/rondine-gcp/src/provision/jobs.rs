//! What jobs need: a Cloud Run job for every size and base image in use, with the program of the service, and an identity without
//! permissions for the containers. It costs nothing while no job runs.

use super::function::code_label;
use super::permissions::ensure_service_account;
use super::image;
use super::spec::{JobSpec, ManifestSpec};
use super::target::{create, step, Artifact, Change, Clients, Step, Target};
use super::{api_err, check_owner, delete as remove, labels_of, list_all, object, wait_op, Labels};
use reqwest::Method;
use rondine::jobs::{base_key, is_place, Size};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// The longest that Cloud Run lets a task run: 7 days.
const LONGEST: &str = "604800s";

/// The names of the places that the app's jobs need.
pub(super) fn places(m: &ManifestSpec) -> Vec<String> {
    JobSpec::places(&m.jobs).iter().map(JobSpec::place).collect()
}

fn name(x: &Target<'_>, place: &str) -> String {
    format!("{}{place}", x.n.jobs())
}

pub(super) fn url(c: &Clients, x: &Target<'_>, place: &str) -> String {
    format!("{}/v2/{}/jobs/{}", c.apis.run, x.location(), name(x, place))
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

/// The app's Cloud Run jobs, by place.
async fn existing(c: &Clients, x: &Target<'_>) -> Result<BTreeMap<String, Value>> {
    let url = format!("{}/v2/{}/jobs?pageSize=100", c.apis.run, x.location());
    let mut ours = BTreeMap::new();
    for v in list_all(&c.rest, &url, "jobs").await.map_err(api_err("list Cloud Run jobs"))? {
        let full = v["name"].as_str().and_then(|n| n.rsplit('/').next()).unwrap_or_default().to_owned();
        if let Some(place) = full.strip_prefix(&x.n.jobs()).filter(|p| is_place(p)) {
            check_owner("Cloud Run job", &full, &labels_of(&v), x.t)?;
            ours.insert(place.to_owned(), v);
        }
    }
    Ok(ours)
}

pub(super) async fn plan(c: &Clients, x: &Target<'_>, m: &ManifestSpec, code: Option<&str>, steps: &mut Vec<Step>) -> Result<()> {
    let (mut all, found) = (places(m), existing(c, x).await?);
    let wanted = all.len();
    all.extend(found.keys().filter(|p| !all.contains(p)).cloned().collect::<Vec<_>>());
    for (i, place) in all.iter().enumerate() {
        let change = match (i < wanted, found.get(place)) {
            (false, None) => continue,
            (false, Some(_)) => Change::Delete,
            (true, None) => Change::Create,
            (true, Some(v)) if code.is_some_and(|h| labels_of(v).get("rondine-code") != Some(&code_label(h))) => Change::Update("new code".into()),
            _ => Change::Keep,
        };
        steps.push(step("jobs", place, &name(x, place), change));
    }
    Ok(())
}

pub(super) async fn apply(c: &Clients, x: &Target<'_>, m: &ManifestSpec, image: &str, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if m.jobs.is_empty() {
        return Ok(());
    }
    let mut images = vec![(None, image.to_owned())];
    for base in JobSpec::bases(&m.jobs).into_iter().flatten() {
        let made = rondine_fetch::image::build_for_job(&artifact.binary, "amd64", Some(base)).await?;
        if let Some(b) = &made.base {
            log(format!("image {} ({} MB, copied the first time)", b.reference, b.bytes().div_ceil(1_000_000)));
        }
        // under a name of its own, because the registry keeps the newest versions of every name
        let path = format!("{}-{}", image::repository_path(&x.t.region, &x.project, &x.n.repository()), base_key(base));
        let made = image::push(&c.rest, &path, &made, &code_label(&artifact.hash)).await?;
        log(format!("image {made}"));
        images.push((Some(base), made));
    }
    ensure_service_account(c, x, "jobs", "rondine jobs").await?;
    let run = format!("{}/v2", c.apis.run);
    let there = existing(c, x).await?;
    for job in JobSpec::places(&m.jobs) {
        let place = job.place();
        let image = images.iter().find(|(b, _)| *b == job.base.as_deref()).map(|(_, i)| i).ok_or_else(|| Error::internal("a job without an image"))?;
        let body = body(x, job.size, image, &artifact.hash);
        let mut attempt = 0;
        loop {
            let done = match there.contains_key(&place) {
                false => create(c, &format!("{run}/{}/jobs?jobId={}", x.location(), name(x, &place)), &body, "create Cloud Run job").await,
                true => c.rest.json(Method::PATCH, &url(c, x, &place), Some(&body)).await.map(Some).map_err(api_err("update Cloud Run job")),
            };
            match done {
                Ok(op) => {
                    if let Some(op) = op {
                        wait_op(&c.rest, &run, op, "deploy Cloud Run job").await?;
                    }
                    break;
                }
                // the new service account is not visible everywhere yet
                Err(e) if attempt < 20 && ["does not exist", "may not exist", "not found"].iter().any(|t| e.message().contains(t)) => {
                    attempt += 1;
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                }
                Err(e) => return Err(e),
            }
        }
        log(format!("jobs {}", name(x, &place)));
    }
    Ok(())
}

/// Deletes all Cloud Run jobs but those in the places `keep`; what runs in them is stopped. The identity goes with the last one.
pub(super) async fn delete(c: &Clients, x: &Target<'_>, keep: &[String], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for place in existing(c, x).await?.keys().filter(|p| !keep.contains(p)) {
        let run = format!("{}/v2", c.apis.run);
        match c.rest.json(Method::DELETE, &url(c, x, place), None).await {
            Ok(op) => drop(wait_op(&c.rest, &run, op, "delete Cloud Run job").await?),
            Err(e) if e.is_not_found() => {}
            Err(e) => return Err(api_err("delete Cloud Run job")(e)),
        }
        log(format!("jobs {}", name(x, place)));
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
    use super::super::spec::test_target;
    use super::super::target::tests::{manifest, target};
    use super::*;

    #[test]
    fn one_cloud_run_job_per_size_and_base() {
        let t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        let mut m = manifest();
        assert!(places(&m).is_empty() && !service_env(&x, &m).contains_key(crate::jobs::JOBS_VAR));
        m.jobs = [Size::Large, Size::Small, Size::Large].map(|size| JobSpec { size, base: None }).into();
        assert_eq!(places(&m), ["small", "large"]);
        let c = Clients::new(std::sync::Arc::new(crate::rest::NoAuth));
        assert_eq!(format!("{}large", service_env(&x, &m)[crate::jobs::JOBS_VAR]), url(&c, &x, "large"), "the app and the provisioner agree");
        let b = body(&x, Size::Large, "img@sha256:a", &"f".repeat(64));
        let task = &b["template"]["template"];
        assert_eq!((&task["maxRetries"], &task["containers"][0]["resources"]["limits"]), (&json!(0), &json!({ "cpu": "4", "memory": "8192Mi" })));
        assert_eq!(task["serviceAccount"], "orders-prod-gcp-us-job@acme-orders.iam.gserviceaccount.com");
    }
}
