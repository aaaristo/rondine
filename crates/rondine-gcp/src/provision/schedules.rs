//! Schedules: Cloud Scheduler jobs.

use super::spec::{ManifestSpec, ScheduleSpec, TargetSpec};
use super::target::{create, step, Change, Clients, Step, Target};
use super::{api_err, check_owner, delete, labels_in_description, list_all, Labels};
use crate::events::TICK_PATH;
use crate::rest::enc;
use reqwest::Method;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(crate) fn desired_schedules<'a>(m: &'a ManifestSpec, t: &TargetSpec) -> Vec<&'a ScheduleSpec> {
    m.schedules.iter().filter(|s| s.run == "every_region" || t.leader).collect()
}

pub(super) fn job_body(x: &Target<'_>, s: &ScheduleSpec) -> Value {
    json!({
        "name": x.job(&s.name),
        "description": Labels::of(x.t).description(&format!("schedule-{}", s.name)),
        "schedule": s.cron,
        "timeZone": "Etc/UTC",
        "httpTarget": {
            "uri": format!("{}{TICK_PATH}{}", x.service_url(), enc(&s.name)),
            "httpMethod": "POST",
            "oidcToken": { "serviceAccountEmail": x.events_email(), "audience": x.service_url() },
        },
        "retryConfig": { "retryCount": 3, "minBackoffDuration": "10s", "maxBackoffDuration": "300s" },
        // a scheduled run may take the portable 14 minutes (the Cloud Run timeout is 900 s)
        "attemptDeadline": "900s",
    })
}

/// The 5 cron fields Cloud Scheduler takes as-is (unix cron, `Etc/UTC`).
pub(super) fn check_cron(expr: &str) -> Result<()> {
    if expr.split_whitespace().count() != 5 {
        return Err(Error::invalid(format!("cron `{expr}` must have 5 fields")));
    }
    Ok(())
}

/// Our scheduler jobs (by name prefix), name → job.
async fn our_jobs(c: &Clients, x: &Target<'_>) -> Result<BTreeMap<String, Value>> {
    let url = format!("{}/v1/{}/jobs", c.apis.scheduler, x.location());
    let list = match list_all(&c.rest, &url, "jobs").await {
        Ok(l) => l,
        Err(e) if e.status == 403 || e.status == 404 => Vec::new(), // API not enabled yet
        Err(e) => return Err(api_err("list scheduler jobs")(e)),
    };
    let prefix = format!("{}/jobs/{}-", x.location(), x.n.base);
    Ok(list.into_iter().filter_map(|j| Some((j["name"].as_str()?.to_owned(), j.clone()))).filter(|(n, _)| n.starts_with(&prefix)).collect())
}

pub(super) async fn plan_schedules(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    let have = our_jobs(c, x).await?;
    let want = desired_schedules(m, t);
    for s in &want {
        let name = x.job(&s.name);
        let change = match have.get(&name) {
            None => Change::Create,
            Some(j) => {
                check_owner("scheduler job", &name, &labels_in_description(j["description"].as_str().unwrap_or_default()), t)?;
                if j["schedule"] != s.cron.as_str() {
                    Change::Update(format!("{} → {}", j["schedule"].as_str().unwrap_or("?"), s.cron))
                } else if j["httpTarget"]["uri"] != job_body(x, s)["httpTarget"]["uri"] {
                    Change::Update("target".into())
                } else {
                    Change::Keep
                }
            }
        };
        steps.push(step("schedule", &s.name, &name, change));
    }
    for name in have.keys().filter(|h| !want.iter().any(|s| &x.job(&s.name) == *h)) {
        steps.push(step("schedule", "no longer declared", name, Change::Delete));
    }
    Ok(())
}

pub(super) async fn apply_schedules(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let have = our_jobs(c, x).await?;
    let want = desired_schedules(m, x.t);
    let base = format!("{}/v1", c.apis.scheduler);
    for s in &want {
        let name = x.job(&s.name);
        let body = job_body(x, s);
        match have.get(&name) {
            None => {
                create(c, &format!("{base}/{}/jobs", x.location()), &body, "create scheduler job").await?;
                log(format!("schedule {name} {}", s.cron));
            }
            Some(j) => {
                check_owner("scheduler job", &name, &labels_in_description(j["description"].as_str().unwrap_or_default()), x.t)?;
                if j["schedule"] != body["schedule"] || j["httpTarget"]["uri"] != body["httpTarget"]["uri"] || j["timeZone"] != body["timeZone"] {
                    c.rest.json(Method::PATCH, &format!("{base}/{name}"), Some(&body)).await.map_err(api_err("update scheduler job"))?;
                    log(format!("schedule {name} {} (updated)", s.cron));
                }
            }
        }
    }
    for (name, j) in have.iter().filter(|(h, _)| !want.iter().any(|s| &x.job(&s.name) == *h)) {
        if check_owner("scheduler job", name, &labels_in_description(j["description"].as_str().unwrap_or_default()), x.t).is_ok() {
            delete(&c.rest, &format!("{base}/{name}"), "delete scheduler job").await?;
            log(format!("removed schedule {name}"));
        }
    }
    Ok(())
}

pub(super) async fn delete_schedules(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    let base = format!("{}/v1", c.apis.scheduler);
    for (name, j) in our_jobs(c, x).await? {
        check_owner("scheduler job", &name, &labels_in_description(j["description"].as_str().unwrap_or_default()), t)?;
        if delete(&c.rest, &format!("{base}/{name}"), "delete scheduler job").await? {
            log(format!("schedule {name}"));
        }
    }
    Ok(())
}
