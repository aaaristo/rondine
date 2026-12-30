//! The change feed: the Eventarc trigger that delivers the outbox to the service.

use super::spec::ManifestSpec;
use super::tables::database;
use super::target::{create, delete_labeled, get_opt, step, Change, Clients, Step, Target};
use super::{api_err, check_owner, labels_of, wait_op, Labels};
use crate::events::CHANGE_PATH;
use reqwest::Method;
use rondine::Result;
use serde_json::{json, Value};
use std::time::Duration;

fn trigger_body(x: &Target<'_>, location: &str) -> Value {
    json!({
        "name": format!("projects/{}/locations/{location}/triggers/{}", x.project, x.n.trigger()),
        "eventFilters": [
            { "attribute": "type", "value": "google.cloud.firestore.document.v1.created" },
            { "attribute": "database", "value": x.n.database() },
            { "attribute": "document", "value": format!("{}/{{id}}", x.n.outbox()), "operator": "match-path-pattern" },
        ],
        "destination": { "cloudRun": { "service": x.n.service(), "region": x.t.region, "path": CHANGE_PATH } },
        "serviceAccount": x.events_email(),
        // the only format Firestore events come in; the service just reads the headers
        "eventDataContentType": "application/protobuf",
        "labels": Labels::of(x.t).json("changes"),
    })
}

/// Whether the trigger watches the database in use.
fn watches(trigger: &Value, x: &Target<'_>) -> bool {
    let filters = trigger["eventFilters"].as_array().cloned().unwrap_or_default();
    filters.iter().any(|f| f["attribute"] == "database" && f["value"] == x.n.database())
}

async fn trigger_location(c: &Clients, x: &Target<'_>) -> Result<String> {
    // Firestore triggers live where the database is (a region or a multi-region like nam5)
    Ok(database(c, x).await?.and_then(|d| d["locationId"].as_str().map(str::to_owned)).unwrap_or_else(|| x.t.region.clone()))
}

fn trigger_url(c: &Clients, x: &Target<'_>, location: &str) -> String {
    format!("{}/v1/projects/{}/locations/{location}/triggers/{}", c.apis.eventarc, x.project, x.n.trigger())
}

pub(super) async fn plan_trigger(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    if !m.change_handlers.is_empty() {
        let location = trigger_location(c, x).await?;
        let url = trigger_url(c, x, &location);
        let change = match get_opt(c, &url, "get Eventarc trigger").await? {
            Some(v) => {
                check_owner("trigger", &x.n.trigger(), &labels_of(&v), t)?;
                if watches(&v, x) { Change::Keep } else { Change::Update("watch the other database".into()) }
            }
            None => Change::Create,
        };
        steps.push(step("trigger", "change feed", &x.n.trigger(), change));
    }
    Ok(())
}

pub(super) async fn apply_trigger(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    if !m.change_handlers.is_empty() {
        let location = trigger_location(c, x).await?;
        let url = trigger_url(c, x, &location);
        let mut trigger = get_opt(c, &url, "get Eventarc trigger").await?;
        if let Some(v) = &trigger {
            check_owner("trigger", &x.n.trigger(), &labels_of(v), t)?;
            // the database of a trigger can't be changed
            if !watches(v, x) {
                // wait: while it is being deleted, a new one with its name is refused as a duplicate
                let what = "replace Eventarc trigger";
                let op = c.rest.json(Method::DELETE, &url, None).await.map_err(api_err(what))?;
                wait_op(&c.rest, &format!("{}/v1", c.apis.eventarc), op, what).await?;
                trigger = None;
            }
        }
        match trigger {
            Some(_) => {}
            None => {
                let create_url = format!("{}/v1/projects/{}/locations/{location}/triggers?triggerId={}", c.apis.eventarc, x.project, x.n.trigger());
                let started = std::time::Instant::now();
                loop {
                    let created = match create(c, &create_url, &trigger_body(x, &location), "create Eventarc trigger").await {
                        Ok(Some(op)) => wait_op(&c.rest, &format!("{}/v1", c.apis.eventarc), op, "create Eventarc trigger").await.map(|_| ()),
                        r => r.map(|_| ()),
                    };
                    match created {
                        // Google sets this agent up on first use, which takes a few minutes
                        Err(e) if e.message().contains("Eventarc Service Agent") && started.elapsed() < Duration::from_secs(300) => {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                        r => break r?,
                    }
                }
                log(format!("trigger {} (outbox → service)", x.n.trigger()));
            }
        }
    }
    Ok(())
}

pub(super) async fn delete_trigger(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    if database(c, x).await.is_ok() {
        let location = trigger_location(c, x).await.unwrap_or_else(|_| t.region.clone());
        let url = trigger_url(c, x, &location);
        delete_labeled(c, t, &url, "trigger", &x.n.trigger(), log).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::queues::push_target;
    use super::super::schedules::{check_cron, desired_schedules, job_body};
    use super::super::spec::test_target;
    use super::super::target::tests::{manifest, target};
    use super::super::labels_in_description;
    use super::*;

    #[test]
    fn event_sources_target_the_service() {
        let mut t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        let j = job_body(&x, &manifest().schedules[0]);
        assert_eq!(j["httpTarget"]["uri"], "https://orders-prod-gcp-us-123456789012.us-central1.run.app/_rondine/events/tick/expire_abandoned");
        assert_eq!(j["timeZone"], "Etc/UTC");
        assert_eq!(j["schedule"], "0 3 * * *");
        assert_eq!(j["httpTarget"]["oidcToken"]["serviceAccountEmail"], x.events_email());
        assert!(check_owner("scheduler job", "j", &labels_in_description(j["description"].as_str().unwrap()), &t).is_ok());
        let tr = trigger_body(&x, "nam5");
        assert_eq!(tr["name"], "projects/acme-orders/locations/nam5/triggers/orders-prod-gcp-us-changes");
        assert_eq!(tr["eventFilters"][2]["value"], "orders-prod-gcp-us--outbox/{id}");
        assert_eq!(tr["destination"]["cloudRun"]["path"], "/_rondine/events/change");
        assert_eq!(tr["eventDataContentType"], "application/protobuf");
        let p = push_target(&x, "render-invoice");
        assert_eq!(p.endpoint, "https://orders-prod-gcp-us-123456789012.us-central1.run.app/_rondine/events/queue/render-invoice");
        assert_eq!(p.audience, x.service_url());
        assert_eq!(desired_schedules(&manifest(), &t).len(), 2);
        t.leader = false;
        let m = manifest();
        let names: Vec<&str> = desired_schedules(&m, &t).iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["warm"]);
        assert!(check_cron("0 3 * *").is_err());
    }
}
