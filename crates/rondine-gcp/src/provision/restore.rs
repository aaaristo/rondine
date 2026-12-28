//! Restored copies of the documents: a Firestore database per copy, cloned from the one in use. Labels
//! on the image repository say which copy the app uses and which ones are complete.

use super::spec::{ManifestSpec, TargetSpec};
use super::target::{database, get_opt, identity, repository_labels, Clients, Target};
use super::{api_err, delete, wait_op};
use reqwest::Method;
use rondine::{Error, Result, Timestamp};
use serde_json::{json, Value};
use std::collections::HashMap;

const IN_USE: &str = "rondine-in-use";

fn ready_label(copy: &str) -> String {
    format!("rondine-ready-{copy}")
}

async fn write_labels(c: &Clients, x: &Target<'_>, labels: &HashMap<String, String>) -> Result<()> {
    let url = format!("{}/v1/{}?updateMask=labels", c.apis.artifactregistry, x.repository());
    c.rest.json(Method::PATCH, &url, Some(&json!({ "labels": labels }))).await.map_err(api_err("label the repository"))?;
    Ok(())
}

/// The copy the app uses, `None` for the original tables.
pub async fn data_in_use(c: &Clients, t: &TargetSpec) -> Result<Option<String>> {
    let x = identity(c, t).await?;
    Ok(repository_labels(c, &x).await?.and_then(|l| l.get(IN_USE).cloned()))
}

/// Records which copy the app uses.
pub(super) async fn set_in_use(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let mut labels = repository_labels(c, x).await?.unwrap_or_default();
    if labels.get(IN_USE) == x.t.data.as_ref() {
        return Ok(());
    }
    match &x.t.data {
        Some(copy) => labels.insert(IN_USE.into(), copy.clone()),
        None => labels.remove(IN_USE),
    };
    write_labels(c, x, &labels).await?;
    log(format!("tables in use: {}", x.t.data.as_deref().unwrap_or("original")));
    Ok(())
}

/// Fails unless the data `t` names exists and is complete.
pub async fn check_data(c: &Clients, t: &TargetSpec, _: &ManifestSpec) -> Result<()> {
    let x = identity(c, t).await?;
    let Some(copy) = &t.data else { return Ok(()) };
    let ready = repository_labels(c, &x).await?.is_some_and(|l| l.contains_key(&ready_label(copy)));
    if !ready || database(c, &x).await?.is_none() {
        return Err(Error::invalid(format!("the copy `{copy}` does not exist, or its restore has not finished")));
    }
    Ok(())
}

/// Clones the database in use, as it was at `to`, into a new one. Changes nothing the app uses. The
/// database is shared, so the clone also has the tables of the project's other apps.
pub async fn restore(c: &Clients, t: &TargetSpec, _: &ManifestSpec, to: Timestamp, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let x = identity(c, t).await?;
    let Some(mut labels) = repository_labels(c, &x).await? else { return Err(Error::invalid("nothing is deployed here")) };
    let name = rondine::restore::copy_name(to);
    let of_copy = TargetSpec { data: Some(name.clone()), ..t.clone() };
    let copy = x.beside(&of_copy);
    if labels.contains_key(&ready_label(&name)) {
        log(format!("database {} is ready", copy.n.database()));
        return Ok(());
    }
    if database(c, &copy).await?.is_some() {
        return Err(Error::conflict(format!(
            "database `{}` is left from a restore that did not finish; delete it, or restore to another minute",
            copy.n.database()
        )));
    }
    let source = database(c, &x).await?.ok_or_else(|| Error::invalid("there is no Firestore database"))?;
    if source["pointInTimeRecoveryEnablement"] != "POINT_IN_TIME_RECOVERY_ENABLED" {
        return Err(Error::invalid("the database has no backups; they are on for production environments, or with `.backups(7.days())`"));
    }
    if let Some(from) = source["earliestVersionTime"].as_str().and_then(Timestamp::parse_rfc3339).filter(|from| to < *from) {
        return Err(Error::invalid(format!("the database can be restored to {from} at the earliest")));
    }
    log(format!("restoring {} into {}", x.n.database(), copy.n.database()));
    let url = format!("{}/v1/projects/{}/databases:clone", c.apis.firestore, x.project);
    let body = json!({ "databaseId": copy.n.database(), "pitrSnapshot": { "database": x.database(), "snapshotTime": to.to_string() } });
    let what = "clone the Firestore database";
    let mut op = c.rest.json(Method::POST, &url, Some(&body)).await.map_err(api_err(what))?;
    // large databases take hours
    while op["done"] != true {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        let at = op["name"].as_str().ok_or_else(|| Error::unavailable(format!("{what}: no operation")))?.to_owned();
        op = c.rest.get(&format!("{}/v1/{at}", c.apis.firestore)).await.map_err(api_err(what))?;
    }
    wait_op(&c.rest, &format!("{}/v1", c.apis.firestore), op, what).await?;
    labels.extend(repository_labels(c, &x).await?.unwrap_or_default());
    labels.insert(ready_label(&name), "true".into());
    write_labels(c, &x, &labels).await?;
    log(format!("database {} is ready", copy.n.database()));
    Ok(())
}

/// Deletes every restored copy of this target.
pub(super) async fn delete_copies(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let all = get_opt(c, &format!("{}/v1/projects/{}/databases", c.apis.firestore, x.project), "list Firestore databases").await?.unwrap_or(Value::Null);
    let prefix = format!("projects/{}/databases/{}", x.project, x.n.copies());
    for name in all["databases"].as_array().into_iter().flatten().filter_map(|d| d["name"].as_str()) {
        if !name.strip_prefix(&prefix).is_some_and(rondine::restore::is_copy_name) {
            continue;
        }
        let url = format!("{}/v1/{name}", c.apis.firestore);
        let what = "delete a restored database";
        let op = c.rest.json(Method::PATCH, &format!("{url}?updateMask=deleteProtectionState"), Some(&json!({ "deleteProtectionState": "DELETE_PROTECTION_DISABLED" }))).await.map_err(api_err(what))?;
        wait_op(&c.rest, &format!("{}/v1", c.apis.firestore), op, what).await?;
        delete(&c.rest, &url, what).await?;
        log(format!("database {} (data deleted)", name.rsplit('/').next().unwrap_or(name)));
    }
    Ok(())
}
