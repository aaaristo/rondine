//! Restored copies of the documents: a Firestore database per copy, cloned from the one in use. Labels
//! on the image repository say which copy the app uses and which ones are complete.

use super::spec::{Database, ManifestSpec, TargetSpec};
use super::target::{database, get_opt, identity, repository_labels, Clients, Target};
use super::{api_err, delete, wait_op};
use reqwest::Method;
use rondine::{Error, Result, Timestamp};
use serde_json::{json, Value};
use std::collections::HashMap;

const IN_USE: &str = "rondine-in-use";
/// Which database the app was created with. Without it, the app is in `(default)`, with a role for the whole project.
pub(super) const DATABASE: &str = "rondine-database";

/// The value of [`DATABASE`].
pub(super) fn database_label(d: Database) -> Option<&'static str> {
    match d {
        Database::Project => None,
        Database::Shared => Some("shared"),
        Database::Own => Some("own"),
    }
}

/// Which database an app gets that wants `wish`. Data never moves, so an app that exists stays where it is.
/// `labels`: those of its repository, if there is one.
fn settled(wish: Database, labels: Option<&HashMap<String, String>>) -> Result<Database> {
    let Some(labels) = labels else { return Ok(wish) };
    Ok(match (labels.get(DATABASE).map(String::as_str), wish) {
        (Some("own"), Database::Shared) => {
            return Err(Error::invalid(
                "the app already has a Firestore database of its own, and data doesn't move; remove `.shared_database()`, or delete the app with its data first",
            ))
        }
        (Some("own"), _) => Database::Own,
        (Some(_), _) | (None, Database::Own | Database::Shared) => Database::Shared,
        (None, Database::Project) => Database::Project,
    })
}

/// Sets [`TargetSpec::database`] to what the app has already; an app that is new keeps its wish.
pub async fn settle_database(c: &Clients, t: &mut TargetSpec) -> Result<()> {
    let labels = repository_labels(c, &identity(c, t).await?).await?;
    t.database = settled(t.database, labels.as_ref())?;
    Ok(())
}

/// Notes that an app that had a role for the whole project is limited to the shared database from now on.
pub(super) async fn note_database(c: &Clients, x: &Target<'_>) -> Result<()> {
    let Some(want) = database_label(x.t.database) else { return Ok(()) };
    let mut labels = repository_labels(c, x).await?.unwrap_or_default();
    if labels.get(DATABASE).is_some_and(|have| have == want) {
        return Ok(());
    }
    labels.insert(DATABASE.into(), want.into());
    write_labels(c, x, &labels).await
}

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

/// Clones the database in use, as it was at `to`, into a new one. Changes nothing the app uses. If the
/// database is shared, the clone also has the tables of the project's other apps.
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
        delete_database(c, name, "delete a restored database", log).await?;
    }
    Ok(())
}

async fn delete_database(c: &Clients, name: &str, what: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let url = format!("{}/v1/{name}", c.apis.firestore);
    let op = c.rest.json(Method::PATCH, &format!("{url}?updateMask=deleteProtectionState"), Some(&json!({ "deleteProtectionState": "DELETE_PROTECTION_DISABLED" }))).await.map_err(api_err(what))?;
    wait_op(&c.rest, &format!("{}/v1", c.apis.firestore), op, what).await?;
    delete(&c.rest, &url, what).await?;
    log(format!("database {} (data deleted)", name.rsplit('/').next().unwrap_or(name)));
    Ok(())
}

/// Deletes the app's own database, with everything in it.
pub(super) async fn delete_own(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if x.t.database == Database::Own && x.t.data.is_none() && database(c, x).await?.is_some() {
        delete_database(c, &x.database(), "delete the app's Firestore database", log).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_app_stays_in_its_database() {
        use Database::*;
        let labels = |v: Option<&str>| v.map(|v| (DATABASE.to_owned(), v.to_owned())).into_iter().collect::<HashMap<_, _>>();
        let after = |wish, label: Option<&str>| settled(wish, Some(&labels(label)));
        for wish in [Project, Shared, Own] {
            assert_eq!(settled(wish, None).unwrap(), wish, "a new app gets what it wants");
            assert_eq!(after(wish, Some("shared")).unwrap(), Shared);
        }
        // deployed alone before, and now part of a project: same tables, but access to nothing else
        assert_eq!(after(Own, None).unwrap(), Shared);
        assert_eq!(after(Shared, None).unwrap(), Shared);
        // alone, before and after
        assert_eq!(after(Project, None).unwrap(), Project);
        // from a project to an app alone
        assert_eq!(after(Project, Some("own")).unwrap(), Own);
        assert!(after(Shared, Some("own")).unwrap_err().message().contains("data doesn't move"));
    }
}
