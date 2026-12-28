//! Restored copies of the documents: a Cosmos DB account per copy, in the same resource group. Tags on
//! the group say which copy the app uses and when each one was ready.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{check_owner, cosmos_body, identity, tag_map, Clients, Ids, API_COSMOS, API_RG};
use rondine::{Error, Result, Timestamp};
use serde_json::{json, Value};
use std::time::Duration;

/// On the resource group: the copy the app uses.
const IN_USE: &str = "rondine:in-use";

/// On the resource group: when a copy was ready.
fn ready_tag(copy: &str) -> String {
    format!("rondine:ready-{copy}")
}

async fn group(c: &Clients, t: &TargetSpec) -> Result<(Ids, Option<Value>)> {
    let ids = Ids::new(&identity(c, t).await?, &Names::new(t));
    let g = c.arm.get(&ids.group(), API_RG).await?;
    if let Some(g) = &g {
        check_owner("resource group", &ids.rg, &tag_map(g), t)?;
    }
    Ok((ids, g))
}

/// The copy the app uses, `None` for the original tables.
pub async fn data_in_use(c: &Clients, t: &TargetSpec) -> Result<Option<String>> {
    Ok(group(c, t).await?.1.and_then(|g| tag_map(&g).get(IN_USE).cloned()))
}

/// When the copy in `t.data` was ready; fails if it doesn't exist or isn't finished.
pub async fn data_since(c: &Clients, t: &TargetSpec) -> Result<Option<String>> {
    let Some(copy) = &t.data else { return Ok(None) };
    let (_, g) = group(c, t).await?;
    let since = g.and_then(|g| tag_map(&g).get(&ready_tag(copy)).cloned());
    since.map(Some).ok_or_else(|| Error::invalid(format!("the copy `{copy}` does not exist, or its restore has not finished")))
}

/// Fails unless the data `t` names has every table.
pub async fn check_data(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<()> {
    data_since(c, t).await?;
    let (ids, _) = group(c, t).await?;
    let n = Names::new(t);
    for tb in &m.tables {
        let path = format!("{}/sqlDatabases/{}/containers/{}", ids.cosmos(&n), n.database(&m.app), n.container(&tb.name));
        if c.arm.get(&path, API_COSMOS).await?.is_none() {
            return Err(Error::invalid(format!("table `{}` does not exist in `{}`", tb.name, n.cosmos_account())));
        }
    }
    Ok(())
}

/// The group's tags with the copy in use.
pub(super) fn mark_in_use(t: &TargetSpec, tags: &mut serde_json::Map<String, Value>) {
    match &t.data {
        Some(copy) => drop(tags.insert(IN_USE.into(), json!(copy))),
        None => drop(tags.remove(IN_USE)),
    }
}

/// Restores the documents in use, as they were at `to`, into a new account. Changes nothing the app
/// uses. Run again after a failure, it continues.
pub async fn restore(c: &Clients, t: &TargetSpec, _: &ManifestSpec, to: Timestamp, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let (ids, g) = group(c, t).await?;
    let Some(g) = g else { return Err(Error::invalid("nothing is deployed here")) };
    let source = Names::new(t).cosmos_account();
    let name = rondine::restore::copy_name(to);
    let copy = TargetSpec { data: Some(name.clone()), ..t.clone() };
    let account = Names::new(&copy).cosmos_account();
    let path = ids.cosmos(&Names::new(&copy));
    if c.arm.get(&path, API_COSMOS).await?.is_none() {
        let url = format!("/subscriptions/{}/providers/Microsoft.DocumentDB/locations/{}/restorableDatabaseAccounts", ids.sub, t.region);
        let all = c.arm.list(&url, API_COSMOS).await?;
        let from = all.iter().find(|a| a["properties"]["accountName"] == *source && a["properties"]["deletionTime"].is_null()).ok_or_else(|| {
            Error::invalid(format!("account `{source}` has no continuous backups; they are on for production environments, or with `.backups(7.days())`"))
        })?;
        let mut body = cosmos_body(&copy);
        body["properties"]["createMode"] = json!("Restore");
        body["properties"]["restoreParameters"] = json!({
            "restoreMode": "PointInTime",
            "restoreSource": from["id"],
            "restoreTimestampInUtc": to.to_string(),
        });
        let r = c.arm.put_raw(&path, API_COSMOS, &body).await?;
        if !(200..300).contains(&r.status) {
            return Err(Error::unavailable(format!("restore: HTTP {}: {}", r.status, r.error_text())));
        }
    }
    log(format!("restoring {source} into {account} (often takes more than 15 minutes)"));
    loop {
        let v = c.arm.get(&path, API_COSMOS).await?.unwrap_or(Value::Null);
        match v["properties"]["provisioningState"].as_str() {
            Some("Succeeded") => break,
            Some("Failed" | "Canceled") => return Err(Error::unavailable(format!("the restore into `{account}` failed; delete that account and try again"))),
            _ => tokio::time::sleep(Duration::from_secs(15)).await,
        }
    }
    // read again: others may have changed the tags in the meantime
    let now = c.arm.get(&ids.group(), API_RG).await?.unwrap_or(g);
    let mut tags = now["tags"].as_object().cloned().unwrap_or_default();
    if !tags.contains_key(&ready_tag(&name)) {
        tags.insert(ready_tag(&name), json!(crate::util::now().to_string()));
        c.arm.put(&ids.group(), API_RG, &json!({ "location": now["location"], "tags": tags })).await?;
    }
    log(format!("account {account} is ready"));
    Ok(())
}
