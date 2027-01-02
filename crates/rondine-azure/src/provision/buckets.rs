//! Files: the storage account, a blob container per bucket, CORS, how long deleted files are
//! kept, and the static files of the app.

use super::permissions::{assign_role, deployer, roles};
use super::resources::{ensure_owned, tags, Ids, API_STORAGE};
use super::spec::{ManifestSpec, Names, TargetSpec, DEPLOYMENT_CONTAINER};
use super::target::{step, Change, Clients, Step};
use rondine::cors::PREFLIGHT_MAX_AGE_SECS;
use rondine::Result;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

pub(super) fn blob_endpoint(n: &Names) -> String {
    format!("https://{}.blob.core.windows.net", n.storage_account())
}

pub(super) fn desired_containers(m: &ManifestSpec, n: &Names) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = m.buckets.iter().map(|b| (b.name.clone(), n.blob_container(&b.name))).collect();
    out.push(("deployments".into(), DEPLOYMENT_CONTAINER.into()));
    out
}

/// Host-managed storage entities that are neither declared nor orphans.
pub(super) fn host_owned(name: &str) -> bool {
    name.starts_with("azure-webjobs") || name.starts_with("scm-") || name.starts_with("app-package-")
}

/// The blob service's CORS rule that lets the allowed websites use presigned URLs; empty if
/// there are none.
pub(super) fn wanted_cors(t: &TargetSpec) -> Value {
    if t.allowed_origins.is_empty() {
        return json!([]);
    }
    json!([{
        "allowedOrigins": t.allowed_origins,
        "allowedMethods": ["GET", "HEAD", "PUT"],
        "allowedHeaders": ["*"],
        "exposedHeaders": ["*"],
        "maxAgeInSeconds": PREFLIGHT_MAX_AGE_SECS,
    }])
}

pub(super) fn cors_of(blob_service: &Value) -> Value {
    let rules = &blob_service["properties"]["cors"]["corsRules"];
    if rules.is_array() { rules.clone() } else { json!([]) }
}

/// Whether deleted and overwritten files are kept as long as wanted.
pub(super) fn keeps_files(blob_service: &Value, days: Option<u32>) -> bool {
    let kept = |k: &str| {
        let p = &blob_service["properties"][k];
        if p["enabled"] == true { p["days"].as_u64().unwrap_or(0) as u32 } else { 0 }
    };
    days.is_none_or(|d| kept("deleteRetentionPolicy") == d && kept("containerDeleteRetentionPolicy") == d)
}

/// The blob service settings with other CORS rules: a PUT replaces all of them, so what someone
/// else set (soft delete, versioning) is sent back unchanged.
pub(super) fn with_cors(blob_service: &Value, rules: Value, backup_days: Option<u32>) -> Value {
    let mut properties = blob_service["properties"].as_object().cloned().unwrap_or_default();
    properties.insert("cors".into(), json!({ "corsRules": rules }));
    if let Some(days) = backup_days {
        let keep = if days > 0 { json!({ "enabled": true, "days": days }) } else { json!({ "enabled": false }) };
        properties.insert("deleteRetentionPolicy".into(), keep.clone());
        properties.insert("containerDeleteRetentionPolicy".into(), keep);
    }
    json!({ "properties": properties })
}

pub(super) fn storage_body(t: &TargetSpec) -> Value {
    json!({
        "location": t.region,
        "kind": "StorageV2",
        "sku": { "name": "Standard_LRS" },
        "tags": tags(t, "storage"),
        "properties": {
            "allowSharedKeyAccess": false,
            "allowBlobPublicAccess": false,
            "minimumTlsVersion": "TLS1_2",
            "supportsHttpsTrafficOnly": true,
            "defaultToOAuthAuthentication": true
        }
    })
}

/// Compares the blob service, and reads the containers and queues that exist.
pub(super) async fn plan_account(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, have_storage: bool, steps: &mut Vec<Step>) -> Result<(Vec<Value>, Vec<Value>)> {
    let (blobs, queues) = if have_storage {
        let sa = ids.storage(n);
        let blob_service = c.arm.get(&format!("{sa}/blobServices/default"), API_STORAGE).await?.unwrap_or(Value::Null);
        if !keeps_files(&blob_service, t.backup_days) {
            steps.push(step("backups", "files", &n.storage_account(), Change::Update("how long deleted files are kept".into())));
        }
        if cors_of(&blob_service) != wanted_cors(t) {
            steps.push(step("blob service", "browser access", &n.storage_account(), Change::Update("websites that may use presigned URLs".into())));
        }
        (
            c.arm.list(&format!("{sa}/blobServices/default/containers"), API_STORAGE).await?,
            c.arm.list(&format!("{sa}/queueServices/default/queues"), API_STORAGE).await?,
        )
    } else {
        (Vec::new(), Vec::new())
    };
    Ok((blobs, queues))
}

pub(super) fn plan(m: &ManifestSpec, n: &Names, have_blobs: &BTreeSet<String>, steps: &mut Vec<Step>) {
    let want_blobs = desired_containers(m, n);
    for (logical, physical) in &want_blobs {
        steps.push(step("bucket", logical, physical, if have_blobs.contains(physical) { Change::Keep } else { Change::Create }));
    }
    for name in have_blobs.iter().filter(|b| !host_owned(b) && !want_blobs.iter().any(|(_, p)| p == *b)) {
        steps.push(step("bucket", "no longer declared", name, Change::Orphan));
    }
}

/// The account's rules about old files with one that deletes received emails, or `None` if it is there. A PUT replaces
/// all of them, so those of others are sent back.
fn with_expiry(have: &Value, container: &str) -> Option<Value> {
    const RULE: &str = "rondine-emails";
    let ours = json!({
        "name": RULE,
        "enabled": true,
        "type": "Lifecycle",
        "definition": {
            "actions": { "baseBlob": { "delete": { "daysAfterModificationGreaterThan": rondine::mailbox::KEEP_DAYS } } },
            "filters": { "blobTypes": ["blockBlob"], "prefixMatch": [format!("{container}/")] },
        },
    });
    let mut rules = have["properties"]["policy"]["rules"].as_array().cloned().unwrap_or_default();
    let same = |r: &Value| {
        let days = |r: &Value| r["definition"]["actions"]["baseBlob"]["delete"]["daysAfterModificationGreaterThan"].as_f64();
        r["name"] == RULE && r["enabled"] != false && days(r) == days(&ours) && r["definition"]["filters"]["prefixMatch"] == ours["definition"]["filters"]["prefixMatch"]
    };
    if rules.iter().any(same) {
        return None;
    }
    rules.retain(|r| r["name"] != RULE);
    rules.push(ours);
    Some(json!({ "properties": { "policy": { "rules": rules } } }))
}

pub(super) async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, ids: &Ids, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    // blobs and queues
    let sa = ids.storage(n);
    ensure_owned(c, t, "storage account", &sa, API_STORAGE, &n.storage_account()).await?;
    c.arm.put(&sa, API_STORAGE, &storage_body(t)).await?;
    log(format!("storage account {}", n.storage_account()));
    let blob_service = format!("{sa}/blobServices/default");
    let have = c.arm.get(&blob_service, API_STORAGE).await?.unwrap_or(Value::Null);
    if cors_of(&have) != wanted_cors(t) || !keeps_files(&have, t.backup_days) {
        c.arm.put_plain(&blob_service, API_STORAGE, &with_cors(&have, wanted_cors(t), t.backup_days)).await?;
        log("browser access to blobs, and how long deleted files are kept".to_owned());
    }
    for (_, container) in desired_containers(m, n) {
        c.arm.put(&format!("{sa}/blobServices/default/containers/{container}"), API_STORAGE, &json!({ "properties": { "publicAccess": "None" } })).await?;
        log(format!("blob container {container}"));
    }
    if m.buckets.iter().any(|b| b.name == rondine::mailbox::BUCKET) {
        let path = format!("{sa}/managementPolicies/default");
        let have = c.arm.get(&path, API_STORAGE).await?.unwrap_or(Value::Null);
        if let Some(rules) = with_expiry(&have, &n.blob_container(rondine::mailbox::BUCKET)) {
            c.arm.put_plain(&path, API_STORAGE, &rules).await?;
        }
    }
    Ok(())
}

pub(super) async fn publish_assets(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let sa = ids.storage(n);
    if let Some(a) = &t.assets {
        let container = n.blob_container(rondine::assets::BUCKET);
        let (oid, kind) = deployer(c).await?;
        // this account takes no shared keys, so whoever deploys gets access to this one container
        assign_role(c, ids, &format!("{sa}/blobServices/default/containers/{container}"), roles::STORAGE_BLOB_DATA_CONTRIBUTOR, &oid, kind).await?;
        let account = n.storage_account();
        let bindings = crate::bindings::Bindings { buckets: HashMap::from([(crate::bindings::env_key(rondine::assets::BUCKET), container)]), ..Default::default() };
        let auth = crate::storage::StorageAuth::Token(c.credential.clone());
        let storage = crate::storage::Storage::new(c.http.clone(), &account, &format!("https://{account}.blob.core.windows.net"), &format!("https://{account}.queue.core.windows.net"), auth);
        let store = crate::blobs::AzureBlobStore::new(Arc::new(storage), Arc::new(bindings));
        // a new role takes up to a few minutes to work
        let mut attempt = 0;
        while let Err(e) = rondine::blob::BlobStore::list(&store, rondine::assets::BUCKET, "", None, 1).await {
            attempt += 1;
            if attempt == 60 || !e.to_string().contains("403") {
                return Err(e);
            }
            if attempt == 1 {
                log("waiting for access to the static files (can take a few minutes)".to_owned());
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        let new = a.publish(&store).await?;
        log(format!("static files ({} files, {new} new)", a.index.len()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_emails_expire() {
        let theirs = json!({ "name": "theirs", "type": "Lifecycle" });
        let new = with_expiry(&json!({ "properties": { "policy": { "rules": [theirs] } } }), "app-emails").unwrap();
        let rules = new["properties"]["policy"]["rules"].as_array().unwrap();
        assert_eq!((rules.len(), &rules[0], &rules[1]["definition"]["filters"]["prefixMatch"]), (2, &theirs, &json!(["app-emails/"])));
        // Azure answers with a float
        let mut again = new.clone();
        again["properties"]["policy"]["rules"][1]["definition"]["actions"]["baseBlob"]["delete"]["daysAfterModificationGreaterThan"] = json!(14.0);
        assert_eq!(with_expiry(&again, "app-emails"), None);
        assert!(with_expiry(&Value::Null, "app-emails").is_some());
    }

    #[test]
    fn browser_access_keeps_the_other_blob_settings() {
        let mut t = super::super::spec::tests::target();
        assert_eq!(cors_of(&Value::Null), wanted_cors(&t), "nothing to do without allowed websites");
        t.allowed_origins = vec!["https://app.acme.com".into()];
        let have = json!({ "properties": { "deleteRetentionPolicy": { "enabled": true, "days": 7 }, "cors": { "corsRules": [] } } });
        let body = with_cors(&have, wanted_cors(&t), None);
        assert_eq!(body["properties"]["deleteRetentionPolicy"]["days"], 7);
        assert_eq!(cors_of(&body), wanted_cors(&t));
        assert_eq!(cors_of(&body)[0]["allowedOrigins"], json!(["https://app.acme.com"]));
    }
}
