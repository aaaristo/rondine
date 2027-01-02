//! The R2 buckets.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use rondine::{Error, ErrorKind, Result};
use serde_json::{json, Value};
use std::time::Duration;

async fn bucket_exists(c: &Clients, account: &str, name: &str) -> Result<bool> {
    Ok(c.api.get(&format!("/accounts/{account}/r2/buckets/{name}")).await?.is_some())
}

async fn empty_bucket(c: &Clients, account: &str, bucket: &str) -> Result<()> {
    loop {
        let objects = c.api.get(&format!("/accounts/{account}/r2/buckets/{bucket}/objects?per_page=1000")).await?.unwrap_or(Value::Null);
        let keys: Vec<String> =
            objects.as_array().map(|a| a.iter().filter_map(|o| o["key"].as_str().map(str::to_owned)).collect()).unwrap_or_default();
        if keys.is_empty() {
            return Ok(());
        }
        for k in keys {
            let key = crate::presign::encode_path(&k).replace('/', "%2F");
            c.api.delete(&format!("/accounts/{account}/r2/buckets/{bucket}/objects/{key}")).await?;
        }
    }
}

/// Deletes an emptied bucket. One with uploads that nobody finished is not empty for Cloudflare, and only its
/// own job for emptying a bucket gets rid of them. That job doesn't work while there are rules for new files.
async fn delete_bucket(c: &Clients, account: &str, bucket: &str) -> Result<()> {
    let path = format!("/accounts/{account}/r2/buckets/{bucket}");
    let refused = |r: &Result<()>| r.as_ref().is_err_and(|e| e.kind() == ErrorKind::Conflict);
    let mut res = c.api.delete(&path).await;
    if refused(&res) {
        c.api.post(&format!("{path}/jobs"), &json!({ "jobType": "prefixDelete", "prefix": "" })).await?;
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_secs(3)).await;
            res = c.api.delete(&path).await;
            if !refused(&res) {
                break;
            }
        }
    }
    if refused(&res) {
        return Err(Error::conflict(format!(
            "Cloudflare doesn't delete the bucket `{bucket}` yet, probably because of uploads that were not finished. \
             Run the same command again later: it goes on where it stopped"
        )));
    }
    res
}

/// The buckets' part of `plan`.
pub(super) async fn plan_buckets(c: &Clients, t: &TargetSpec, account: &str, n: &Names, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    for b in &m.buckets {
        let physical = n.bucket(&b.name);
        let change = if bucket_exists(c, account, &physical).await? { Change::Keep } else { Change::Create };
        steps.push(step("bucket", &b.name, &physical, change));
        if t.backup_days.is_some_and(|d| d > 0) && ![rondine::assets::BUCKET, rondine::mailbox::BUCKET].contains(&b.name.as_str()) {
            steps.push(step("backups", &b.name, &physical, Change::Attention("Cloudflare keeps no backups of files; tables are covered".into())));
        }
    }
    Ok(())
}

/// The buckets' part of `apply`.
pub(super) async fn ensure_buckets(c: &Clients, account: &str, n: &Names, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for b in &m.buckets {
        let physical = n.bucket(&b.name);
        if !bucket_exists(c, account, &physical).await? {
            c.api.post(&format!("/accounts/{account}/r2/buckets"), &json!({ "name": physical })).await?;
            log(format!("bucket {physical}"));
        }
        if b.name == rondine::mailbox::BUCKET {
            delete_after(c, account, &physical, rondine::mailbox::KEEP_DAYS).await?;
        }
    }
    Ok(())
}

/// The bucket's rules with ours, or `None` if it is there. Other rules stay, such as Cloudflare's own about unfinished uploads.
fn with_expiry(have: &Value, days: u32) -> Option<Value> {
    const RULE: &str = "rondine: delete old emails";
    let ours = json!({ "id": RULE, "enabled": true, "conditions": { "prefix": "" }, "deleteObjectsTransition": { "condition": { "type": "Age", "maxAge": u64::from(days) * 86_400 } } });
    let mut rules = have["rules"].as_array().cloned().unwrap_or_default();
    let old = rules.iter().find(|r| r["id"] == RULE);
    if old.is_some_and(|r| r["enabled"] == true && r["deleteObjectsTransition"] == ours["deleteObjectsTransition"]) {
        return None;
    }
    rules.retain(|r| r["id"] != RULE);
    rules.push(ours);
    Some(json!({ "rules": rules }))
}

/// Makes R2 delete every file of a bucket after some days.
async fn delete_after(c: &Clients, account: &str, bucket: &str, days: u32) -> Result<()> {
    let path = format!("/accounts/{account}/r2/buckets/{bucket}/lifecycle");
    if let Some(rules) = with_expiry(&c.api.get(&path).await?.unwrap_or(Value::Null), days) {
        c.api.put(&path, &rules).await?;
    }
    Ok(())
}

/// The buckets' part of `down` with `delete_data`.
pub(super) async fn delete_buckets(c: &Clients, account: &str, n: &Names, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for b in &m.buckets {
        let physical = n.bucket(&b.name);
        if bucket_exists(c, account, &physical).await? {
            empty_bucket(c, account, &physical).await?;
            delete_bucket(c, account, &physical).await?;
            log(format!("bucket {physical} (data deleted)"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_emails_are_deleted_and_other_rules_stay() {
        let others = json!({ "rules": [{ "id": "Default Multipart Abort Rule", "enabled": true }] });
        let new = with_expiry(&others, 14).unwrap();
        assert_eq!((&new["rules"][0], new["rules"].as_array().unwrap().len()), (&others["rules"][0], 2));
        assert_eq!(new["rules"][1]["deleteObjectsTransition"]["condition"], json!({ "type": "Age", "maxAge": 1_209_600 }));
        assert_eq!(with_expiry(&new, 14), None);
        assert_eq!(with_expiry(&new, 7).unwrap()["rules"].as_array().unwrap().len(), 2);
        assert!(with_expiry(&Value::Null, 14).is_some());
    }
}
