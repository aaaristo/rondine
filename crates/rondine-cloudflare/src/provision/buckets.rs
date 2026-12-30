//! The R2 buckets.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use rondine::Result;
use serde_json::{json, Value};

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

/// The buckets' part of `plan`.
pub(super) async fn plan_buckets(c: &Clients, t: &TargetSpec, account: &str, n: &Names, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    for b in &m.buckets {
        let physical = n.bucket(&b.name);
        let change = if bucket_exists(c, account, &physical).await? { Change::Keep } else { Change::Create };
        steps.push(step("bucket", &b.name, &physical, change));
        if t.backup_days.is_some_and(|d| d > 0) && b.name != rondine::assets::BUCKET {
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
    }
    Ok(())
}

/// The buckets' part of `down` with `delete_data`.
pub(super) async fn delete_buckets(c: &Clients, account: &str, n: &Names, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for b in &m.buckets {
        let physical = n.bucket(&b.name);
        if bucket_exists(c, account, &physical).await? {
            empty_bucket(c, account, &physical).await?;
            c.api.delete(&format!("/accounts/{account}/r2/buckets/{physical}")).await?;
            log(format!("bucket {physical} (data deleted)"));
        }
    }
    Ok(())
}
