//! Cloud Storage: buckets, their settings, and the static files in one of them.

use super::leftovers::Leftovers;
use super::spec::{ManifestSpec, TargetSpec};
use super::target::{get_opt, step, Change, Clients, Step, Target};
use super::{api_err, check_owner, delete, ensure_bucket, labels_of, list_all, Labels};
use crate::rest::enc;
use reqwest::Method;
use rondine::cors::PREFLIGHT_MAX_AGE_SECS;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::HashMap;

/// How many seconds a bucket keeps deleted and overwritten files, if that is too short.
fn longer_soft_delete(t: &TargetSpec, bucket: &Value) -> Option<u64> {
    let want = t.backup_days.filter(|d| *d > 0)? as u64 * 86_400;
    let have = &bucket["softDeletePolicy"]["retentionDurationSeconds"];
    let have = have.as_u64().or_else(|| have.as_str().and_then(|s| s.parse().ok())).unwrap_or(0);
    (have < want).then_some(want)
}

/// Uploading static files needs no presigned URLs.
struct NoSigner;

#[async_trait::async_trait]
impl crate::sign::Signer for NoSigner {
    async fn email(&self) -> Result<String> {
        Err(Error::internal("no signer while deploying"))
    }
    async fn sign(&self, _: &[u8]) -> Result<Vec<u8>> {
        Err(Error::internal("no signer while deploying"))
    }
}

/// The bucket CORS rule that lets the allowed websites use presigned URLs; empty if there are none.
/// `responseHeader` is both what a preflight allows and what scripts may read.
fn wanted_cors(t: &TargetSpec) -> Value {
    if t.allowed_origins.is_empty() {
        return json!([]);
    }
    json!([{
        "origin": t.allowed_origins,
        "method": ["GET", "HEAD", "PUT"],
        "responseHeader": ["Content-Type", "Content-Length", "Content-Range", "Content-Disposition", "Accept-Ranges", "ETag", "Range"],
        "maxAgeSeconds": PREFLIGHT_MAX_AGE_SECS,
    }])
}

/// The bucket's lifecycle with a rule that deletes the parts of uploads nobody completed, unless it has one.
fn lifecycle_for_uploads(bucket: &Value) -> Option<Value> {
    const ACTION: &str = "AbortIncompleteMultipartUpload";
    let mut rules = bucket["lifecycle"]["rule"].as_array().cloned().unwrap_or_default();
    if rules.iter().any(|r| r["action"]["type"] == ACTION) {
        return None;
    }
    rules.push(json!({ "action": { "type": ACTION }, "condition": { "age": rondine::limits::UPLOAD_TTL.as_secs() / 86_400 } }));
    Some(json!({ "rule": rules }))
}

/// The bucket's lifecycle with a rule that deletes every file after some days, unless it has one.
fn lifecycle_for_emails(bucket: &Value) -> Option<Value> {
    let ours = json!({ "action": { "type": "Delete" }, "condition": { "age": rondine::mailbox::KEEP_DAYS } });
    let mut rules = bucket["lifecycle"]["rule"].as_array().cloned().unwrap_or_default();
    if rules.contains(&ours) {
        return None;
    }
    rules.push(ours);
    Some(json!({ "rule": rules }))
}

fn cors_of(bucket: &Value) -> Value {
    bucket.get("cors").cloned().unwrap_or_else(|| json!([]))
}

pub(super) async fn plan_buckets(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    for b in &m.buckets {
        let physical = x.bucket(&b.name);
        match get_opt(c, &format!("{}/storage/v1/b/{physical}", c.apis.storage), "get bucket").await? {
            Some(v) => {
                check_owner("bucket", &physical, &labels_of(&v), t)?;
                let mut changes = Vec::new();
                if cors_of(&v) != wanted_cors(t) {
                    changes.push("websites that may use presigned URLs");
                }
                if lifecycle_for_uploads(&v).is_some() {
                    changes.push("delete unfinished uploads after 7 days");
                }
                let change = if changes.is_empty() { Change::Keep } else { Change::Update(changes.join(", ")) };
                steps.push(step("bucket", &b.name, &physical, change));
            }
            None => steps.push(step("bucket", &b.name, &physical, Change::Create)),
        }
    }
    Ok(())
}

pub(super) async fn apply_buckets(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    let labels = Labels::of(t);
    for b in &m.buckets {
        let physical = x.bucket(&b.name);
        if let Some(v) = get_opt(c, &format!("{}/storage/v1/b/{physical}", c.apis.storage), "get bucket").await? {
            check_owner("bucket", &physical, &labels_of(&v), t)?;
        }
        ensure_bucket(&c.rest, &c.apis.storage, &x.project, &physical, &b.name, &t.region, &labels).await?;
        let url = format!("{}/storage/v1/b/{physical}", c.apis.storage);
        let mut bucket = get_opt(c, &url, "get bucket").await?.unwrap_or(Value::Null);
        let emails = b.name == rondine::mailbox::BUCKET;
        if let Some(seconds) = longer_soft_delete(t, &bucket).filter(|_| !emails) {
            let body = json!({ "softDeletePolicy": { "retentionDurationSeconds": seconds.to_string() } });
            c.rest.json(Method::PATCH, &url, Some(&body)).await.map_err(api_err("keep deleted files"))?;
        }
        let before = bucket["lifecycle"].clone();
        if let Some(lifecycle) = lifecycle_for_uploads(&bucket) {
            bucket["lifecycle"] = lifecycle;
        }
        if let Some(lifecycle) = emails.then(|| lifecycle_for_emails(&bucket)).flatten() {
            bucket["lifecycle"] = lifecycle;
        }
        if bucket["lifecycle"] != before {
            c.rest.json(Method::PATCH, &url, Some(&json!({ "lifecycle": bucket["lifecycle"] }))).await.map_err(api_err("set bucket lifecycle"))?;
        }
        let have = cors_of(&bucket);
        let want = wanted_cors(t);
        if have != want {
            c.rest.json(reqwest::Method::PATCH, &url, Some(&json!({ "cors": want }))).await.map_err(api_err("set bucket CORS"))?;
        }
        log(format!("bucket {physical}"));
    }
    Ok(())
}

pub(super) async fn publish_assets(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    if let Some(a) = &t.assets {
        let bindings = crate::bindings::Bindings {
            buckets: HashMap::from([(crate::bindings::env_key(rondine::assets::BUCKET), x.bucket(rondine::assets::BUCKET))]),
            endpoints: crate::bindings::Endpoints { storage: c.apis.storage.clone(), ..Default::default() },
            ..Default::default()
        };
        let store = crate::blobs::GcsBlobs::new(c.rest.clone(), std::sync::Arc::new(bindings), std::sync::Arc::new(NoSigner));
        let new = a.publish(&store).await?;
        log(format!("static files ({} files, {new} new)", a.index.len()));
    }
    Ok(())
}

pub(super) async fn delete_buckets(c: &Clients, x: &Target<'_>, m: &ManifestSpec, left: &Leftovers, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    for physical in m.buckets.iter().map(|b| x.bucket(&b.name)).chain(left.of("bucket")) {
        let url = format!("{}/storage/v1/b/{physical}", c.apis.storage);
        let Some(v) = get_opt(c, &url, "get bucket").await? else { continue };
        check_owner("bucket", &physical, &labels_of(&v), t)?;
        let objects = list_all(&c.rest, &format!("{url}/o?versions=true"), "items").await.map_err(api_err("list objects"))?;
        for o in &objects {
            let mut ourl = format!("{url}/o/{}", enc(o["name"].as_str().unwrap_or_default()));
            if let Some(g) = o["generation"].as_str() {
                ourl.push_str(&format!("?generation={g}"));
            }
            delete(&c.rest, &ourl, "delete object").await?;
        }
        delete(&c.rest, &url, "delete bucket").await?;
        log(format!("bucket {physical} (data deleted)"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::spec::test_target;
    use super::*;

    #[test]
    fn buckets_allow_the_listed_websites() {
        let mut t = test_target("orders", "prod", "gcp-eu");
        assert_eq!(cors_of(&json!({ "name": "b" })), wanted_cors(&t), "nothing to do without allowed websites");
        t.allowed_origins = vec!["https://app.acme.com".into()];
        assert_eq!(wanted_cors(&t)[0]["origin"], json!(["https://app.acme.com"]));
        assert_ne!(cors_of(&json!({ "name": "b" })), wanted_cors(&t));
    }

    #[test]
    fn unfinished_uploads_expire() {
        let theirs = json!({ "action": { "type": "Delete" }, "condition": { "age": 90 } });
        let first = lifecycle_for_uploads(&json!({ "lifecycle": { "rule": [theirs] } })).unwrap();
        assert_eq!(first["rule"], json!([theirs, { "action": { "type": "AbortIncompleteMultipartUpload" }, "condition": { "age": 7 } }]));
        assert_eq!(lifecycle_for_uploads(&json!({ "lifecycle": first })), None);
        assert!(lifecycle_for_uploads(&json!({})).is_some());
    }

    #[test]
    fn stored_emails_expire() {
        let first = lifecycle_for_emails(&json!({ "lifecycle": lifecycle_for_uploads(&json!({})).unwrap() })).unwrap();
        assert_eq!((first["rule"].as_array().unwrap().len(), &first["rule"][1]), (2, &json!({ "action": { "type": "Delete" }, "condition": { "age": 14 } })));
        assert_eq!(lifecycle_for_emails(&json!({ "lifecycle": first })), None);
    }
}
