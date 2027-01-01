//! Settings of buckets that compatible servers have too.

use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::{CorsRule, Delete, LifecycleRule, ObjectIdentifier};
use aws_sdk_s3::Client;
use rondine::{Error, Result};
use std::collections::BTreeSet;

/// The lifecycle rule that removes old versions of files.
const RULE: &str = "rondine-backups";

/// The lifecycle rule that deletes the parts of uploads nobody completed.
const UPLOADS_RULE: &str = "rondine-uploads";

fn err<E: std::fmt::Debug>(what: &str) -> impl Fn(E) -> Error + '_ {
    move |e| Error::unavailable(format!("{what}: {e:?}"))
}

fn build<T, E: std::fmt::Display>(r: std::result::Result<T, E>) -> Result<T> {
    r.map_err(|e| Error::internal(e.to_string()))
}

/// Creates a bucket outside AWS.
pub async fn create(client: &Client, name: &str) -> Result<()> {
    client.create_bucket().bucket(name).send().await.map_err(err("CreateBucket"))?;
    Ok(())
}

/// Creates a bucket, or takes one that this account already has. `false`: somebody else has the name, or had it a moment ago.
pub async fn claim(client: &Client, name: &str) -> Result<bool> {
    match client.create_bucket().bucket(name).send().await {
        Ok(_) => Ok(true),
        Err(e) if e.code() == Some("BucketAlreadyOwnedByYou") => Ok(true),
        Err(e) if e.code() == Some("BucketAlreadyExists") || e.raw_response().is_some_and(|r| r.status().as_u16() == 409) => Ok(false),
        Err(e) => Err(err("CreateBucket")(e)),
    }
}

/// Whether there is a bucket that the client may read.
pub async fn exists(client: &Client, name: &str) -> Result<bool> {
    match client.list_objects_v2().bucket(name).max_keys(1).send().await {
        Ok(_) => Ok(true),
        Err(e) if e.code() == Some("NoSuchBucket") => Ok(false),
        Err(e) => Err(err("ListObjectsV2")(e)),
    }
}

/// Fails if one of them is left: whoever deletes page after page would get the same one forever.
async fn delete_objects(client: &Client, name: &str, keys: Vec<ObjectIdentifier>) -> Result<()> {
    let delete = build(Delete::builder().set_objects(Some(keys)).quiet(true).build())?;
    let done = client.delete_objects().bucket(name).delete(delete).send().await.map_err(err("DeleteObjects"))?;
    match done.errors().first() {
        None => Ok(()),
        Some(e) => Err(Error::unavailable(format!(
            "DeleteObjects: {} files of `{name}` can't be deleted, the first one is `{}`: {} {}",
            done.errors().len(),
            e.key().unwrap_or_default(),
            e.code().unwrap_or_default(),
            e.message().unwrap_or_default()
        ))),
    }
}

/// Deletes a bucket with everything in it, also what was deleted and kept.
pub async fn delete(client: &Client, name: &str) -> Result<()> {
    loop {
        let page = client.list_objects_v2().bucket(name).send().await.map_err(err("ListObjectsV2"))?;
        let keys = page.contents().iter().filter_map(|o| o.key()).map(|k| build(ObjectIdentifier::builder().key(k).build()));
        let keys: Vec<_> = keys.collect::<Result<_>>()?;
        if keys.is_empty() {
            break;
        }
        delete_objects(client, name, keys).await?;
    }
    empty_versions(client, name).await?;
    client.delete_bucket().bucket(name).send().await.map_err(err("DeleteBucket"))?;
    Ok(())
}

/// The contents of all versions of a file.
pub(crate) async fn versions(client: &Client, name: &str, key: &str) -> Result<Vec<String>> {
    let page = client.list_object_versions().bucket(name).prefix(key).send().await.map_err(err("ListObjectVersions"))?;
    let mut out = Vec::new();
    for v in page.versions() {
        let got = client.get_object().bucket(name).key(key).set_version_id(v.version_id().map(str::to_owned)).send().await.map_err(err("GetObject"))?;
        let bytes = got.body.collect().await.map_err(err("GetObject"))?.into_bytes();
        out.push(String::from_utf8_lossy(&bytes).into_owned());
    }
    Ok(out)
}

/// The CORS rule that lets `origins` use presigned URLs from a browser; empty if there are none.
pub fn wanted_cors(origins: &[String]) -> Result<Vec<CorsRule>> {
    if origins.is_empty() {
        return Ok(Vec::new());
    }
    let list = |v: &[&str]| Some(v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>());
    let rule = CorsRule::builder()
        .set_allowed_origins(Some(origins.to_vec()))
        .set_allowed_methods(list(&["GET", "HEAD", "PUT"]))
        .allowed_headers("*")
        .set_expose_headers(list(&["ETag", "Content-Range", "Content-Length", "Accept-Ranges", "Content-Disposition"]))
        .max_age_seconds(rondine::cors::PREFLIGHT_MAX_AGE_SECS as i32);
    Ok(vec![build(rule.build())?])
}

/// The bucket's CORS rules.
pub async fn cors(client: &Client, physical: &str) -> Result<Vec<CorsRule>> {
    match client.get_bucket_cors().bucket(physical).send().await {
        Ok(o) => Ok(o.cors_rules().to_vec()),
        Err(e) if e.code() == Some("NoSuchCORSConfiguration") => Ok(Vec::new()),
        Err(e) => Err(err("GetBucketCors")(e)),
    }
}

/// Lets exactly `origins` use presigned URLs of the bucket from a browser.
pub async fn ensure_cors(client: &Client, physical: &str, origins: &[String]) -> Result<()> {
    let want = wanted_cors(origins)?;
    if cors(client, physical).await? == want {
        return Ok(());
    }
    if want.is_empty() {
        client.delete_bucket_cors().bucket(physical).send().await.map_err(err("DeleteBucketCors"))?;
    } else {
        let cors = build(aws_sdk_s3::types::CorsConfiguration::builder().set_cors_rules(Some(want)).build())?;
        client.put_bucket_cors().bucket(physical).cors_configuration(cors).send().await.map_err(err("PutBucketCors"))?;
    }
    Ok(())
}

/// The bucket's lifecycle rules. Someone else's have to be kept: a PUT replaces all of them.
async fn lifecycle(s3: &Client, name: &str) -> Result<Vec<LifecycleRule>> {
    match s3.get_bucket_lifecycle_configuration().bucket(name).send().await {
        Ok(o) => Ok(o.rules().to_vec()),
        Err(e) if e.as_service_error().is_some_and(|s| s.meta().code() == Some("NoSuchLifecycleConfiguration")) => Ok(Vec::new()),
        Err(e) => Err(err("GetBucketLifecycleConfiguration")(e)),
    }
}

async fn set_lifecycle(s3: &Client, name: &str, rules: Vec<LifecycleRule>) -> Result<()> {
    let config = build(aws_sdk_s3::types::BucketLifecycleConfiguration::builder().set_rules(Some(rules)).build())?;
    s3.put_bucket_lifecycle_configuration().bucket(name).lifecycle_configuration(config).send().await.map_err(err("PutBucketLifecycleConfiguration"))?;
    Ok(())
}

/// Lets S3 delete the parts of uploads that nobody completed; with `dry`, only says whether something would change.
pub async fn ensure_uploads_expire(s3: &Client, name: &str, dry: bool) -> Result<bool> {
    use aws_sdk_s3::types::{AbortIncompleteMultipartUpload, ExpirationStatus, LifecycleRuleFilter};
    let mut rules = lifecycle(s3, name).await?;
    if rules.iter().any(|r| r.id() == Some(UPLOADS_RULE)) {
        return Ok(false);
    }
    if !dry {
        let days = (rondine::limits::UPLOAD_TTL.as_secs() / 86_400) as i32;
        rules.push(build(
            LifecycleRule::builder()
                .id(UPLOADS_RULE)
                .status(ExpirationStatus::Enabled)
                .filter(LifecycleRuleFilter::builder().prefix("").build())
                .abort_incomplete_multipart_upload(AbortIncompleteMultipartUpload::builder().days_after_initiation(days).build())
                .build(),
        )?);
        set_lifecycle(s3, name, rules).await?;
    }
    Ok(true)
}

/// Keeps old versions of a bucket's files for `days`; the same for `dry`.
pub async fn ensure_backups(s3: &Client, name: &str, days: u32, dry: bool) -> Result<bool> {
    use aws_sdk_s3::types::{
        BucketVersioningStatus, ExpirationStatus, LifecycleRuleFilter, NoncurrentVersionExpiration, VersioningConfiguration,
    };
    let status = s3.get_bucket_versioning().bucket(name).send().await.map_err(err("GetBucketVersioning"))?.status().cloned();
    let on = status == Some(BucketVersioningStatus::Enabled);
    let mut rules = lifecycle(s3, name).await?;
    let kept = rules.iter().find(|r| r.id() == Some(RULE)).and_then(|r| r.noncurrent_version_expiration()).and_then(|x| x.noncurrent_days());
    // with backups off, versions already kept still expire after their old period
    if (days > 0) == on && (days == 0 || kept == Some(days as i32)) {
        return Ok(false);
    }
    if dry {
        return Ok(true);
    }
    if days > 0 {
        rules.retain(|r| r.id() != Some(RULE));
        rules.push(build(
            LifecycleRule::builder()
                .id(RULE)
                .status(ExpirationStatus::Enabled)
                .filter(LifecycleRuleFilter::builder().prefix("").build())
                .noncurrent_version_expiration(NoncurrentVersionExpiration::builder().noncurrent_days(days as i32).build())
                .build(),
        )?);
        set_lifecycle(s3, name, rules).await?;
    }
    let status = if days > 0 { BucketVersioningStatus::Enabled } else { BucketVersioningStatus::Suspended };
    let config = VersioningConfiguration::builder().status(status).build();
    s3.put_bucket_versioning().bucket(name).versioning_configuration(config).send().await.map_err(err("PutBucketVersioning"))?;
    Ok(true)
}

/// Deletes every version of every file, which `DeleteBucket` requires.
pub async fn empty_versions(s3: &Client, name: &str) -> Result<()> {
    let mut seen = BTreeSet::new();
    loop {
        let page = match s3.list_object_versions().bucket(name).send().await {
            Ok(page) => page,
            // a server that keeps no versions
            Err(e) if e.code() == Some("NotImplemented") || e.raw_response().is_some_and(|r| matches!(r.status().as_u16(), 405 | 501)) => return Ok(()),
            Err(e) => return Err(err("ListObjectVersions")(e)),
        };
        let versions = page.versions().iter().map(|v| (v.key(), v.version_id()));
        let markers = page.delete_markers().iter().map(|v| (v.key(), v.version_id()));
        let mut ids = Vec::new();
        let mut new = false;
        for (key, version) in versions.chain(markers) {
            let Some(key) = key else { continue };
            new |= seen.insert((key.to_owned(), version.map(str::to_owned)));
            ids.push(build(ObjectIdentifier::builder().key(key).set_version_id(version.map(str::to_owned)).build())?);
        }
        if ids.is_empty() {
            return Ok(());
        }
        if !new {
            return Err(Error::unavailable(format!("bucket `{name}` keeps files that cannot be deleted")));
        }
        for part in ids.chunks(1000) {
            delete_objects(s3, name, part.to_vec()).await?;
        }
    }
}
