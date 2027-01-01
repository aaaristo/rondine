//! S3 buckets: tags, CORS, static files, preview and deletion.

use super::leftovers::Leftovers;
use super::backup;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{check_owner, step, Change, Clients, Step};
use super::{build, err, Tags};
use rondine::{Error, Result};
use std::collections::HashMap;

/// An S3 bucket for a logical bucket, tagged.
pub async fn ensure_bucket(client: &aws_sdk_s3::Client, physical: &str, logical: &str, region: &str, tags: &Tags) -> Result<()> {
    use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};
    let exists = client.head_bucket().bucket(physical).send().await.is_ok();
    if !exists {
        let mut req = client.create_bucket().bucket(physical);
        if region != "us-east-1" {
            req = req.create_bucket_configuration(
                CreateBucketConfiguration::builder().location_constraint(BucketLocationConstraint::from(region)).build(),
            );
        }
        req.send().await.map_err(err("CreateBucket"))?;
    }
    // the call replaces all tags, so what others added is sent back
    let have = read_bucket_tags(client, physical).await?;
    let mut want = have.clone();
    want.extend(tags.pairs(logical));
    if want != have {
        write_bucket_tags(client, physical, &want).await?;
    }
    Ok(())
}

/// A bucket's tags; empty if it has none.
pub(crate) async fn read_bucket_tags(client: &aws_sdk_s3::Client, physical: &str) -> Result<HashMap<String, String>> {
    use aws_sdk_s3::error::ProvideErrorMetadata;
    match client.get_bucket_tagging().bucket(physical).send().await {
        Ok(o) => Ok(o.tag_set().iter().map(|t| (t.key().to_owned(), t.value().to_owned())).collect()),
        Err(e) if e.code() == Some("NoSuchTagSet") => Ok(HashMap::new()),
        Err(e) => Err(err("GetBucketTagging")(e)),
    }
}

/// Replaces a bucket's tags.
pub(crate) async fn write_bucket_tags(client: &aws_sdk_s3::Client, physical: &str, tags: &HashMap<String, String>) -> Result<()> {
    use aws_sdk_s3::types::{Tag as S3Tag, Tagging};
    let mut tagging = Tagging::builder();
    for (k, v) in tags {
        tagging = tagging.tag_set(build(S3Tag::builder().key(k).value(v).build())?);
    }
    client.put_bucket_tagging().bucket(physical).tagging(build(tagging.build())?).send().await.map_err(err("PutBucketTagging"))?;
    Ok(())
}

/// The CORS rule that lets `origins` use presigned URLs from a browser; empty if there are none.
pub(crate) fn wanted_cors(origins: &[String]) -> Result<Vec<aws_sdk_s3::types::CorsRule>> {
    if origins.is_empty() {
        return Ok(Vec::new());
    }
    let list = |v: &[&str]| Some(v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>());
    let rule = aws_sdk_s3::types::CorsRule::builder()
        .set_allowed_origins(Some(origins.to_vec()))
        .set_allowed_methods(list(&["GET", "HEAD", "PUT"]))
        .allowed_headers("*")
        .set_expose_headers(list(&["ETag", "Content-Range", "Content-Length", "Accept-Ranges", "Content-Disposition"]))
        .max_age_seconds(rondine::cors::PREFLIGHT_MAX_AGE_SECS as i32);
    Ok(vec![build(rule.build())?])
}

/// The bucket's CORS rules.
pub async fn bucket_cors(client: &aws_sdk_s3::Client, physical: &str) -> Result<Vec<aws_sdk_s3::types::CorsRule>> {
    use aws_sdk_s3::error::ProvideErrorMetadata;
    match client.get_bucket_cors().bucket(physical).send().await {
        Ok(o) => Ok(o.cors_rules().to_vec()),
        Err(e) if e.code() == Some("NoSuchCORSConfiguration") => Ok(Vec::new()),
        Err(e) => Err(err("GetBucketCors")(e)),
    }
}

/// Lets exactly `origins` use presigned URLs of the bucket from a browser.
pub async fn ensure_bucket_cors(client: &aws_sdk_s3::Client, physical: &str, origins: &[String]) -> Result<()> {
    let want = wanted_cors(origins)?;
    if bucket_cors(client, physical).await? == want {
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

pub(super) async fn bucket_tags(c: &Clients, name: &str) -> Result<HashMap<String, String>> {
    read_bucket_tags(&c.s3, name).await
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, steps: &mut Vec<Step>) -> Result<()> {
    for b in &m.buckets {
        let physical = n.bucket(&b.name, account, &t.region);
        if c.s3.head_bucket().bucket(&physical).send().await.is_ok() {
            check_owner("bucket", &physical, &bucket_tags(c, &physical).await?, t)?;
            let mut changes = Vec::new();
            if bucket_cors(&c.s3, &physical).await? != wanted_cors(&t.allowed_origins)? {
                changes.push("websites that may use presigned URLs");
            }
            if backup::uploads(&c.s3, &physical, true).await? {
                changes.push("delete unfinished uploads after 7 days");
            }
            let change = if changes.is_empty() { Change::Keep } else { Change::Update(changes.join(", ")) };
            steps.push(step("bucket", &b.name, &physical, change));
        } else {
            steps.push(step("bucket", &b.name, &physical, Change::Create));
        }
    }
    Ok(())
}

pub(super) async fn publish_assets(c: &Clients, t: &TargetSpec, n: &Names, account: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if let Some(a) = &t.assets {
        let physical = n.bucket(rondine::assets::BUCKET, account, &t.region);
        let buckets = HashMap::from([(crate::bindings::env_key(rondine::assets::BUCKET), physical)]);
        let store = crate::blobs::S3BlobStore::new(c.s3.clone(), std::sync::Arc::new(crate::bindings::Bindings { buckets, ..Default::default() }));
        let new = a.publish(&store).await?;
        log(format!("static files ({} files, {new} new)", a.index.len()));
    }
    Ok(())
}

pub(super) async fn delete(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, left: &Leftovers, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for physical in m.buckets.iter().map(|b| n.bucket(&b.name, account, &t.region)).chain(left.of("bucket")) {
        if c.s3.head_bucket().bucket(&physical).send().await.is_err() {
            continue;
        }
        check_owner("bucket", &physical, &bucket_tags(c, &physical).await?, t)?;
        loop {
            let page = c.s3.list_objects_v2().bucket(&physical).send().await.map_err(err("ListObjectsV2"))?;
            let keys: Vec<_> = page
                .contents()
                .iter()
                .filter_map(|o| o.key())
                .map(|k| aws_sdk_s3::types::ObjectIdentifier::builder().key(k).build())
                .collect::<std::result::Result<_, _>>()
                .map_err(|e| Error::internal(e.to_string()))?;
            if keys.is_empty() {
                break;
            }
            let delete = build(aws_sdk_s3::types::Delete::builder().set_objects(Some(keys)).build())?;
            c.s3.delete_objects().bucket(&physical).delete(delete).send().await.map_err(err("DeleteObjects"))?;
        }
        backup::empty_versions(&c.s3, &physical).await?;
        c.s3.delete_bucket().bucket(&physical).send().await.map_err(err("DeleteBucket"))?;
        log(format!("bucket {physical} (data deleted)"));
    }
    Ok(())
}
