//! S3 buckets: tags, CORS, static files, preview and deletion.

use super::leftovers::Leftovers;
use super::backup;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{check_owner, step, Change, Clients, Step};
use super::{build, err, Tags};
use rondine::Result;
use rondine_s3::buckets::wanted_cors;
pub use rondine_s3::buckets::{cors as bucket_cors, ensure_cors as ensure_bucket_cors};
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
        let store = rondine_s3::S3BlobStore::new(c.s3.clone(), std::sync::Arc::new(crate::bindings::Bindings { buckets, ..Default::default() }));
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
        rondine_s3::buckets::delete(&c.s3, &physical).await?;
        log(format!("bucket {physical} (data deleted)"));
    }
    Ok(())
}
