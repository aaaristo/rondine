//! Idempotent "ensure" steps the reconciler is built from. Each creates the resource if it
//! is missing and fixes what it can if it exists; it never deletes data. Every resource gets
//! the rondine ownership tags, which (with deterministic names) are the deployment state.

/// The function timeout: streaming responses and schedules run up to the portable 14 minutes.
pub const FUNCTION_TIMEOUT_SECS: i32 = 900;
/// Queue visibility timeout; Lambda requires at least the function timeout.
pub const QUEUE_VISIBILITY_SECS: i32 = 960;

use crate::attr::{gsi_name, idx_pk, idx_sk, EXP, PK, SK};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, GlobalSecondaryIndex, GlobalSecondaryIndexUpdate, CreateGlobalSecondaryIndexAction,
    KeySchemaElement, KeyType, Projection, ProjectionType, ScalarAttributeType, StreamSpecification, StreamViewType, Tag,
    TableStatus, TimeToLiveSpecification,
};
use rondine::{Error, Result};
use std::collections::HashMap;
use std::time::Duration;

mod cron;
mod backup;
mod logs;
mod metrics;
mod restore;
mod spec;
mod target;

pub use cron::to_aws_cron;
pub use logs::{ensure_retention, logs, retention};
pub use metrics::metrics;
pub use restore::{check_data, data_in_use, restore};
pub use spec::{ManifestSpec, Names, TableSpec, TargetSpec};
pub use target::{apply, data_locked, down, operate, plan, secret_set, secret_status, secret_value, status, Artifact, Change, Clients, Outputs, Plan, SecretStatus, Status, Step};

/// Ownership tags: `rondine:app`, `rondine:env`, `rondine:target`, `rondine:resource`.
#[derive(Debug, Clone)]
pub struct Tags {
    pub app: String,
    pub env: String,
    pub target: String,
}

impl Tags {
    pub(crate) fn pairs(&self, resource: &str) -> Vec<(String, String)> {
        vec![
            ("rondine:app".into(), self.app.clone()),
            ("rondine:env".into(), self.env.clone()),
            ("rondine:target".into(), self.target.clone()),
            ("rondine:resource".into(), resource.to_owned()),
        ]
    }
}

pub(crate) fn err<E: std::fmt::Debug>(what: &str) -> impl Fn(E) -> Error + '_ {
    move |e| Error::unavailable(format!("{what}: {e:?}"))
}

pub(crate) fn build<T, E: std::fmt::Display>(r: std::result::Result<T, E>) -> Result<T> {
    r.map_err(|e| Error::internal(e.to_string()))
}

fn key(name: &str, kind: KeyType) -> Result<KeySchemaElement> {
    build(KeySchemaElement::builder().attribute_name(name).key_type(kind).build())
}

fn string_attr(name: &str) -> Result<AttributeDefinition> {
    build(AttributeDefinition::builder().attribute_name(name).attribute_type(ScalarAttributeType::S).build())
}

fn gsi(index: &str) -> Result<GlobalSecondaryIndex> {
    build(
        GlobalSecondaryIndex::builder()
            .index_name(gsi_name(index))
            .key_schema(key(&idx_pk(index), KeyType::Hash)?)
            .key_schema(key(&idx_sk(index), KeyType::Range)?)
            .projection(Projection::builder().projection_type(ProjectionType::All).build())
            .build(),
    )
}

async fn wait_active(client: &aws_sdk_dynamodb::Client, table: &str) -> Result<()> {
    for _ in 0..120 {
        let d = client.describe_table().table_name(table).send().await.map_err(err("DescribeTable"))?;
        let t = d.table();
        let gsis_ready = t
            .map(|t| t.global_secondary_indexes().iter().all(|g| g.index_status().is_none_or(|s| s.as_str() == "ACTIVE")))
            .unwrap_or(false);
        if t.and_then(|t| t.table_status()) == Some(&TableStatus::Active) && gsis_ready {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(Error::unavailable(format!("table {table} did not become active")))
}

/// A DynamoDB table for a logical table: on-demand, stream with new images, TTL on `_rn_exp`,
/// one GSI per declared index. Missing indexes are added to an existing table.
pub async fn ensure_table(client: &aws_sdk_dynamodb::Client, physical: &str, desc: &TableSpec, tags: &Tags) -> Result<()> {
    let existing = match client.describe_table().table_name(physical).send().await {
        Ok(d) => d.table,
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => None,
        Err(e) => return Err(err("DescribeTable")(e)),
    };
    match existing {
        None => {
            let mut req = client
                .create_table()
                .table_name(physical)
                .billing_mode(BillingMode::PayPerRequest)
                .attribute_definitions(string_attr(PK)?)
                .attribute_definitions(string_attr(SK)?)
                .key_schema(key(PK, KeyType::Hash)?)
                .key_schema(key(SK, KeyType::Range)?)
                .stream_specification(build(
                    StreamSpecification::builder().stream_enabled(true).stream_view_type(StreamViewType::NewImage).build(),
                )?);
            for ix in &desc.indexes {
                req = req
                    .attribute_definitions(string_attr(&idx_pk(&ix.name))?)
                    .attribute_definitions(string_attr(&idx_sk(&ix.name))?)
                    .global_secondary_indexes(gsi(&ix.name)?);
            }
            for (k, v) in tags.pairs(&desc.name) {
                req = req.tags(build(Tag::builder().key(k).value(v).build())?);
            }
            match req.send().await {
                Ok(_) => {}
                // created concurrently, or by an earlier attempt whose response was lost: fine
                Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_in_use_exception()) => {}
                Err(e) => return Err(err("CreateTable")(e)),
            }
            wait_active(client, physical).await?;
        }
        Some(t) => {
            // a restored table has no stream
            if !t.stream_specification().is_some_and(|s| s.stream_enabled()) {
                let stream = build(StreamSpecification::builder().stream_enabled(true).stream_view_type(StreamViewType::NewImage).build())?;
                client.update_table().table_name(physical).stream_specification(stream).send().await.map_err(err("UpdateTable"))?;
                wait_active(client, physical).await?;
            }
            let have: Vec<String> = t.global_secondary_indexes().iter().filter_map(|g| g.index_name().map(str::to_owned)).collect();
            for ix in desc.indexes.iter().filter(|ix| !have.contains(&gsi_name(&ix.name))) {
                // DynamoDB adds one GSI per update
                let g = gsi(&ix.name)?;
                let action = build(
                    CreateGlobalSecondaryIndexAction::builder()
                        .index_name(g.index_name())
                        .set_key_schema(Some(g.key_schema().to_vec()))
                        .set_projection(g.projection().cloned())
                        .build(),
                )?;
                client
                    .update_table()
                    .table_name(physical)
                    .attribute_definitions(string_attr(&idx_pk(&ix.name))?)
                    .attribute_definitions(string_attr(&idx_sk(&ix.name))?)
                    .global_secondary_index_updates(GlobalSecondaryIndexUpdate::builder().create(action).build())
                    .send()
                    .await
                    .map_err(err("UpdateTable"))?;
                wait_active(client, physical).await?;
            }
        }
    }
    let ttl = client.describe_time_to_live().table_name(physical).send().await.map_err(err("DescribeTimeToLive"))?;
    let enabled = ttl.time_to_live_description().and_then(|d| d.attribute_name()) == Some(EXP);
    if !enabled {
        client
            .update_time_to_live()
            .table_name(physical)
            .time_to_live_specification(build(TimeToLiveSpecification::builder().enabled(true).attribute_name(EXP).build())?)
            .send()
            .await
            .map_err(err("UpdateTimeToLive"))?;
    }
    Ok(())
}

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

/// An SQS queue plus its dead-letter queue (`<name>-dlq`), redriving after `max_attempts`.
/// Returns the queue URL.
pub async fn ensure_queue(client: &aws_sdk_sqs::Client, physical: &str, logical: &str, max_attempts: u32, tags: &Tags) -> Result<String> {
    use aws_sdk_sqs::types::QueueAttributeName;
    let dlq_name = format!("{physical}-dlq");
    let mut dlq = client.create_queue().queue_name(&dlq_name);
    for (k, v) in tags.pairs(&format!("{logical}-dlq")) {
        dlq = dlq.tags(k, v);
    }
    let dlq_url = dlq.send().await.map_err(err("CreateQueue"))?.queue_url.unwrap_or_default();
    let dlq_arn = client
        .get_queue_attributes()
        .queue_url(&dlq_url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .map_err(err("GetQueueAttributes"))?
        .attributes
        .and_then(|a| a.get(&QueueAttributeName::QueueArn).cloned())
        .ok_or_else(|| Error::unavailable("dead-letter queue has no ARN"))?;
    let redrive = serde_json::json!({ "deadLetterTargetArn": dlq_arn, "maxReceiveCount": max_attempts }).to_string();
    let mut q = client
        .create_queue()
        .queue_name(physical)
        .attributes(QueueAttributeName::RedrivePolicy, redrive.clone())
        // at least the function timeout (Lambda requires it); failed messages are made visible
        // again sooner by the runtime, so retries don't wait this long
        .attributes(QueueAttributeName::VisibilityTimeout, QUEUE_VISIBILITY_SECS.to_string());
    for (k, v) in tags.pairs(logical) {
        q = q.tags(k, v);
    }
    let url = match q.send().await {
        Ok(o) => o.queue_url.unwrap_or_default(),
        // exists with different attributes: look it up and update them
        Err(_) => {
            let url = client.get_queue_url().queue_name(physical).send().await.map_err(err("GetQueueUrl"))?.queue_url.unwrap_or_default();
            client
                .set_queue_attributes()
                .queue_url(&url)
                .attributes(QueueAttributeName::RedrivePolicy, redrive)
                .attributes(QueueAttributeName::VisibilityTimeout, QUEUE_VISIBILITY_SECS.to_string())
                .send()
                .await
                .map_err(err("SetQueueAttributes"))?;
            url
        }
    };
    Ok(url)
}
