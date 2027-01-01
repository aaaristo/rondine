//! DynamoDB tables: creating, previewing and deleting them.

use super::leftovers::Leftovers;
use super::backup::{self, Protection};
use super::spec::{ManifestSpec, Names, TableSpec, TargetSpec};
use super::target::{check_owner, ignore_missing, step, Change, Clients, Step};
use super::{restore, build, err, Tags};
use crate::attr::{gsi_name, idx_pk, idx_sk, EXP, PK, SK};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, GlobalSecondaryIndex, GlobalSecondaryIndexUpdate, CreateGlobalSecondaryIndexAction,
    KeySchemaElement, KeyType, Projection, ProjectionType, ScalarAttributeType, StreamSpecification, StreamViewType, Tag,
    TableStatus, TimeToLiveSpecification,
};
use rondine::{Error, Result};
use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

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

pub(super) async fn wait_active(client: &aws_sdk_dynamodb::Client, table: &str) -> Result<()> {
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

pub(super) fn table_arn(region: &str, account: &str, name: &str) -> String {
    format!("arn:aws:dynamodb:{region}:{account}:table/{name}")
}

pub(super) async fn table_tags(c: &Clients, arn: &str) -> Result<HashMap<String, String>> {
    let out = c.ddb.list_tags_of_resource().resource_arn(arn).send().await.map_err(err("ListTagsOfResource"))?;
    Ok(out.tags().iter().map(|t| (t.key().to_owned(), t.value().to_owned())).collect())
}

pub(super) async fn stream_arn(c: &Clients, table: &str) -> Result<Option<String>> {
    match c.ddb.describe_table().table_name(table).send().await {
        Ok(d) => Ok(d.table().and_then(|t| t.latest_stream_arn()).map(str::to_owned)),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(None),
        Err(e) => Err(err("DescribeTable")(e)),
    }
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, steps: &mut Vec<Step>) -> Result<()> {
    for tb in &m.tables {
        let physical = n.table(&tb.name);
        match c.ddb.describe_table().table_name(&physical).send().await {
            Ok(d) => {
                let desc = d.table().ok_or_else(|| Error::internal("DescribeTable returned no table"))?;
                check_owner("table", &physical, &table_tags(c, desc.table_arn().unwrap_or_default()).await?, t)?;
                let have: BTreeSet<&str> = desc.global_secondary_indexes().iter().filter_map(|g| g.index_name()).collect();
                let missing: Vec<&str> =
                    tb.indexes.iter().filter(|ix| !have.contains(gsi_name(&ix.name).as_str())).map(|ix| ix.name.as_str()).collect();
                let change =
                    if missing.is_empty() { Change::Keep } else { Change::Update(format!("add index {}", missing.join(", "))) };
                steps.push(step("table", &tb.name, &physical, change));
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => {
                steps.push(step("table", &tb.name, &physical, Change::Create))
            }
            Err(e) => return Err(err("DescribeTable")(e)),
        }
    }
    Ok(())
}

/// The tables that aren't in use: the original ones or a copy.
pub(super) async fn plan_orphans(c: &Clients, m: &ManifestSpec, n: &Names, steps: &mut Vec<Step>) -> Result<()> {
    let declared_tables: BTreeSet<String> = m.tables.iter().map(|tb| n.table(&tb.name)).collect();
    let mut start = None;
    loop {
        let page = c.ddb.list_tables().set_exclusive_start_table_name(start).send().await.map_err(err("ListTables"))?;
        for name in page.table_names() {
            if name.starts_with(&n.copies()) && !declared_tables.contains(name) {
                steps.push(step("table", "not in use", name, Change::Orphan));
            }
        }
        match page.last_evaluated_table_name {
            Some(s) => start = Some(s),
            None => break,
        }
    }
    Ok(())
}

pub(super) async fn delete(c: &Clients, t: &TargetSpec, m: &ManifestSpec, left: &Leftovers, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    // the original tables, those no longer declared, and every restored copy
    let original = Names::new(&TargetSpec { data: None, ..t.clone() });
    let copies: Vec<(String, bool)> = restore::copy_tables(c, t).await?.into_iter().map(|(_, name, _)| (name, true)).collect();
    let left = left.of("table").into_iter().map(|name| (name, true));
    for (physical, unused) in m.tables.iter().map(|tb| (original.table(&tb.name), false)).chain(left).chain(copies) {
        if let Ok(d) = c.ddb.describe_table().table_name(&physical).send().await {
            let arn = d.table().and_then(|t| t.table_arn()).unwrap_or_default().to_owned();
            check_owner("table", &physical, &table_tags(c, &arn).await?, t)?;
            if unused {
                // `up` only takes the protection off the tables in use
                backup::table(&c.ddb, &physical, Protection { days: None, lock: Some(false) }, false).await?;
            }
            ignore_missing(
                c.ddb.delete_table().table_name(&physical).send().await,
                |e| e.is_resource_not_found_exception(),
                "DeleteTable",
            )?;
            log(format!("table {physical} (data deleted)"));
        }
    }
    Ok(())
}
