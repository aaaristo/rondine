//! Documents: the Cosmos DB account, its database, a container per table, and backups.

use super::resources::{ensure_owned, names_of, tags, Ids, API_COSMOS};
use super::spec::{ManifestSpec, Names, TargetSpec, LEASE_CONTAINER};
use super::target::{step, Change, Clients, Step};
use rondine::Result;
use serde_json::{json, Value};

pub(super) fn cosmos_endpoint(n: &Names) -> String {
    format!("https://{}.documents.azure.com:443/", n.cosmos_account())
}

/// Point-in-time backups of the documents. An account never goes back from continuous backups.
fn backup_policy(days: u32) -> Value {
    json!({ "type": "Continuous", "continuousModeProperties": { "tier": if days > 7 { "Continuous30Days" } else { "Continuous7Days" } } })
}

pub(super) fn has_backups(cosmos: &Value, days: Option<u32>) -> bool {
    let Some(days) = days.filter(|d| *d > 0) else { return true };
    let (have, want) = (&cosmos["properties"]["backupPolicy"], backup_policy(days));
    have["type"] == want["type"] && have["continuousModeProperties"]["tier"] == want["continuousModeProperties"]["tier"]
}

pub(super) fn cosmos_body(t: &TargetSpec) -> Value {
    let mut body = json!({
        "location": t.region,
        "kind": "GlobalDocumentDB",
        "tags": tags(t, "documents"),
        "properties": {
            "databaseAccountOfferType": "Standard",
            "locations": [{ "locationName": t.region, "failoverPriority": 0, "isZoneRedundant": false }],
            "capabilities": [{ "name": "EnableServerless" }],
            // reads see every acknowledged write, like DynamoDB consistent reads; the REST
            // client keeps no session tokens, so weaker levels could read stale versions
            "consistencyPolicy": { "defaultConsistencyLevel": "Strong" },
            "disableLocalAuth": true,
            "minimalTlsVersion": "Tls12"
        }
    });
    if let Some(days) = t.backup_days.filter(|d| *d > 0) {
        body["properties"]["backupPolicy"] = backup_policy(days);
    }
    body
}

pub(super) fn container_body(id: &str, pk_path: &str) -> Value {
    json!({ "properties": { "resource": {
        "id": id,
        "partitionKey": { "paths": [pk_path], "kind": "Hash", "version": 2 },
        "defaultTtl": -1
    }}})
}

pub(super) async fn plan_backups(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, have_cosmos: bool, steps: &mut Vec<Step>) -> Result<()> {
    if t.backup_days.is_some_and(|d| d > 0) {
        let account = if have_cosmos { c.arm.get(&ids.cosmos(n), API_COSMOS).await?.unwrap_or(Value::Null) } else { Value::Null };
        let change = if !have_cosmos {
            Change::Create
        } else if has_backups(&account, t.backup_days) {
            Change::Keep
        } else {
            Change::Update("continuous backups; this can't be undone".into())
        };
        steps.push(step("backups", "documents", &n.cosmos_account(), change));
    }
    Ok(())
}

pub(super) async fn plan(c: &Clients, m: &ManifestSpec, ids: &Ids, n: &Names, have_cosmos: bool, steps: &mut Vec<Step>) -> Result<()> {
    // data
    let db = n.database(&m.app);
    let containers = if have_cosmos {
        c.arm.list(&format!("{}/sqlDatabases/{db}/containers", ids.cosmos(n)), API_COSMOS).await?
    } else {
        Vec::new()
    };
    let have_containers = names_of(&containers);
    for tb in &m.tables {
        let physical = n.container(&tb.name);
        let change = if have_containers.contains(&physical) { Change::Keep } else { Change::Create };
        steps.push(step("table", &tb.name, &format!("{db}/{physical}"), change));
    }
    let lease = if have_containers.contains(LEASE_CONTAINER) { Change::Keep } else { Change::Create };
    steps.push(step("table", "change feed leases", &format!("{db}/{LEASE_CONTAINER}"), lease));
    for name in &have_containers {
        if name != LEASE_CONTAINER && !m.tables.iter().any(|tb| &n.container(&tb.name) == name) {
            steps.push(step("table", "no longer declared", &format!("{db}/{name}"), Change::Orphan));
        }
    }
    Ok(())
}

pub(super) async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, ids: &Ids, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    // documents
    let cosmos = ids.cosmos(n);
    ensure_owned(c, t, "cosmos account", &cosmos, API_COSMOS, &n.cosmos_account()).await?;
    c.arm.put(&cosmos, API_COSMOS, &cosmos_body(t)).await?;
    log(format!("cosmos account {}", n.cosmos_account()));
    let db = n.database(&m.app);
    c.arm.put(&format!("{cosmos}/sqlDatabases/{db}"), API_COSMOS, &json!({ "properties": { "resource": { "id": db } } })).await?;
    for tb in &m.tables {
        let container = n.container(&tb.name);
        c.arm.put(&format!("{cosmos}/sqlDatabases/{db}/containers/{container}"), API_COSMOS, &container_body(&container, crate::docs::PK_PATH)).await?;
        log(format!("table {db}/{container}"));
    }
    c.arm.put(&format!("{cosmos}/sqlDatabases/{db}/containers/{LEASE_CONTAINER}"), API_COSMOS, &container_body(LEASE_CONTAINER, "/id")).await?;
    Ok(())
}
