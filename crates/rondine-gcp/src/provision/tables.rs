//! Firestore: the database, collections, composite indexes and field settings.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{create, get_opt, step, Change, Clients, Step, Target};
use super::{api_err, delete, list_all, wait_op};
use crate::docs::{idx_pk, idx_sk, BODY, EXP, PK, SK};
use crate::outbox::{lease_collection, COMMIT_TS, EXPIRES, SEQ, TABLE};
use crate::rest::{enc, ApiError};
use reqwest::Method;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

/// A Firestore composite index rondine needs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct IndexDef {
    pub collection_group: String,
    /// `(field, "ASCENDING" | "DESCENDING")`; `__name__` follows implicitly.
    pub fields: Vec<(String, &'static str)>,
}

/// Composite indexes: partition queries (`pk ==`, ordered by `sk`, both directions), each
/// declared index likewise, and the outbox's per-partition commit order.
pub fn desired_indexes(m: &ManifestSpec, n: &Names) -> Vec<IndexDef> {
    let mut out = Vec::new();
    let pair = |cg: &str, pk: String, sk: String, dir: &'static str| IndexDef {
        collection_group: cg.to_owned(),
        fields: vec![(pk, "ASCENDING"), (sk, dir)],
    };
    for tb in &m.tables {
        let cg = n.collection(&tb.name);
        for dir in ["ASCENDING", "DESCENDING"] {
            out.push(pair(&cg, PK.into(), SK.into(), dir));
            for ix in &tb.indexes {
                out.push(pair(&cg, idx_pk(&ix.name), idx_sk(&ix.name), dir));
            }
        }
    }
    if !m.change_handlers.is_empty() {
        out.push(IndexDef {
            collection_group: n.outbox(),
            fields: [TABLE, PK, COMMIT_TS, SEQ].iter().map(|f| (f.to_string(), "ASCENDING")).collect(),
        });
    }
    out
}

/// Field configs: `(collection group, field, what)`: TTL policies and indexing exemptions.
fn desired_fields(m: &ManifestSpec, n: &Names) -> Vec<(String, &'static str, FieldConfig)> {
    let mut out = Vec::new();
    for tb in &m.tables {
        let cg = n.collection(&tb.name);
        out.push((cg.clone(), EXP, FieldConfig::Ttl));
        out.push((cg, BODY, FieldConfig::NoIndex));
    }
    if !m.change_handlers.is_empty() {
        out.push((n.outbox(), EXPIRES, FieldConfig::Ttl));
        out.push((n.outbox(), BODY, FieldConfig::NoIndex));
        out.push((lease_collection(&n.outbox()), EXPIRES, FieldConfig::Ttl));
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldConfig {
    Ttl,
    NoIndex,
}

pub(super) async fn database(c: &Clients, x: &Target<'_>) -> Result<Option<Value>> {
    get_opt(c, &format!("{}/v1/{}", c.apis.firestore, x.database()), "get Firestore database").await
}

fn index_fields(ix: &Value) -> Vec<(String, String)> {
    ix["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f["fieldPath"] != "__name__")
        .map(|f| (f["fieldPath"].as_str().unwrap_or_default().to_owned(), f["order"].as_str().unwrap_or_default().to_owned()))
        .collect()
}

/// The composite indexes of one collection group. Firestore lists those of the whole database
/// whatever collection group is asked for, so the others are left out here.
async fn indexes_of(c: &Clients, x: &Target<'_>, cg: &str) -> Result<Vec<Value>> {
    let url = format!("{}/v1/{}/collectionGroups/{}/indexes", c.apis.firestore, x.database(), enc(cg));
    let list = list_all(&c.rest, &url, "indexes").await.map_err(api_err("list Firestore indexes"))?;
    let own = format!("/collectionGroups/{cg}/indexes/");
    Ok(list.into_iter().filter(|ix| ix["name"].as_str().is_some_and(|n| n.contains(&own))).collect())
}

async fn existing_indexes(c: &Clients, x: &Target<'_>, cg: &str) -> Result<Vec<Vec<(String, String)>>> {
    let list = indexes_of(c, x, cg).await?;
    Ok(list.iter().filter(|ix| ix["state"] != "NEEDS_REPAIR").map(index_fields).collect())
}

async fn field_config(c: &Clients, x: &Target<'_>, cg: &str, field: &str) -> Result<Option<Value>> {
    let url = format!("{}/v1/{}/collectionGroups/{}/fields/{field}", c.apis.firestore, x.database(), enc(cg));
    get_opt(c, &url, "get Firestore field").await
}

fn field_ok(cfg: Option<&Value>, want: FieldConfig) -> bool {
    match (cfg, want) {
        (Some(f), FieldConfig::Ttl) => f["ttlConfig"]["state"].is_string(),
        (Some(f), FieldConfig::NoIndex) => {
            // Google leaves out fields that are false or empty
            f["indexConfig"].is_object() && f["indexConfig"]["usesAncestorConfig"] != true && f["indexConfig"]["indexes"].as_array().is_none_or(Vec::is_empty)
        }
        (None, _) => false,
    }
}

pub(super) async fn plan_tables(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    let db = database(c, x).await?;
    match &db {
        Some(d) if d["type"] != "FIRESTORE_NATIVE" => {
            return Err(Error::invalid(format!("project `{}` has a Firestore database in {} mode; rondine needs Native mode", x.project, d["type"])))
        }
        Some(d) => {
            steps.push(step("database", "documents", &x.n.database(), Change::Keep));
            if !missing_protection(t, d).is_empty() {
                steps.push(step("backups", "documents", &x.n.database(), Change::Update("backups and deletion protection".into())));
            }
        }
        None => steps.push(step("database", "documents", &x.n.database(), Change::Create)),
    }
    // indexes and field configs per collection group
    let indexes = desired_indexes(m, &x.n);
    let fields = desired_fields(m, &x.n);
    let groups: BTreeSet<&str> = indexes.iter().map(|i| i.collection_group.as_str()).chain(fields.iter().map(|f| f.0.as_str())).collect();
    for cg in groups {
        if db.is_none() {
            steps.push(step("collection", cg, cg, Change::Create));
            continue;
        }
        let have = existing_indexes(c, x, cg).await?;
        let mut missing = Vec::new();
        for ix in indexes.iter().filter(|i| i.collection_group == cg) {
            let want: Vec<(String, String)> = ix.fields.iter().map(|(f, d)| (f.clone(), d.to_string())).collect();
            if !have.contains(&want) {
                missing.push(format!("index ({})", ix.fields.iter().map(|(f, d)| format!("{f} {}", d[..3].to_lowercase())).collect::<Vec<_>>().join(", ")));
            }
        }
        for (_, field, cfg) in fields.iter().filter(|f| f.0 == cg) {
            if !field_ok(field_config(c, x, cg, field).await?.as_ref(), *cfg) {
                missing.push(match cfg {
                    FieldConfig::Ttl => format!("TTL on {field}"),
                    FieldConfig::NoIndex => format!("no index on {field}"),
                });
            }
        }
        let change = if missing.is_empty() { Change::Keep } else { Change::Update(missing.join(", ")) };
        steps.push(step("collection", cg, cg, change));
    }
    Ok(())
}

/// What is missing on the database: backups (always 7 days here) and deletion protection. Both are
/// only ever turned on, because other apps in the project may share the database.
fn missing_protection(t: &TargetSpec, db: &Value) -> Vec<(&'static str, &'static str)> {
    let mut out = Vec::new();
    if t.backup_days.is_some_and(|d| d > 0) && db["pointInTimeRecoveryEnablement"] != "POINT_IN_TIME_RECOVERY_ENABLED" {
        out.push(("pointInTimeRecoveryEnablement", "POINT_IN_TIME_RECOVERY_ENABLED"));
    }
    if t.lock_data == Some(true) && db["deleteProtectionState"] != "DELETE_PROTECTION_ENABLED" {
        out.push(("deleteProtectionState", "DELETE_PROTECTION_ENABLED"));
    }
    out
}

pub(super) async fn protect_database(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let db = database(c, x).await?.unwrap_or(Value::Null);
    let missing = missing_protection(x.t, &db);
    if missing.is_empty() {
        return Ok(());
    }
    let mask = missing.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(",");
    let body: serde_json::Map<String, Value> = missing.iter().map(|(k, v)| ((*k).to_owned(), json!(v))).collect();
    let url = format!("{}/v1/{}?updateMask={mask}", c.apis.firestore, x.database());
    let op = c.rest.json(Method::PATCH, &url, Some(&Value::Object(body))).await.map_err(api_err("protect the Firestore database"))?;
    wait_op(&c.rest, &format!("{}/v1", c.apis.firestore), op, "protect the Firestore database").await?;
    log("backups and deletion protection".into());
    Ok(())
}

/// How long until the name of a deleted database can be used again. Firestore blocks it for some minutes, and answers
/// "Database ID '..' is not available in project '..'. Please retry in 111 seconds."
fn name_is_free_in(e: &ApiError) -> Option<Duration> {
    let seconds = e.message.split_once("is not available")?.1.split_once("retry in ")?.1.split(' ').next()?;
    (e.code == "FAILED_PRECONDITION").then_some(Duration::from_secs(seconds.parse().ok()?))
}

pub(super) async fn ensure_database(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if database(c, x).await?.is_some() {
        return Ok(());
    }
    let url = format!("{}/v1/projects/{}/databases?databaseId={}", c.apis.firestore, x.project, x.n.database());
    let body = json!({ "type": "FIRESTORE_NATIVE", "locationId": x.t.region, "concurrencyMode": "OPTIMISTIC" });
    let started = Instant::now();
    let op = loop {
        match c.rest.post(&url, &body).await {
            Ok(op) => break Some(op),
            Err(e) if e.is_conflict() => break None,
            Err(e) => match name_is_free_in(&e) {
                Some(wait) if started.elapsed() + wait < Duration::from_secs(10 * 60) => {
                    log(format!("waiting {} s: Firestore still blocks the name of the deleted database", wait.as_secs()));
                    tokio::time::sleep(wait + Duration::from_secs(1)).await;
                }
                _ => return Err(api_err("create Firestore database")(e)),
            },
        }
    };
    if let Some(op) = op {
        wait_op(&c.rest, &format!("{}/v1", c.apis.firestore), op, "create Firestore database").await?;
    }
    Ok(())
}

pub(super) async fn ensure_collections(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let base = format!("{}/v1", c.apis.firestore);
    let mut ops = Vec::new();
    let indexes = desired_indexes(m, &x.n);
    let groups: BTreeSet<String> = indexes.iter().map(|i| i.collection_group.clone()).collect();
    for cg in &groups {
        let have = existing_indexes(c, x, cg).await?;
        for ix in indexes.iter().filter(|i| &i.collection_group == cg) {
            let want: Vec<(String, String)> = ix.fields.iter().map(|(f, d)| (f.clone(), d.to_string())).collect();
            if have.contains(&want) {
                continue;
            }
            let fields: Vec<Value> = ix.fields.iter().map(|(f, d)| json!({ "fieldPath": f, "order": d })).collect();
            let url = format!("{base}/{}/collectionGroups/{}/indexes", x.database(), enc(cg));
            if let Some(op) = create(c, &url, &json!({ "queryScope": "COLLECTION", "fields": fields }), "create Firestore index").await? {
                ops.push(op);
            }
            log(format!("index {cg} ({})", ix.fields.iter().map(|f| f.0.as_str()).collect::<Vec<_>>().join(", ")));
        }
    }
    // each takes 5 to 10 minutes, even on an empty database, but Firestore runs them side by side
    for (cg, field, cfg) in desired_fields(m, &x.n) {
        if field_ok(field_config(c, x, &cg, field).await?.as_ref(), cfg) {
            continue;
        }
        let (mask, body) = match cfg {
            FieldConfig::Ttl => ("ttlConfig", json!({ "ttlConfig": {} })),
            FieldConfig::NoIndex => ("indexConfig", json!({ "indexConfig": { "indexes": [] } })),
        };
        let url = format!("{base}/{}/collectionGroups/{}/fields/{field}?updateMask={mask}", x.database(), enc(&cg));
        let op = c.rest.json(Method::PATCH, &url, Some(&body)).await.map_err(api_err("configure Firestore field"))?;
        match cfg {
            // only cleans up: expired documents are hidden by the app itself
            FieldConfig::Ttl => log(format!("TTL policy {cg}.{field} (active in about 10 minutes)")),
            FieldConfig::NoIndex => {
                ops.push(op);
                log(format!("index exemption {cg}.{field}"));
            }
        }
    }
    // queries fail until their indexes are built
    if !ops.is_empty() {
        log("waiting for Firestore to build the indexes (can take 10 minutes)".into());
    }
    for op in ops {
        wait_op(&c.rest, &base, op, "set up Firestore indexes").await?;
    }
    Ok(())
}

/// Deletes every document of a collection (for `down --delete-data`).
async fn empty_collection(c: &Clients, x: &Target<'_>, collection: &str) -> Result<usize> {
    let base = format!("{}/v1/{}/documents", c.apis.firestore, x.database());
    let mut deleted = 0;
    loop {
        let q = json!({ "structuredQuery": { "from": [{ "collectionId": collection }], "select": { "fields": [{ "fieldPath": "__name__" }] }, "limit": 400 } });
        let rows = c.rest.post(&format!("{base}:runQuery"), &q).await.map_err(api_err("list documents"))?;
        let names: Vec<String> = rows.as_array().into_iter().flatten().filter_map(|r| r["document"]["name"].as_str().map(str::to_owned)).collect();
        if names.is_empty() {
            return Ok(deleted);
        }
        let writes: Vec<Value> = names.iter().map(|n| json!({ "delete": n })).collect();
        c.rest.post(&format!("{base}:commit"), &json!({ "writes": writes })).await.map_err(api_err("delete documents"))?;
        deleted += names.len();
    }
}

/// Deletes the documents and indexes of the tables (for `down --delete-data`).
pub(super) async fn delete_tables(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let mut collections: Vec<String> = m.tables.iter().map(|tb| x.n.collection(&tb.name)).collect();
    collections.push(x.n.operate());
    collections.push(x.n.outbox());
    collections.push(lease_collection(&x.n.outbox()));
    if database(c, x).await?.is_some() {
        for col in &collections {
            let n = empty_collection(c, x, col).await?;
            if n > 0 {
                log(format!("collection {col} ({n} documents deleted)"));
            }
        }
        // composite indexes of our collection groups
        for cg in &collections {
            for ix in indexes_of(c, x, cg).await? {
                if let Some(name) = ix["name"].as_str() {
                    delete(&c.rest, &format!("{}/v1/{name}", c.apis.firestore), "delete Firestore index").await?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::spec::test_target;
    use super::super::target::tests::{manifest, target};
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn indexes_of_other_collections_are_left_alone() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        c.apis.firestore = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let _ = socket.read(&mut [0u8; 8192]).await;
                // like Firestore: every index of the database, whatever was asked for
                let ix = |cg: &str| json!({ "name": format!("projects/p/databases/(default)/collectionGroups/{cg}/indexes/1"), "fields": [{ "fieldPath": cg, "order": "ASCENDING" }] });
                let body = json!({ "indexes": [ix("mine"), ix("mine-too"), ix("another-app")] }).to_string();
                let _ = socket.write_all(format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            }
        });
        let t = test_target("orders", "prod", "gcp-us");
        let have = existing_indexes(&c, &target(&t), "mine").await.unwrap();
        assert_eq!(have, [[("mine".to_owned(), "ASCENDING".to_owned())]]);
        assert_eq!(indexes_of(&c, &target(&t), "mine").await.unwrap().len(), 1, "what `down` deletes");
    }

    #[tokio::test]
    async fn the_name_of_a_deleted_database_is_waited_for() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        c.apis.firestore = format!("http://{}", listener.local_addr().unwrap());
        let posts = Arc::new(std::sync::Mutex::new(0));
        let seen = posts.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let (status, body) = if !buf[..n].starts_with(b"POST") {
                    ("404 Not Found", json!({ "error": { "status": "NOT_FOUND" } }))
                } else {
                    *seen.lock().unwrap() += 1;
                    let again = match *seen.lock().unwrap() {
                        1 => Some("Database ID 'orders' is not available in project 'p'. Please retry in 0 seconds."),
                        3 => Some("The location is not available."),
                        _ => None,
                    };
                    match again {
                        Some(m) => ("400 Bad Request", json!({ "error": { "status": "FAILED_PRECONDITION", "message": m } })),
                        None => ("200 OK", json!({ "done": true, "response": {} })),
                    }
                };
                let body = body.to_string();
                let res = format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(res.as_bytes()).await;
            }
        });
        let t = test_target("orders", "prod", "gcp-us");
        let said = std::sync::Mutex::new(Vec::new());
        ensure_database(&c, &target(&t), &|l| said.lock().unwrap().push(l)).await.unwrap();
        assert_eq!((*posts.lock().unwrap(), said.lock().unwrap().len()), (2, 1), "says why it waits, then tries again");
        let e = ensure_database(&c, &target(&t), &|_| {}).await.unwrap_err();
        assert!(e.message().contains("location") && *posts.lock().unwrap() == 3, "any other problem is an error at once: {e:?}");
    }

    #[test]
    fn finished_field_settings_are_recognized() {
        // as Firestore returns them
        let exempt = json!({ "indexConfig": { "ancestorField": "f" } });
        let default = json!({ "indexConfig": { "indexes": [{ "state": "READY" }], "usesAncestorConfig": true }, "ttlConfig": { "state": "ACTIVE" } });
        assert!(field_ok(Some(&exempt), FieldConfig::NoIndex) && !field_ok(Some(&exempt), FieldConfig::Ttl));
        assert!(field_ok(Some(&default), FieldConfig::Ttl) && !field_ok(Some(&default), FieldConfig::NoIndex));
        assert!(!field_ok(Some(&json!({})), FieldConfig::NoIndex));
    }

    #[tokio::test]
    async fn firestore_settings_start_together_and_ttl_is_not_waited_for() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        c.apis.firestore = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = calls.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap_or_default().to_owned();
                let body = match line.split_whitespace().next() {
                    Some("POST") => json!({ "name": "operations/index" }),
                    Some("PATCH") => json!({ "name": if line.contains("ttlConfig") { "operations/ttl" } else { "operations/exemption" } }),
                    _ if line.contains("/operations/") => json!({ "done": true, "response": {} }),
                    _ => json!({}),
                }
                .to_string();
                seen.lock().unwrap().push(line);
                let res = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(res.as_bytes()).await;
            }
        });
        let t = test_target("orders", "prod", "gcp-us");
        ensure_collections(&c, &target(&t), &manifest(), &|_| {}).await.unwrap();
        let calls = calls.lock().unwrap();
        let first_wait = calls.iter().position(|l| l.contains("/operations/")).unwrap();
        let last_start = calls.iter().rposition(|l| l.starts_with("PATCH") || l.starts_with("POST")).unwrap();
        assert!(last_start < first_wait, "everything starts before the first wait: {calls:?}");
        assert_eq!(calls.iter().filter(|l| l.starts_with("PATCH")).count(), 7);
        assert_eq!(calls.iter().filter(|l| l.contains("/operations/exemption")).count(), 3);
        assert!(calls.iter().any(|l| l.contains("/operations/index")));
        assert!(!calls.iter().any(|l| l.contains("/operations/ttl")));
    }

    #[test]
    fn indexes_cover_every_query() {
        let t = test_target("orders", "prod", "gcp-us");
        let n = Names::new(&t);
        let ix = desired_indexes(&manifest(), &n);
        let orders: Vec<&IndexDef> = ix.iter().filter(|i| i.collection_group == "orders-prod-gcp-us-orders").collect();
        assert_eq!(orders.len(), 4, "pk/sk and by_status, both directions");
        assert!(orders.iter().any(|i| i.fields == [("ix_by_status_pk".to_owned(), "ASCENDING"), ("ix_by_status_sk".to_owned(), "DESCENDING")]));
        assert!(orders.iter().any(|i| i.fields == [("pk".to_owned(), "ASCENDING"), ("sk".to_owned(), "ASCENDING")]));
        let outbox = ix.iter().find(|i| i.collection_group == "orders-prod-gcp-us--outbox").unwrap();
        let fields: Vec<&str> = outbox.fields.iter().map(|f| f.0.as_str()).collect();
        assert_eq!(fields, ["t", "pk", "ts", "n"]);
        let f = desired_fields(&manifest(), &n);
        assert!(f.contains(&("orders-prod-gcp-us-orders".into(), "exp", FieldConfig::Ttl)));
        assert!(f.contains(&("orders-prod-gcp-us-orders".into(), "j", FieldConfig::NoIndex)));
        assert!(f.contains(&("orders-prod-gcp-us--outbox".into(), "xp", FieldConfig::Ttl)));
        assert!(f.contains(&("orders-prod-gcp-us--outbox-leases".into(), "xp", FieldConfig::Ttl)));
        // no change handlers: no outbox
        let mut m = manifest();
        m.change_handlers.clear();
        assert!(!desired_indexes(&m, &n).iter().any(|i| i.collection_group.ends_with("--outbox")));
        assert!(field_ok(Some(&json!({"ttlConfig": {"state": "ACTIVE"}})), FieldConfig::Ttl));
        assert!(!field_ok(Some(&json!({"indexConfig": {"usesAncestorConfig": true, "indexes": [{}]}})), FieldConfig::NoIndex));
        assert!(field_ok(Some(&json!({"indexConfig": {"usesAncestorConfig": false}})), FieldConfig::NoIndex));
    }
}
