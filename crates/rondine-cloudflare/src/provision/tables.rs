//! The D1 database with the secondary indexes. The documents are in the Worker's Durable Objects:
//! their migrations are in [`super::script`].

use super::spec::{ManifestSpec, Names};
use super::target::{step, Change, Clients, Step};
use crate::wire::INDEX_SCHEMA;
use rondine::{Error, Result};
use serde_json::json;

pub(super) async fn find_d1(c: &Clients, account: &str, name: &str) -> Result<Option<String>> {
    let dbs = c.api.list(&format!("/accounts/{account}/d1/database?name={name}")).await?;
    Ok(dbs.into_iter().find(|d| d["name"] == name).and_then(|d| d["uuid"].as_str().map(str::to_owned)))
}

pub(super) async fn ensure_d1(c: &Clients, account: &str, name: &str, log: &(dyn Fn(String) + Sync)) -> Result<String> {
    let id = match find_d1(c, account, name).await? {
        Some(id) => id,
        None => {
            let created = c.api.post(&format!("/accounts/{account}/d1/database"), &json!({ "name": name })).await?;
            log(format!("d1 {name}"));
            created["uuid"].as_str().ok_or_else(|| Error::internal("D1 create returned no uuid"))?.to_owned()
        }
    };
    for sql in INDEX_SCHEMA {
        c.api.post(&format!("/accounts/{account}/d1/database/{id}/query"), &json!({ "sql": sql })).await?;
    }
    Ok(id)
}

/// The database's part of `plan`; returns its id if it exists.
pub(super) async fn plan_d1(c: &Clients, account: &str, n: &Names, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<Option<String>> {
    let db = if m.has_indexes() {
        let name = n.index_db();
        let id = find_d1(c, account, &name).await?;
        steps.push(step("d1", "secondary indexes", &name, if id.is_some() { Change::Keep } else { Change::Create }));
        id
    } else {
        None
    };
    Ok(db)
}

/// The database's part of `down` with `delete_data`.
pub(super) async fn delete_d1(c: &Clients, account: &str, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if let Some(id) = find_d1(c, account, &n.index_db()).await? {
        c.api.delete(&format!("/accounts/{account}/d1/database/{id}")).await?;
        log(format!("d1 {} (data deleted)", n.index_db()));
    }
    Ok(())
}
