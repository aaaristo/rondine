//! D1 access for secondary indexes.

use super::worker_err;
use crate::wire::{Param, Stmt, INDEX_SCHEMA};
use rondine::Result;
use std::cell::Cell;
use wasm_bindgen::JsValue;
use worker::{D1Database, D1PreparedStatement};

thread_local! {
    /// Whether this isolate already made sure the index schema exists.
    static SCHEMA_READY: Cell<bool> = const { Cell::new(false) };
}

fn js(p: &Param) -> JsValue {
    match p {
        Param::Text(s) => JsValue::from_str(s),
        Param::Int(i) => JsValue::from_f64(*i as f64),
        Param::Null => JsValue::NULL,
    }
}

pub fn prepare(db: &D1Database, s: &Stmt) -> Result<D1PreparedStatement> {
    let args: Vec<JsValue> = s.params.iter().map(js).collect();
    db.prepare(&s.sql).bind(&args).map_err(worker_err("D1 bind"))
}

/// Creates the index table once per isolate (the provisioner creates it too; this keeps
/// hand-made and local deployments working).
pub async fn ensure_schema(db: &D1Database) -> Result<()> {
    if SCHEMA_READY.with(Cell::get) {
        return Ok(());
    }
    let stmts = INDEX_SCHEMA.iter().map(|sql| db.prepare(*sql)).collect();
    db.batch(stmts).await.map_err(worker_err("D1 schema"))?;
    SCHEMA_READY.with(|r| r.set(true));
    Ok(())
}

/// Runs statements as one D1 batch (a single transaction).
pub async fn batch(db: &D1Database, stmts: &[Stmt]) -> Result<()> {
    ensure_schema(db).await?;
    let prepared = stmts.iter().map(|s| prepare(db, s)).collect::<Result<Vec<_>>>()?;
    for r in db.batch(prepared).await.map_err(worker_err("D1 batch"))? {
        if let Some(e) = r.error() {
            return Err(rondine::Error::unavailable(format!("D1: {e}")));
        }
    }
    Ok(())
}
