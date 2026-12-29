use crate::clock::Clock;
use crate::db::{hex, lock, sql, unhex, Db};
use async_trait::async_trait;
use rondine::entity::{Hlc, Meta};
use rondine::limits::{MAX_BATCH_OPS, TOMBSTONE_TTL};
use rondine::store::{Condition, DocStore, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, StoredDoc, WriteKind, WriteOp};
use rondine::{Error, Result, SortKey, Timestamp};
use rusqlite::types::Value as SqlValue;
use rusqlite::{params, params_from_iter, OptionalExtension, Transaction};
use std::sync::Mutex;

/// Documents, secondary indexes and the change feed (an outbox table) in SQLite.
pub struct SqliteDocStore {
    db: Db,
    clock: Clock,
    region: String,
    hlc: Mutex<Hlc>,
}

struct Row {
    pk: String,
    sk: String,
    body: Option<String>,
    etag: String,
    hlc_ms: i64,
    hlc_c: i64,
    origin: String,
    updated_at: i64,
    deleted: bool,
}

impl Row {
    fn read(r: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
        Ok(Row {
            pk: r.get(0)?,
            sk: r.get(1)?,
            body: r.get(2)?,
            etag: r.get(3)?,
            hlc_ms: r.get(4)?,
            hlc_c: r.get(5)?,
            origin: r.get(6)?,
            updated_at: r.get(7)?,
            deleted: r.get(8)?,
        })
    }

    fn into_doc(self) -> Result<StoredDoc> {
        let body = match self.body {
            Some(b) => Some(serde_json::from_str(&b).map_err(|e| Error::internal(format!("corrupt document: {e}")))?),
            None => None,
        };
        Ok(StoredDoc {
            pk: self.pk,
            sk: self.sk,
            body,
            meta: Meta {
                etag: self.etag,
                version: Hlc { millis: self.hlc_ms, counter: self.hlc_c as u32 },
                origin: self.origin,
                updated_at: Timestamp::from_millis(self.updated_at),
                deleted: self.deleted,
                trace: None,
            },
        })
    }
}

fn cols(prefix: &str) -> String {
    ["pk", "sk", "body", "etag", "hlc_ms", "hlc_c", "origin", "updated_at", "deleted"]
        .iter()
        .map(|c| format!("{prefix}{c}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn sort_condition(col: &str, cond: &SortKey, args: &mut Vec<SqlValue>) -> String {
    let mut push = |v: &str| args.push(SqlValue::Text(v.to_owned()));
    match cond {
        SortKey::Eq(v) => {
            push(v);
            format!("{col} = ?")
        }
        SortKey::Lt(v) => {
            push(v);
            format!("{col} < ?")
        }
        SortKey::Le(v) => {
            push(v);
            format!("{col} <= ?")
        }
        SortKey::Gt(v) => {
            push(v);
            format!("{col} > ?")
        }
        SortKey::Ge(v) => {
            push(v);
            format!("{col} >= ?")
        }
        SortKey::Between(a, b) => {
            push(a);
            push(b);
            format!("{col} >= ? AND {col} <= ?")
        }
        SortKey::BeginsWith(p) => {
            push(p);
            push(p);
            format!("substr({col}, 1, length(?)) = ?")
        }
    }
}

fn encode_cursor(parts: &[&str]) -> String {
    hex(serde_json::to_string(parts).expect("strings serialize").as_bytes())
}

fn decode_cursor(c: &str, n: usize) -> Result<Vec<String>> {
    let bytes = unhex(c).ok_or_else(|| Error::invalid("malformed cursor"))?;
    let parts: Vec<String> = serde_json::from_slice(&bytes).map_err(|_| Error::invalid("malformed cursor"))?;
    if parts.len() != n {
        return Err(Error::invalid("cursor belongs to a different query"));
    }
    Ok(parts)
}

impl SqliteDocStore {
    pub fn new(db: Db, clock: Clock, region: String) -> Self {
        SqliteDocStore { db, clock, region, hlc: Mutex::new(Hlc::default()) }
    }

    fn next_hlc(&self) -> Hlc {
        let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
        *h = h.tick(self.clock.now());
        *h
    }

    fn apply(&self, tx: &Transaction<'_>, op: &WriteOp, now: Timestamp) -> Result<Meta> {
        let existing: Option<(String, bool, Option<i64>)> = tx
            .query_row(
                "SELECT etag, deleted, expires_at FROM docs WHERE tbl = ?1 AND pk = ?2 AND sk = ?3",
                params![op.table, op.pk, op.sk],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(sql)?;
        let live_etag = match &existing {
            Some((etag, false, exp)) if exp.is_none_or(|e| e > now.as_millis()) => Some(etag.clone()),
            _ => None,
        };
        let what = || format!("{} {}/{}", op.table, op.pk, op.sk);
        match &op.condition {
            Condition::NotExists if live_etag.is_some() => return Err(Error::conflict(format!("{} already exists", what()))),
            Condition::Exists if live_etag.is_none() => return Err(Error::not_found(format!("{} not found", what()))),
            Condition::Etag(e) if live_etag.as_deref() != Some(e.as_str()) => {
                return Err(Error::precondition_failed(format!("{} changed since it was read", what())))
            }
            _ => {}
        }

        let hlc = self.next_hlc();
        let deleting = matches!(op.kind, WriteKind::Delete);
        let meta = Meta {
            etag: format!("{}-{}", hlc.millis, hlc.counter),
            version: hlc,
            origin: self.region.clone(),
            updated_at: now,
            deleted: deleting,
            trace: op.trace.clone(),
        };
        let body = match &op.kind {
            WriteKind::Put(v) => Some(serde_json::to_string(v)?),
            WriteKind::Delete => {
                if live_etag.is_none() {
                    // nothing to delete: no state change, no change event
                    return Ok(meta);
                }
                None
            }
        };
        let expires_at = if deleting { Some((now + TOMBSTONE_TTL).as_millis()) } else { op.expires_at.map(|t| t.as_millis()) };

        tx.execute(
            "INSERT INTO docs (tbl, pk, sk, body, etag, hlc_ms, hlc_c, origin, updated_at, deleted, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT (tbl, pk, sk) DO UPDATE SET body = excluded.body, etag = excluded.etag,
               hlc_ms = excluded.hlc_ms, hlc_c = excluded.hlc_c, origin = excluded.origin,
               updated_at = excluded.updated_at, deleted = excluded.deleted, expires_at = excluded.expires_at",
            params![
                op.table,
                op.pk,
                op.sk,
                body,
                meta.etag,
                hlc.millis,
                hlc.counter as i64,
                meta.origin,
                now.as_millis(),
                deleting,
                expires_at
            ],
        )
        .map_err(sql)?;
        tx.execute("DELETE FROM idx WHERE tbl = ?1 AND pk = ?2 AND sk = ?3", params![op.table, op.pk, op.sk])
            .map_err(sql)?;
        if !deleting {
            for ik in &op.indexes {
                tx.execute(
                    "INSERT INTO idx (tbl, name, ipk, isk, pk, sk) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![op.table, ik.index, ik.pk, ik.sk, op.pk, op.sk],
                )
                .map_err(sql)?;
            }
        }
        let indexes = if deleting { Vec::new() } else { op.indexes.clone() };
        record_change(tx, &op.table, &op.pk, &op.sk, body.as_deref(), &meta, &indexes, op.expires_at.filter(|_| !deleting))?;
        Ok(meta)
    }

    fn apply_replicated_tx(&self, tx: &Transaction<'_>, w: &ReplicatedWrite) -> Result<bool> {
        let existing: Option<(i64, i64, String)> = tx
            .query_row(
                "SELECT hlc_ms, hlc_c, origin FROM docs WHERE tbl = ?1 AND pk = ?2 AND sk = ?3",
                params![w.table, w.pk, w.sk],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(sql)?;
        if let Some((ms, c, origin)) = existing {
            let stored = (Hlc { millis: ms, counter: c as u32 }, origin);
            if (w.meta.version, w.meta.origin.clone()) <= stored {
                return Ok(false);
            }
        }
        let deleting = w.body.is_none() || w.meta.deleted;
        let body = if deleting { None } else { w.body.as_ref().map(serde_json::to_string).transpose()? };
        let expires_at = if deleting {
            Some((w.meta.updated_at + TOMBSTONE_TTL).as_millis())
        } else {
            w.expires_at.map(|t| t.as_millis())
        };
        tx.execute(
            "INSERT INTO docs (tbl, pk, sk, body, etag, hlc_ms, hlc_c, origin, updated_at, deleted, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT (tbl, pk, sk) DO UPDATE SET body = excluded.body, etag = excluded.etag,
               hlc_ms = excluded.hlc_ms, hlc_c = excluded.hlc_c, origin = excluded.origin,
               updated_at = excluded.updated_at, deleted = excluded.deleted, expires_at = excluded.expires_at",
            params![
                w.table,
                w.pk,
                w.sk,
                body,
                w.meta.etag,
                w.meta.version.millis,
                w.meta.version.counter as i64,
                w.meta.origin,
                w.meta.updated_at.as_millis(),
                deleting,
                expires_at
            ],
        )
        .map_err(sql)?;
        tx.execute("DELETE FROM idx WHERE tbl = ?1 AND pk = ?2 AND sk = ?3", params![w.table, w.pk, w.sk])
            .map_err(sql)?;
        if !deleting {
            for ik in &w.indexes {
                tx.execute(
                    "INSERT INTO idx (tbl, name, ipk, isk, pk, sk) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![w.table, ik.index, ik.pk, ik.sk, w.pk, w.sk],
                )
                .map_err(sql)?;
            }
        }
        let mut meta = w.meta.clone();
        meta.deleted = deleting;
        let indexes = if deleting { Vec::new() } else { w.indexes.clone() };
        record_change(tx, &w.table, &w.pk, &w.sk, body.as_deref(), &meta, &indexes, w.expires_at.filter(|_| !deleting))?;
        Ok(true)
    }

    /// Removes expired documents and tombstones.
    pub fn purge_expired(&self) -> Result<()> {
        let conn = lock(&self.db);
        conn.execute(
            "DELETE FROM docs WHERE expires_at IS NOT NULL AND expires_at <= ?1",
            params![self.clock.now().as_millis()],
        )
        .map_err(sql)?;
        conn.execute(
            "DELETE FROM idx WHERE NOT EXISTS (SELECT 1 FROM docs d WHERE d.tbl = idx.tbl AND d.pk = idx.pk AND d.sk = idx.sk)",
            [],
        )
        .map_err(sql)?;
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn record_change(
    tx: &Transaction<'_>,
    table: &str,
    pk: &str,
    sk: &str,
    body: Option<&str>,
    meta: &Meta,
    indexes: &[rondine::entity::IndexKey],
    expires_at: Option<Timestamp>,
) -> Result<()> {
    tx.execute(
        "INSERT INTO changes (tbl, pk, sk, body, meta, indexes, expires_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            table,
            pk,
            sk,
            body,
            serde_json::to_string(meta)?,
            serde_json::to_string(indexes)?,
            expires_at.map(|t| t.as_millis())
        ],
    )
    .map_err(sql)?;
    Ok(())
}

#[async_trait]
impl DocStore for SqliteDocStore {
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        let conn = lock(&self.db);
        let row = conn
            .query_row(
                &format!(
                    "SELECT {} FROM docs WHERE tbl = ?1 AND pk = ?2 AND sk = ?3 AND deleted = 0
                     AND (expires_at IS NULL OR expires_at > ?4)",
                    cols("")
                ),
                params![table, pk, sk, self.clock.now().as_millis()],
                Row::read,
            )
            .optional()
            .map_err(sql)?;
        row.map(Row::into_doc).transpose()
    }

    async fn write(&self, op: WriteOp) -> Result<Meta> {
        let now = self.clock.now();
        let mut conn = lock(&self.db);
        let tx = conn.transaction().map_err(sql)?;
        let meta = self.apply(&tx, &op, now)?;
        tx.commit().map_err(sql)?;
        Ok(meta)
    }

    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        if ops.len() > MAX_BATCH_OPS {
            return Err(Error::limit_exceeded(format!("batch has {} operations, the limit is {MAX_BATCH_OPS}", ops.len())));
        }
        if let Some(first) = ops.first() {
            if ops.iter().any(|o| o.table != first.table || o.pk != first.pk) {
                return Err(Error::invalid("a batch must stay within one partition of one table"));
            }
        }
        let now = self.clock.now();
        let mut conn = lock(&self.db);
        let tx = conn.transaction().map_err(sql)?;
        let mut metas = Vec::with_capacity(ops.len());
        for op in &ops {
            metas.push(self.apply(&tx, op, now)?); // an error drops `tx`, rolling everything back
        }
        tx.commit().map_err(sql)?;
        Ok(metas)
    }

    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        let now = self.clock.now();
        let mut conn = lock(&self.db);
        let tx = conn.transaction().map_err(sql)?;
        let current: Option<(String, String, Option<i64>)> = tx
            .query_row(
                "SELECT body, etag, expires_at FROM docs WHERE tbl = ?1 AND pk = ?2 AND sk = ?3 AND deleted = 0
                 AND (expires_at IS NULL OR expires_at > ?4)",
                params![op.table, op.pk, op.sk, now.as_millis()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(sql)?;
        let Some((body, etag, expires_at)) = current else {
            return Err(Error::not_found(format!("{} {}/{} not found", op.table, op.pk, op.sk)));
        };
        let body: serde_json::Value = serde_json::from_str(&body)?;
        let patched = op.apply(&body)?;
        let size = serde_json::to_vec(&patched)?.len() + op.pk.len() + op.sk.len();
        if size > rondine::limits::MAX_DOC_BYTES {
            return Err(Error::limit_exceeded(format!("{}: patched document is {size} bytes, the portable limit is {}", op.table, rondine::limits::MAX_DOC_BYTES)));
        }
        // patched fields never feed indexes or the expiry, so both carry over unchanged
        let indexes = {
            let mut stmt = tx.prepare("SELECT name, ipk, isk FROM idx WHERE tbl = ?1 AND pk = ?2 AND sk = ?3").map_err(sql)?;
            let rows = stmt
                .query_map(params![op.table, op.pk, op.sk], |r| {
                    Ok(rondine::entity::IndexKey { index: r.get(0)?, pk: r.get(1)?, sk: r.get(2)? })
                })
                .map_err(sql)?;
            rows.collect::<rusqlite::Result<Vec<_>>>().map_err(sql)?
        };
        let write = WriteOp {
            table: op.table.clone(),
            pk: op.pk.clone(),
            sk: op.sk.clone(),
            kind: WriteKind::Put(patched.clone()),
            condition: Condition::Etag(etag),
            indexes,
            expires_at: expires_at.map(Timestamp::from_millis),
            trace: op.trace.clone(),
        };
        let meta = self.apply(&tx, &write, now)?;
        tx.commit().map_err(sql)?;
        Ok(StoredDoc { pk: op.pk, sk: op.sk, body: Some(patched), meta })
    }

    async fn apply_replicated(&self, write: ReplicatedWrite) -> Result<bool> {
        {
            let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
            *h = h.observe(write.meta.version);
        }
        let mut conn = lock(&self.db);
        let tx = conn.transaction().map_err(sql)?;
        let applied = self.apply_replicated_tx(&tx, &write)?;
        tx.commit().map_err(sql)?;
        Ok(applied)
    }

    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        let now = self.clock.now().as_millis();
        let dir = if q.descending { "DESC" } else { "ASC" };
        let cmp = if q.descending { "<" } else { ">" };
        let mut args: Vec<SqlValue> = Vec::new();
        let limit = q.limit.max(1);

        let (sql_text, index_query) = match &q.index {
            None => {
                args.push(SqlValue::Text(q.table.clone()));
                args.push(SqlValue::Text(q.pk.clone()));
                args.push(SqlValue::Integer(now));
                let mut s = format!(
                    "SELECT {}, '' FROM docs WHERE tbl = ? AND pk = ? AND deleted = 0
                     AND (expires_at IS NULL OR expires_at > ?)",
                    cols("")
                );
                if let Some(cond) = &q.sort {
                    s += &format!(" AND {}", sort_condition("sk", cond, &mut args));
                }
                if let Some(c) = &q.cursor {
                    let parts = decode_cursor(c, 1)?;
                    args.push(SqlValue::Text(parts[0].clone()));
                    s += &format!(" AND sk {cmp} ?");
                }
                s += &format!(" ORDER BY sk {dir} LIMIT {}", limit + 1);
                (s, false)
            }
            Some(index) => {
                args.push(SqlValue::Text(q.table.clone()));
                args.push(SqlValue::Text(index.clone()));
                args.push(SqlValue::Text(q.pk.clone()));
                args.push(SqlValue::Integer(now));
                let mut s = format!(
                    "SELECT {}, i.isk FROM idx i JOIN docs d ON d.tbl = i.tbl AND d.pk = i.pk AND d.sk = i.sk
                     WHERE i.tbl = ? AND i.name = ? AND i.ipk = ? AND d.deleted = 0
                     AND (d.expires_at IS NULL OR d.expires_at > ?)",
                    cols("d.")
                );
                if let Some(cond) = &q.sort {
                    s += &format!(" AND {}", sort_condition("i.isk", cond, &mut args));
                }
                if let Some(c) = &q.cursor {
                    let parts = decode_cursor(c, 3)?;
                    for p in parts {
                        args.push(SqlValue::Text(p));
                    }
                    s += &format!(" AND (i.isk, i.pk, i.sk) {cmp} (?, ?, ?)");
                }
                s += &format!(" ORDER BY i.isk {dir}, i.pk {dir}, i.sk {dir} LIMIT {}", limit + 1);
                (s, true)
            }
        };

        let rows: Vec<(Row, String)> = {
            let conn = lock(&self.db);
            let mut stmt = conn.prepare(&sql_text).map_err(sql)?;
            let mapped = stmt
                .query_map(params_from_iter(args.iter()), |r| Ok((Row::read(r)?, r.get::<_, String>(9)?)))
                .map_err(sql)?;
            mapped.collect::<rusqlite::Result<_>>().map_err(sql)?
        };

        let more = rows.len() > limit;
        let mut items = Vec::with_capacity(limit);
        let mut cursor = None;
        for (i, (row, isk)) in rows.into_iter().take(limit).enumerate() {
            if more && i == limit - 1 {
                cursor = Some(if index_query {
                    encode_cursor(&[&isk, &row.pk, &row.sk])
                } else {
                    encode_cursor(&[&row.sk])
                });
            }
            items.push(row.into_doc()?);
        }
        Ok(QueryPage { items, cursor })
    }
}
