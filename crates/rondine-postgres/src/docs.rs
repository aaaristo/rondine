//! Documents, their index entries, and the changes that go with them.

use crate::db::{lock_id, part, Db, Param, Tx};
use async_trait::async_trait;
use rondine::entity::{Hlc, IndexKey, Meta};
use rondine::limits::TOMBSTONE_TTL;
use rondine::store::{BatchSize, Condition, DocStore, Live, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, StoredDoc, WriteKind, WriteOp};
use rondine::{Error, Result, SortKey, Timestamp};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use tokio_postgres::types::Type;
use tokio_postgres::Row;

/// Documents in PostgreSQL.
pub struct PgDocs {
    db: Db,
    region: String,
    hlc: Mutex<Hlc>,
}

const COLS: &str = "d.pk, d.sk, d.body, d.etag, d.hlc_ms, d.hlc_c, d.origin, d.updated_at, d.deleted";

fn doc(r: &Row) -> Result<StoredDoc> {
    let body: Option<&str> = r.get(2);
    let body = body.map(serde_json::from_str).transpose().map_err(|e| Error::internal(format!("corrupt document: {e}")))?;
    Ok(StoredDoc {
        pk: r.get(0),
        sk: r.get(1),
        body,
        meta: Meta {
            etag: r.get(3),
            version: Hlc { millis: r.get(4), counter: r.get::<_, i64>(5) as u32 },
            origin: r.get(6),
            updated_at: Timestamp::from_millis(r.get(7)),
            deleted: r.get(8),
            trace: None,
        },
    })
}

/// What is stored under a key, live or not.
struct Found {
    version: (Hlc, String),
    /// The etag and the document, unless it is deleted or has expired.
    live: Option<(String, Live)>,
}

/// A new version of a document, ready to be stored.
struct Version {
    sk: String,
    body: Option<String>,
    meta: Meta,
    indexes: Vec<IndexKey>,
    expires_at: Option<i64>,
}

/// The smallest string that sorts after all that start with `p`, if there is one.
fn after_prefix(p: &str) -> Option<String> {
    let mut s = p.to_owned();
    while let Some(last) = s.pop() {
        // the order of the bytes of UTF-8 is that of the characters
        if let Some(next) = ((last as u32 + 1)..=(char::MAX as u32)).find_map(char::from_u32) {
            s.push(next);
            return Some(s);
        }
    }
    None
}

fn encode_cursor(parts: &[&str]) -> Result<String> {
    Ok(hex(serde_json::to_string(parts)?.as_bytes()))
}

fn decode_cursor(c: &str, n: usize) -> Result<Vec<String>> {
    let parts: Option<Vec<String>> = unhex(c).and_then(|b| serde_json::from_slice(&b).ok());
    let parts = parts.ok_or_else(|| Error::invalid("malformed cursor"))?;
    if parts.len() != n {
        return Err(Error::invalid("cursor belongs to a different query"));
    }
    // clients can send anything; the database would take these for a mistake of ours
    if parts.iter().any(|p| p.contains('\0')) || (n == 3 && unhex(&parts[1]).is_none()) {
        return Err(Error::invalid("malformed cursor"));
    }
    Ok(parts)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    // `from_str_radix` takes a sign too
    if s.len() % 2 != 0 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok()).collect()
}

impl PgDocs {
    /// `region` is the origin of the writes. Changes are kept for the handlers that [`Worker::announce`](crate::Worker::announce) named.
    pub fn new(db: Db, region: impl Into<String>) -> Self {
        PgDocs { db, region: region.into(), hlc: Mutex::default() }
    }

    /// A version newer than `than`, which another process can have written.
    fn next_version(&self, than: Hlc) -> Hlc {
        let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
        *h = h.observe(than).tick(self.db.now());
        *h
    }

    /// Waits until this transaction is the only one that writes to the partition, then reads the documents it is about.
    async fn lock(&self, tx: &Tx, part: &Vec<u8>, sks: Vec<&str>) -> Result<HashMap<String, Found>> {
        let read = format!(
            "SELECT d.sk, d.hlc_ms, d.hlc_c, d.origin, d.etag, d.body, d.expires_at,
               NOT d.deleted AND (d.expires_at IS NULL OR d.expires_at > {}),
               array(SELECT i.name FROM idx i WHERE i.part = d.part AND i.sk = d.sk ORDER BY i.name),
               array(SELECT i.ipk FROM idx i WHERE i.part = d.part AND i.sk = d.sk ORDER BY i.name),
               array(SELECT i.isk FROM idx i WHERE i.part = d.part AND i.sk = d.sk ORDER BY i.name)
             FROM docs d WHERE d.part = $1 AND d.sk = ANY($2)",
            self.db.sql_now()
        );
        let id = lock_id(part);
        let lock: [Param<'_>; 1] = [(&id, Type::INT8)];
        let keys = docs_keys(part, &sks);
        // sent together, but two statements: the second one sees what was committed while the first one waited
        let (locked, rows) = futures::join!(
            tx.query("SELECT pg_advisory_xact_lock($1)", &lock),
            tx.query(&read, &keys),
        );
        locked?;
        let mut found = HashMap::new();
        for r in rows? {
            let live = if r.get(7) {
                let (names, pks, sks): (Vec<String>, Vec<String>, Vec<String>) = (r.get(8), r.get(9), r.get(10));
                let indexes = names.into_iter().zip(pks).zip(sks).map(|((index, pk), sk)| IndexKey { index, pk, sk }).collect();
                let body = serde_json::from_str(r.get::<_, Option<&str>>(5).unwrap_or("null"))?;
                let expires_at = r.get::<_, Option<i64>>(6).map(Timestamp::from_millis);
                Some((r.get(4), Live { body, indexes, expires_at }))
            } else {
                None
            };
            let version = Hlc { millis: r.get(1), counter: r.get::<_, i64>(2) as u32 };
            found.insert(r.get(0), Found { version: (version, r.get(3)), live });
        }
        Ok(found)
    }

    /// Stores versions of different documents, and their changes.
    async fn store(&self, tx: &Tx, table: &str, pk: &str, part: &Vec<u8>, versions: &[Version]) -> Result<()> {
        if versions.is_empty() {
            return Ok(());
        }
        let sks: Vec<&str> = versions.iter().map(|v| v.sk.as_str()).collect();
        let bodies: Vec<Option<&str>> = versions.iter().map(|v| v.body.as_deref()).collect();
        let etags: Vec<&str> = versions.iter().map(|v| v.meta.etag.as_str()).collect();
        let millis: Vec<i64> = versions.iter().map(|v| v.meta.version.millis).collect();
        let counters: Vec<i64> = versions.iter().map(|v| i64::from(v.meta.version.counter)).collect();
        let origins: Vec<&str> = versions.iter().map(|v| v.meta.origin.as_str()).collect();
        let updated: Vec<i64> = versions.iter().map(|v| v.meta.updated_at.as_millis()).collect();
        let expires: Vec<Option<i64>> = versions.iter().map(|v| v.expires_at).collect();
        let docs: [Param<'_>; 11] = [
            (part, Type::BYTEA),
            (&table, Type::TEXT),
            (&pk, Type::TEXT),
            (&sks, Type::TEXT_ARRAY),
            (&bodies, Type::TEXT_ARRAY),
            (&etags, Type::TEXT_ARRAY),
            (&millis, Type::INT8_ARRAY),
            (&counters, Type::INT8_ARRAY),
            (&origins, Type::TEXT_ARRAY),
            (&updated, Type::INT8_ARRAY),
            (&expires, Type::INT8_ARRAY),
        ];

        let entries: Vec<(&str, &IndexKey)> = versions.iter().flat_map(|v| v.indexes.iter().map(|i| (v.sk.as_str(), i))).collect();
        let of: Vec<&str> = entries.iter().map(|(sk, _)| *sk).collect();
        let names: Vec<&str> = entries.iter().map(|(_, i)| i.index.as_str()).collect();
        let iparts: Vec<Vec<u8>> = entries.iter().map(|(_, i)| index_part(table, &i.index, &i.pk)).collect();
        let ipks: Vec<&str> = entries.iter().map(|(_, i)| i.pk.as_str()).collect();
        let isks: Vec<&str> = entries.iter().map(|(_, i)| i.sk.as_str()).collect();
        let idx: [Param<'_>; 6] = [
            (part, Type::BYTEA),
            (&of, Type::TEXT_ARRAY),
            (&names, Type::TEXT_ARRAY),
            (&iparts, Type::BYTEA_ARRAY),
            (&ipks, Type::TEXT_ARRAY),
            (&isks, Type::TEXT_ARRAY),
        ];

        let metas = versions.iter().map(|v| serde_json::to_string(&v.meta)).collect::<std::result::Result<Vec<_>, _>>()?;
        let changes: [Param<'_>; 6] = [
            (part, Type::BYTEA),
            (&table, Type::TEXT),
            (&pk, Type::TEXT),
            (&sks, Type::TEXT_ARRAY),
            (&bodies, Type::TEXT_ARRAY),
            (&metas, Type::TEXT_ARRAY),
        ];
        // the database knows who wants them: a newer version of the app can have handlers that this one hasn't
        let change = format!(
            "WITH new AS (
               INSERT INTO changes (part, tbl, pk, sk, body, meta)
               SELECT $1, $2, $3, v.sk, v.body, v.meta
               FROM unnest($4::text[], $5::text[], $6::text[]) WITH ORDINALITY AS v (sk, body, meta, n)
               WHERE EXISTS (SELECT 1 FROM handlers WHERE kind = 'change' AND target = $2) ORDER BY v.n RETURNING 1)
             INSERT INTO feeds (part, tbl, free_at) SELECT $1, $2, {} WHERE EXISTS (SELECT 1 FROM new) ON CONFLICT DO NOTHING RETURNING 1",
            self.db.sql_now()
        );

        let keys = docs_keys(part, &sks);
        // sent together, and run in this order
        let (docs, old, idx, changes) = futures::join!(
            tx.query(
                "INSERT INTO docs (part, tbl, pk, sk, body, etag, hlc_ms, hlc_c, origin, updated_at, deleted, expires_at)
                 SELECT $1, $2, $3, v.sk, v.body, v.etag, v.ms, v.c, v.origin, v.updated, v.body IS NULL, v.expires
                 FROM unnest($4::text[], $5::text[], $6::text[], $7::bigint[], $8::bigint[], $9::text[], $10::bigint[], $11::bigint[])
                   AS v (sk, body, etag, ms, c, origin, updated, expires)
                 ON CONFLICT (part, sk) DO UPDATE SET body = excluded.body, etag = excluded.etag, hlc_ms = excluded.hlc_ms,
                   hlc_c = excluded.hlc_c, origin = excluded.origin, updated_at = excluded.updated_at,
                   deleted = excluded.deleted, expires_at = excluded.expires_at",
                &docs
            ),
            tx.query("DELETE FROM idx WHERE part = $1 AND sk = ANY($2)", &keys),
            async {
                if entries.is_empty() {
                    return Ok(Vec::new());
                }
                let sql = "INSERT INTO idx (part, sk, name, ipart, ipk, isk)
                           SELECT $1, v.* FROM unnest($2::text[], $3::text[], $4::bytea[], $5::text[], $6::text[]) AS v";
                tx.query(sql, &idx).await
            },
            tx.query(&change, &changes),
        );
        // whoever works on the partition already finds these too
        if !docs.and(old).and(idx).and(changes)?.is_empty() {
            tx.leaves_work();
        }
        Ok(())
    }

    /// Writes to one partition, all or nothing. Returns the stored bodies too.
    async fn commit(&self, ops: Vec<WriteOp>) -> Result<Vec<(Meta, Option<String>)>> {
        let Some(first) = ops.first() else { return Ok(Vec::new()) };
        if ops.iter().any(|o| o.table != first.table || o.pk != first.pk) {
            return Err(Error::invalid("a batch must stay within one partition of one table"));
        }
        let (table, pk) = (first.table.clone(), first.pk.clone());
        let part = part(&[&table], &pk);
        let sks: Vec<&str> = ops.iter().map(|o| o.sk.as_str()).collect();
        if sks.iter().collect::<HashSet<_>>().len() < sks.len() {
            return Err(Error::invalid("a batch writes each document once"));
        }
        let tx = self.db.begin().await?;
        let done = async {
            let mut found = self.lock(&tx, &part, sks).await?;
            let (mut out, mut versions, mut size) = (Vec::with_capacity(ops.len()), Vec::with_capacity(ops.len()), BatchSize::default());
            for op in &ops {
                let old = found.remove(&op.sk);
                let (version, live) = old.map_or((Hlc::default(), None), |f| (f.version.0, f.live));
                let (etag, live) = live.map_or((None, None), |(e, l)| (Some(e), Some(l)));
                check(op, etag.as_deref())?;
                let op = op.resolve(live)?;
                if ops.len() > 1 {
                    size.add(&op)?;
                }
                let (now, version) = (self.db.now(), self.next_version(version));
                let body = match &op.kind {
                    WriteKind::Put(v) => Some(serde_json::to_string(v)?),
                    _ => None,
                };
                let deleted = body.is_none();
                let meta = Meta {
                    etag: format!("{}-{}", version.millis, version.counter),
                    version,
                    origin: self.region.clone(),
                    updated_at: now,
                    deleted,
                    trace: op.trace,
                };
                out.push((meta.clone(), body.clone()));
                // nothing to delete: no new version, no change
                if deleted && etag.is_none() {
                    continue;
                }
                let indexes = if deleted { Vec::new() } else { op.indexes };
                let expires_at = if deleted { Some(now + TOMBSTONE_TTL) } else { op.expires_at };
                versions.push(Version { sk: op.sk, body, meta, indexes, expires_at: expires_at.map(Timestamp::as_millis) });
            }
            self.store(&tx, &table, &pk, &part, &versions).await?;
            Ok(out)
        };
        let done = done.await;
        tx.end(done).await
    }

    /// Removes expired documents and tombstones. Returns how many; if that is `limit`, there may be more.
    pub async fn purge_expired(&self, limit: u32) -> Result<usize> {
        // not those somebody is writing to
        let sql = format!(
            "DELETE FROM docs USING (SELECT part, sk FROM docs WHERE expires_at <= {} LIMIT {limit} FOR UPDATE SKIP LOCKED) old
             WHERE docs.part = old.part AND docs.sk = old.sk RETURNING 1",
            self.db.sql_now()
        );
        Ok(self.db.query(&sql, &[]).await?.len())
    }
}

fn index_part(table: &str, index: &str, pk: &str) -> Vec<u8> {
    part(&[table, index], pk)
}

fn docs_keys<'a>(part: &'a Vec<u8>, sks: &'a Vec<&'a str>) -> [Param<'a>; 2] {
    [(part, Type::BYTEA), (sks, Type::TEXT_ARRAY)]
}

fn check(op: &WriteOp, live: Option<&str>) -> Result<()> {
    let what = || format!("{} {}/{}", op.table, op.pk, op.sk);
    match &op.condition {
        Condition::NotExists if live.is_some() => Err(Error::conflict(format!("{} already exists", what()))),
        Condition::Exists if live.is_none() => Err(Error::not_found(format!("{} not found", what()))),
        Condition::Etag(e) if live != Some(e) => Err(Error::precondition_failed(format!("{} changed since it was read", what()))),
        _ => Ok(()),
    }
}

#[async_trait]
impl DocStore for PgDocs {
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        Ok(self.get_many(table, &[(pk.to_owned(), sk.to_owned())]).await?.pop().flatten())
    }

    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        let parts: Vec<Vec<u8>> = keys.iter().map(|(pk, _)| part(&[table], pk)).collect();
        let sks: Vec<&str> = keys.iter().map(|(_, sk)| sk.as_str()).collect();
        let sql = format!(
            "SELECT {COLS}, k.n FROM unnest($1::bytea[], $2::text[]) WITH ORDINALITY AS k (part, sk, n)
             JOIN docs d ON d.part = k.part AND d.sk = k.sk
             WHERE NOT d.deleted AND (d.expires_at IS NULL OR d.expires_at > {})",
            self.db.sql_now()
        );
        let mut out = vec![None; keys.len()];
        for r in self.db.query(&sql, &[(&parts, Type::BYTEA_ARRAY), (&sks, Type::TEXT_ARRAY)]).await? {
            out[r.get::<_, i64>(9) as usize - 1] = Some(doc(&r)?);
        }
        Ok(out)
    }

    async fn write(&self, op: WriteOp) -> Result<Meta> {
        let mut done = self.commit(vec![op]).await?;
        Ok(done.remove(0).0)
    }

    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        Ok(self.commit(ops).await?.into_iter().map(|(m, _)| m).collect())
    }

    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        let (table, pk, sk, trace) = (op.table.clone(), op.pk.clone(), op.sk.clone(), op.trace.clone());
        let kind = WriteKind::Patch { patch: op, or_insert: None };
        let write = WriteOp { table, pk: pk.clone(), sk: sk.clone(), kind, condition: Condition::None, indexes: Vec::new(), expires_at: None, trace };
        let (meta, body) = self.commit(vec![write]).await?.remove(0);
        let body = body.map(|b| serde_json::from_str(&b)).transpose()?;
        Ok(StoredDoc { pk, sk, body, meta })
    }

    async fn apply_replicated(&self, w: ReplicatedWrite) -> Result<bool> {
        {
            let mut h = self.hlc.lock().unwrap_or_else(|p| p.into_inner());
            *h = h.observe(w.meta.version);
        }
        let part = part(&[&w.table], &w.pk);
        let tx = self.db.begin().await?;
        let done = async {
            let stored = self.lock(&tx, &part, vec![&w.sk]).await?.remove(&w.sk).map(|f| f.version);
            if stored.is_some_and(|v| (w.meta.version, w.meta.origin.clone()) <= v) {
                return Ok(false);
            }
            let body = w.body.as_ref().filter(|_| !w.meta.deleted).map(serde_json::to_string).transpose()?;
            let deleted = body.is_none();
            let expires_at = if deleted { Some(w.meta.updated_at + TOMBSTONE_TTL) } else { w.expires_at };
            let version = Version {
                sk: w.sk.clone(),
                body,
                meta: Meta { deleted, ..w.meta.clone() },
                indexes: if deleted { Vec::new() } else { w.indexes.clone() },
                expires_at: expires_at.map(Timestamp::as_millis),
            };
            self.store(&tx, &w.table, &w.pk, &part, &[version]).await?;
            Ok(true)
        };
        let done = done.await;
        tx.end(done).await
    }

    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        let (dir, cmp) = if q.descending { ("DESC", "<") } else { ("ASC", ">") };
        let limit = q.limit.max(1);
        let (from, place, sort, order, cursor_parts) = match &q.index {
            None => ("docs d WHERE d.part = $1", part(&[&q.table], &q.pk), "d.sk", format!("d.sk {dir}"), 1),
            Some(index) => (
                "idx i JOIN docs d ON d.part = i.part AND d.sk = i.sk WHERE i.ipart = $1",
                index_part(&q.table, index, &q.pk),
                "i.isk",
                format!("i.isk {dir}, i.part {dir}, i.sk {dir}"),
                3,
            ),
        };
        let mut sql = format!("SELECT {COLS}, d.part, {sort} FROM {from} AND NOT d.deleted AND (d.expires_at IS NULL OR d.expires_at > {})", self.db.sql_now());
        let mut args: Vec<String> = Vec::new();
        // `$1` is the partition
        let mut arg = |v: &str| {
            args.push(v.to_owned());
            format!("${}", args.len() + 1)
        };
        match &q.sort {
            None => {}
            Some(SortKey::Eq(v)) => sql += &format!(" AND {sort} = {}", arg(v)),
            Some(SortKey::Lt(v)) => sql += &format!(" AND {sort} < {}", arg(v)),
            Some(SortKey::Le(v)) => sql += &format!(" AND {sort} <= {}", arg(v)),
            Some(SortKey::Gt(v)) => sql += &format!(" AND {sort} > {}", arg(v)),
            Some(SortKey::Ge(v)) => sql += &format!(" AND {sort} >= {}", arg(v)),
            Some(SortKey::Between(a, b)) => sql += &format!(" AND {sort} >= {} AND {sort} <= {}", arg(a), arg(b)),
            Some(SortKey::BeginsWith(p)) => {
                sql += &format!(" AND {sort} >= {}", arg(p));
                if let Some(end) = after_prefix(p) {
                    sql += &format!(" AND {sort} < {}", arg(&end));
                }
            }
        }
        if let Some(c) = &q.cursor {
            let parts = decode_cursor(c, cursor_parts)?;
            sql += &match &parts[..] {
                [isk, part, sk] => format!(" AND (i.isk, i.part, i.sk) {cmp} ({}, decode({}, 'hex'), {})", arg(isk), arg(part), arg(sk)),
                _ => format!(" AND d.sk {cmp} {}", arg(&parts[0])),
            };
        }
        sql += &format!(" ORDER BY {order} LIMIT {}", limit + 1);
        let params: Vec<Param<'_>> = std::iter::once((&place as _, Type::BYTEA)).chain(args.iter().map(|a| (a as _, Type::TEXT))).collect();
        let rows = self.db.query(&sql, &params).await?;
        let items = rows.iter().take(limit).map(doc).collect::<Result<Vec<_>>>()?;
        let cursor = match (rows.len() > limit, rows.get(limit - 1)) {
            (true, Some(last)) if cursor_parts == 3 => Some(encode_cursor(&[last.get(10), &hex(last.get(9)), last.get(1)])?),
            (true, Some(last)) => Some(encode_cursor(&[last.get(1)])?),
            _ => None,
        };
        Ok(QueryPage { items, cursor })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_end() {
        assert_eq!(after_prefix("ab").as_deref(), Some("ac"));
        assert_eq!(after_prefix("a\u{10ffff}").as_deref(), Some("b"));
        // there are no characters between these two
        assert_eq!(after_prefix("\u{d7ff}").as_deref(), Some("\u{e000}"));
        assert_eq!(after_prefix("\u{10ffff}"), None);
        assert_eq!(after_prefix(""), None);
    }

    #[test]
    fn cursors() {
        assert_eq!(decode_cursor(&encode_cursor(&["a", "ü"]).unwrap(), 2).unwrap(), ["a", "ü"]);
        for bad in ["x", "é1", "00", &encode_cursor(&["a"]).unwrap()] {
            assert!(decode_cursor(bad, 2).is_err(), "{bad}");
        }
        for (part, ok) in [("00ff", true), ("0", false), ("zz", false), ("+1", false), ("", true)] {
            assert_eq!(decode_cursor(&encode_cursor(&["a", part, "b"]).unwrap(), 3).is_ok(), ok, "{part}");
        }
        assert!(decode_cursor(&encode_cursor(&["a\0"]).unwrap(), 1).is_err());
    }
}
