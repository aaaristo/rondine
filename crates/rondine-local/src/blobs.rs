use crate::clock::Clock;
use crate::db::{hex, lock, sql, Db};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::blob::{Blob, BlobInfo, BlobList, BlobRange, BlobStore, ByteRange, PresignMethod, PresignedRequest};
use rondine::limits::UPLOAD_TTL;
use rondine::hand_over::{Finish, UploadLinks};
use rondine::upload::{UploadAt, UploadPart};
use rondine::{Error, Result, Timestamp};
use hmac::{Hmac, Mac};
use rusqlite::{params, OptionalExtension};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::RwLock;
use std::time::Duration;

/// Signs and checks presigned URLs served by the local HTTP server.
pub struct Presigner {
    secret: Vec<u8>,
    base_url: RwLock<String>,
}

impl Presigner {
    pub fn new(secret: Vec<u8>, base_url: String) -> Self {
        Presigner { secret, base_url: RwLock::new(base_url) }
    }

    pub fn set_base_url(&self, url: String) {
        *self.base_url.write().unwrap_or_else(|p| p.into_inner()) = url;
    }

    /// The path and query of a URL that this process serves itself.
    pub fn own_path(&self, url: &str) -> Option<String> {
        let base = self.base_url.read().unwrap_or_else(|p| p.into_inner());
        url.strip_prefix(base.as_str()).filter(|p| p.starts_with(crate::serve::BLOB_PREFIX)).map(str::to_owned)
    }

    fn mac(&self, method: &str, bucket: &str, key: &str, exp: i64) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.secret).expect("HMAC accepts any key length");
        mac.update(format!("{method}\n{bucket}\n{key}\n{exp}").as_bytes());
        mac
    }

    pub fn url(&self, method: &str, bucket: &str, key: &str, exp: i64) -> String {
        let sig = hex(&self.mac(method, bucket, key, exp).finalize().into_bytes());
        let base = self.base_url.read().unwrap_or_else(|p| p.into_inner()).clone();
        format!("{base}/_rondine/blobs/{bucket}/{}?method={method}&exp={exp}&sig={sig}", encode_key(key))
    }

    /// Allows one part of one upload. What is signed can't be a method, so no other URL has this signature.
    pub fn part_url(&self, at: UploadAt<'_>, number: u32, exp: i64) -> String {
        let url = self.url("PUT", at.bucket, at.key, exp);
        let sig = hex(&self.mac(&part_scope(at.id, number), at.bucket, at.key, exp).finalize().into_bytes());
        let base = url.split('?').next().unwrap_or_default();
        format!("{base}?method=PUT&exp={exp}&upload={}&part={number}&sig={sig}", at.id)
    }

    /// Allows to finish (`POST`) or give up (`DELETE`) one upload.
    fn end_url(&self, at: UploadAt<'_>, method: &str, exp: i64) -> String {
        let url = self.url(method, at.bucket, at.key, exp);
        let sig = hex(&self.mac(&end_scope(at.id, method), at.bucket, at.key, exp).finalize().into_bytes());
        format!("{}?method={method}&exp={exp}&upload={}&sig={sig}", url.split('?').next().unwrap_or_default(), at.id)
    }

    pub fn verify(&self, method: &str, bucket: &str, key: &str, exp: i64, sig: &str, now: Timestamp) -> bool {
        let Some(sig) = crate::db::unhex(sig) else { return false };
        exp > now.as_millis() && self.mac(method, bucket, key, exp).verify_slice(&sig).is_ok()
    }
}

/// What the signature of a part's URL covers in place of the method.
pub fn part_scope(upload: &str, number: u32) -> String {
    format!("PUT part {number} of {upload}")
}

/// What the signature of a URL that ends an upload covers in place of the method.
pub fn end_scope(upload: &str, method: &str) -> String {
    format!("{method} upload {upload}")
}

fn encode_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for b in key.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~/".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Blob metadata in SQLite; bytes on the filesystem, or in SQLite in memory mode.
pub struct SqliteBlobStore {
    db: Db,
    dir: Option<PathBuf>,
    clock: Clock,
    pub presigner: Presigner,
    /// Who wants to know about new files.
    on_upload: Vec<rondine::app::UploadHandlerDef>,
}

impl SqliteBlobStore {
    pub fn new(db: Db, dir: Option<PathBuf>, clock: Clock, presigner: Presigner, on_upload: Vec<rondine::app::UploadHandlerDef>) -> Self {
        SqliteBlobStore { db, dir, clock, presigner, on_upload }
    }

    fn path(&self, bucket: &str, key: &str) -> Option<PathBuf> {
        // keys are validated by the core: no `..`, no leading `/`, no backslashes
        self.dir.as_ref().map(|d| d.join(bucket).join(key))
    }
}

impl SqliteBlobStore {
    fn check_upload(conn: &rusqlite::Connection, at: UploadAt<'_>) -> Result<Option<String>> {
        conn.query_row("SELECT content_type FROM uploads WHERE id = ?1 AND bucket = ?2 AND key = ?3", params![at.id, at.bucket, at.key], |r| r.get(0))
            .optional()
            .map_err(sql)?
            .ok_or_else(|| at.gone())
    }

    fn drop_upload(conn: &rusqlite::Connection, id: &str) -> Result<()> {
        conn.execute("DELETE FROM upload_parts WHERE upload = ?1", params![id]).map_err(sql)?;
        conn.execute("DELETE FROM uploads WHERE id = ?1", params![id]).map_err(sql)?;
        Ok(())
    }

    /// `record`: append to the blob outbox so the change replicates (false for replicated writes).
    pub fn put_inner(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>, record: bool) -> Result<BlobInfo> {
        let etag = hex(&Sha256::digest(&bytes))[..32].to_owned();
        let mut data = None;
        let mut written = None;
        match (self.path(bucket, key), &self.dir) {
            (Some(p), Some(dir)) => {
                if let Some(parent) = p.parent() {
                    std::fs::create_dir_all(parent).map_err(io)?;
                }
                // somebody may be reading the file: it is replaced as a whole. No bucket has a name like this folder's
                let tmp = dir.join(".new");
                std::fs::create_dir_all(&tmp).map_err(io)?;
                static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                let tmp = tmp.join(format!("{}-{}", std::process::id(), NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)));
                std::fs::write(&tmp, &bytes).map_err(io)?;
                written = Some((tmp, p));
            }
            _ => data = Some(bytes.to_vec()),
        }
        let conn = lock(&self.db);
        if let Some((tmp, p)) = written {
            std::fs::rename(&tmp, &p).inspect_err(|_| drop(std::fs::remove_file(&tmp))).map_err(io)?;
        }
        conn
            .execute(
                "INSERT INTO blobs (bucket, key, size, etag, content_type, updated_at, data) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT (bucket, key) DO UPDATE SET size = excluded.size, etag = excluded.etag,
                   content_type = excluded.content_type, updated_at = excluded.updated_at, data = excluded.data",
                params![bucket, key, bytes.len() as i64, etag, content_type, self.clock.now().as_millis(), data],
            )
            .map_err(sql)?;
        if record {
            conn.execute("INSERT INTO blob_changes (bucket, key, deleted) VALUES (?1, ?2, 0)", params![bucket, key])
                .map_err(sql)?;
            if self.on_upload.iter().any(|h| h.wants(bucket, key)) {
                let file = rondine::BlobRef { bucket: bucket.to_owned(), key: key.to_owned() };
                crate::queue::enqueue(&conn, self.clock.now(), rondine::arrivals::QUEUE, &rondine::arrivals::message(&[file]), Duration::ZERO)?;
            }
        }
        Ok(BlobInfo { key: key.to_owned(), size: bytes.len() as u64, etag, content_type })
    }

    pub fn delete_inner(&self, bucket: &str, key: &str, record: bool) -> Result<()> {
        {
            let conn = lock(&self.db);
            conn.execute("DELETE FROM blobs WHERE bucket = ?1 AND key = ?2", params![bucket, key]).map_err(sql)?;
            if record {
                conn.execute("INSERT INTO blob_changes (bucket, key, deleted) VALUES (?1, ?2, 1)", params![bucket, key])
                    .map_err(sql)?;
            }
        }
        if let Some(p) = self.path(bucket, key) {
            match std::fs::remove_file(&p) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io(e)),
            }
        }
        Ok(())
    }

}

fn io(e: std::io::Error) -> Error {
    Error::internal(format!("blob file: {e}"))
}

#[async_trait]
impl BlobStore for SqliteBlobStore {
    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<BlobInfo> {
        self.put_inner(bucket, key, bytes, content_type, true)
    }

    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>> {
        let row: Option<(String, Option<String>, Option<Vec<u8>>)> = lock(&self.db)
            .query_row(
                "SELECT etag, content_type, data FROM blobs WHERE bucket = ?1 AND key = ?2",
                params![bucket, key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(sql)?;
        let Some((etag, content_type, data)) = row else { return Ok(None) };
        let bytes = match (data, self.path(bucket, key)) {
            (Some(d), _) => Bytes::from(d),
            (None, Some(p)) => match std::fs::read(&p) {
                Ok(d) => Bytes::from(d),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(io(e)),
            },
            (None, None) => return Ok(None),
        };
        Ok(Some(Blob { bytes, content_type, etag }))
    }

    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        lock(&self.db)
            .query_row(
                "SELECT key, size, etag, content_type FROM blobs WHERE bucket = ?1 AND key = ?2",
                params![bucket, key],
                |r| Ok(BlobInfo { key: r.get(0)?, size: r.get::<_, i64>(1)? as u64, etag: r.get(2)?, content_type: r.get(3)? }),
            )
            .optional()
            .map_err(sql)
    }

    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>> {
        let Some(blob) = self.get(bucket, key).await? else { return Ok(None) };
        let total = blob.bytes.len() as u64;
        let (start, end) = range.resolve(total)?;
        Ok(Some(BlobRange {
            bytes: blob.bytes.slice(start as usize..end as usize),
            start,
            total_size: total,
            content_type: blob.content_type,
            etag: blob.etag,
        }))
    }

    async fn delete(&self, bucket: &str, key: &str) -> Result<()> {
        self.delete_inner(bucket, key, true)
    }

    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        let limit = limit.clamp(1, 1000);
        let after = cursor.unwrap_or_default();
        let conn = lock(&self.db);
        let mut stmt = conn
            .prepare(
                "SELECT key, size, etag, content_type FROM blobs
                 WHERE bucket = ?1 AND substr(key, 1, length(?2)) = ?2 AND key > ?3
                 ORDER BY key LIMIT ?4",
            )
            .map_err(sql)?;
        let rows = stmt
            .query_map(params![bucket, prefix, after, (limit + 1) as i64], |r| {
                Ok(BlobInfo { key: r.get(0)?, size: r.get::<_, i64>(1)? as u64, etag: r.get(2)?, content_type: r.get(3)? })
            })
            .map_err(sql)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql)?;
        let more = rows.len() > limit;
        let items: Vec<BlobInfo> = rows.into_iter().take(limit).collect();
        let cursor = if more { items.last().map(|i| i.key.clone()) } else { None };
        Ok(BlobList { items, cursor })
    }

    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest> {
        let expires_at = self.clock.now() + expires_in;
        let m = match method {
            PresignMethod::Get => "GET",
            PresignMethod::Put => "PUT",
        };
        Ok(PresignedRequest {
            method: m.to_owned(),
            url: self.presigner.url(m, bucket, key, expires_at.as_millis()),
            headers: Default::default(),
            expires_at,
        })
    }

    async fn create_upload(&self, bucket: &str, key: &str, content_type: Option<String>) -> Result<String> {
        let mut id = [0u8; 16];
        getrandom::getrandom(&mut id).map_err(|e| Error::internal(format!("no randomness: {e}")))?;
        let id = hex(&id);
        let now = self.clock.now().as_millis();
        let conn = lock(&self.db);
        let mut stmt = conn.prepare("SELECT id FROM uploads WHERE started_at < ?1").map_err(sql)?;
        let old = stmt.query_map(params![now - UPLOAD_TTL.as_millis() as i64], |r| r.get::<_, String>(0)).map_err(sql)?.collect::<rusqlite::Result<Vec<_>>>().map_err(sql)?;
        for id in old {
            Self::drop_upload(&conn, &id)?;
        }
        conn.execute("INSERT INTO uploads (id, bucket, key, content_type, started_at) VALUES (?1, ?2, ?3, ?4, ?5)", params![id, bucket, key, content_type, now]).map_err(sql)?;
        Ok(id)
    }

    async fn put_part(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()> {
        let etag = hex(&Sha256::digest(&bytes))[..32].to_owned();
        let conn = lock(&self.db);
        Self::check_upload(&conn, at)?;
        conn.execute("INSERT OR REPLACE INTO upload_parts (upload, number, etag, data) VALUES (?1, ?2, ?3, ?4)", params![at.id, number, etag, &bytes[..]]).map_err(sql)?;
        Ok(())
    }

    async fn presign_part(&self, at: UploadAt<'_>, number: u32, expires_in: Duration) -> Result<PresignedRequest> {
        let expires_at = self.clock.now() + expires_in;
        let url = self.presigner.part_url(at, number, expires_at.as_millis());
        Ok(PresignedRequest { method: "PUT".to_owned(), url, headers: Default::default(), expires_at })
    }

    async fn parts(&self, at: UploadAt<'_>) -> Result<Vec<UploadPart>> {
        let conn = lock(&self.db);
        Self::check_upload(&conn, at)?;
        let mut stmt = conn.prepare("SELECT number, length(data), etag FROM upload_parts WHERE upload = ?1 ORDER BY number").map_err(sql)?;
        let parts = stmt.query_map(params![at.id], |r| Ok(UploadPart { number: r.get(0)?, size: r.get::<_, i64>(1)? as u64, etag: r.get(2)? })).map_err(sql)?;
        parts.collect::<rusqlite::Result<Vec<_>>>().map_err(sql)
    }

    async fn complete_upload(&self, at: UploadAt<'_>, parts: &[UploadPart]) -> Result<()> {
        let mut file = Vec::with_capacity(parts.iter().map(|p| p.size as usize).sum());
        let content_type = {
            let conn = lock(&self.db);
            let content_type = Self::check_upload(&conn, at)?;
            for p in parts {
                let data: Option<Vec<u8>> = conn
                    .query_row("SELECT data FROM upload_parts WHERE upload = ?1 AND number = ?2 AND etag = ?3", params![at.id, p.number, p.etag], |r| r.get(0))
                    .optional()
                    .map_err(sql)?;
                file.extend(data.ok_or_else(|| Error::conflict(format!("part {} was replaced meanwhile", p.number)))?);
            }
            content_type
        };
        self.put_inner(at.bucket, at.key, file.into(), content_type, true)?;
        Self::drop_upload(&lock(&self.db), at.id)
    }

    async fn abort_upload(&self, at: UploadAt<'_>) -> Result<()> {
        let conn = lock(&self.db);
        Self::check_upload(&conn, at)?;
        Self::drop_upload(&conn, at.id)
    }

    async fn presign_end(&self, at: UploadAt<'_>, _: u32, expires_in: Duration) -> Result<UploadLinks> {
        let expires_at = self.clock.now() + expires_in;
        let link = |method: &str| PresignedRequest { method: method.to_owned(), url: self.presigner.end_url(at, method, expires_at.as_millis()), headers: Default::default(), expires_at };
        Ok(UploadLinks { complete: link("POST"), abort: link("DELETE"), how: Finish::Rondine })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nobody_reads_half_a_file() {
        let dir = std::env::temp_dir().join(format!("rondine-blobs-{}", std::process::id()));
        let store = SqliteBlobStore::new(crate::db::open(None).unwrap(), Some(dir.clone()), Clock::System, Presigner::new(vec![1], String::new()), Vec::new());
        let put = |b: u8| store.put_inner("files", "a/b.json", vec![b; 300_000].into(), None, false).unwrap();
        put(0);
        std::thread::scope(|s| {
            let writer = s.spawn(|| (1..200).for_each(|n| drop(put(n))));
            while !writer.is_finished() {
                let now = std::fs::read(dir.join("files/a/b.json")).unwrap();
                assert!(now.len() == 300_000 && now.iter().all(|b| *b == now[0]), "{} bytes", now.len());
            }
        });
        assert_eq!(std::fs::read_dir(dir.join(".new")).unwrap().count(), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
