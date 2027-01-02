//! Finds new files for `#[on_upload]` in a storage that doesn't report them.
//!
//! The listing of a bucket is compared with the files seen before, which are in a table. What is new gets a message, in the same
//! transaction, so a file is neither forgotten nor reported again when a process dies.
//!
//! Looking keeps an app awake, so it is only done often while files can be expected: after the app has stored one, and as long as a
//! link for an upload is valid. [`Watched`] writes that down. Otherwise once an hour, for files that somebody else puts there.

use crate::db::{lock_id, part, random, Db};
use rondine::arrivals::{message, QUEUE};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::blob::{Blob, BlobInfo, BlobList, BlobRange, BlobStore, ByteRange, PresignMethod, PresignedRequest};
use rondine::upload::{UploadAt, UploadPart};
use rondine::{App, BlobRef, Result, Ulid};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::types::Type;

/// Looks for new files in the buckets that the app has a handler for.
///
/// A file that is replaced by one with the same contents isn't new. Of several versions between two looks, only the last one is.
pub struct Uploads {
    db: Db,
    blobs: Arc<dyn BlobStore>,
    buckets: Vec<&'static str>,
}

const PAGE: usize = 1000;
/// How often to look while files are expected: at first, and later less and less, up to the second.
const OFTEN: Duration = Duration::from_secs(10);
const LESS: Duration = Duration::from_secs(300);
/// And when none are.
const SELDOM: Duration = Duration::from_secs(3600);
/// An upload that began while its link was valid may end later.
const LATE: Duration = Duration::from_secs(300);
/// A look that is going on may have missed a file that the app has just stored, so there is another one.
const AGAIN: Duration = Duration::from_secs(30);

impl Uploads {
    pub fn new(app: &App, db: Db, blobs: Arc<dyn BlobStore>) -> Self {
        let buckets: BTreeSet<&str> = app.manifest().upload_handlers.iter().map(|h| h.bucket).collect();
        Uploads { db, blobs, buckets: buckets.into_iter().collect() }
    }

    /// Call it when a process starts, before anybody can upload: the files that are already in a bucket nobody looked at aren't new.
    pub async fn start(&self) -> Result<()> {
        for bucket in &self.buckets {
            if self.db.query("SELECT 1 FROM watched WHERE bucket = $1", &[(bucket, Type::TEXT)]).await?.is_empty() {
                self.compare(bucket, false).await?;
                self.db.query("INSERT INTO watched VALUES ($1) ON CONFLICT DO NOTHING", &[(bucket, Type::TEXT)]).await?;
            }
        }
        Ok(())
    }

    /// Looks once, and puts new files into the queue. Returns how many.
    pub async fn look(&self) -> Result<usize> {
        let mut new = 0;
        for bucket in &self.buckets {
            new += self.compare(bucket, true).await?;
            self.next(bucket).await?;
        }
        Ok(new)
    }

    /// The same, but only in buckets where it is time to. `None` if it isn't in any.
    pub async fn look_if_due(&self) -> Result<Option<usize>> {
        let mut new = None;
        for bucket in &self.buckets {
            let due = format!("SELECT 1 FROM watched WHERE bucket = $1 AND look_at <= {}", self.db.sql_now());
            if !self.db.query(&due, &[(bucket, Type::TEXT)]).await?.is_empty() {
                *new.get_or_insert(0) += self.compare(bucket, true).await?;
                self.next(bucket).await?;
            }
        }
        Ok(new)
    }

    /// Says when to look again.
    async fn next(&self, bucket: &str) -> Result<()> {
        let now = self.db.sql_now();
        let (often, less, seldom) = (OFTEN.as_millis(), LESS.as_millis(), SELDOM.as_millis());
        let sql = format!(
            "UPDATE watched SET look_at = {now} + CASE WHEN until > {now} THEN least(greatest(({now} - since) / 4, {often}), {less}) ELSE {seldom} END
             WHERE bucket = $1"
        );
        self.db.query(&sql, &[(&bucket, Type::TEXT)]).await.map(drop)
    }

    async fn compare(&self, bucket: &str, report: bool) -> Result<usize> {
        let (mut new, mut after, mut cursor) = (0, None::<String>, None);
        loop {
            let page = self.blobs.list(bucket, "", cursor, PAGE).await?;
            // the listing is in the order of the keys' bytes. The last page reaches to the end
            let until = page.cursor.as_ref().and_then(|_| page.items.iter().map(|b| b.key.clone()).max());
            new += self.page(bucket, &page.items, after.as_deref(), until.as_deref(), report).await?;
            if page.cursor.is_none() {
                return Ok(new);
            }
            (after, cursor) = (until.or(after), page.cursor);
        }
    }

    /// `files` are all in `bucket` whose keys come after `after`, up to `until`.
    async fn page(&self, bucket: &str, files: &[BlobInfo], after: Option<&str>, until: Option<&str>, report: bool) -> Result<usize> {
        let keys: Vec<&str> = files.iter().map(|f| f.key.as_str()).collect();
        let etags: Vec<&str> = files.iter().map(|f| f.etag.as_str()).collect();
        let tx = self.db.begin().await?;
        let done = async {
            let lock = lock_id(&part(&["files of a bucket"], bucket));
            tx.query("SELECT pg_advisory_xact_lock($1)", &[(&lock, Type::INT8)]).await?;
            // one that comes back later is new again
            tx.query(
                "DELETE FROM files WHERE bucket = $1 AND ($2::text IS NULL OR key > $2) AND ($3::text IS NULL OR key <= $3) AND key <> ALL($4)",
                &[(&bucket, Type::TEXT), (&after, Type::TEXT), (&until, Type::TEXT), (&keys, Type::TEXT_ARRAY)],
            )
            .await?;
            let new = tx
                .query(
                    "INSERT INTO files SELECT $1, * FROM unnest($2::text[], $3::text[])
                     ON CONFLICT (bucket, key) DO UPDATE SET etag = excluded.etag WHERE files.etag <> excluded.etag RETURNING key",
                    &[(&bucket, Type::TEXT), (&keys, Type::TEXT_ARRAY), (&etags, Type::TEXT_ARRAY)],
                )
                .await?;
            if !report || new.is_empty() {
                return Ok(0);
            }
            let now = self.db.now().as_millis().max(0) as u64;
            let ids: Vec<String> = new.iter().map(|_| Ulid::from_parts(now, random()).to_string()).collect();
            let bodies: Vec<_> = new.iter().map(|r| message(&[BlobRef { bucket: bucket.to_owned(), key: r.get(0) }])).collect();
            let bodies: Vec<&[u8]> = bodies.iter().map(|b| &b[..]).collect();
            let sql = format!("INSERT INTO messages (id, queue, body, free_at) SELECT id, $1, body, {} FROM unnest($2::text[], $3::bytea[]) AS m (id, body)", self.db.sql_now());
            tx.query(&sql, &[(&QUEUE, Type::TEXT), (&ids, Type::TEXT_ARRAY), (&bodies, Type::BYTEA_ARRAY)]).await?;
            tx.leaves_work();
            Ok(new.len())
        };
        let done = done.await;
        tx.end(done).await
    }
}

/// A storage that says when new files can be expected in the buckets that the app has a handler for.
pub struct Watched {
    inner: Arc<dyn BlobStore>,
    db: Db,
    buckets: BTreeSet<&'static str>,
}

impl Watched {
    pub fn new(app: &App, db: Db, inner: Arc<dyn BlobStore>) -> Self {
        Watched { inner, db, buckets: app.manifest().upload_handlers.iter().map(|h| h.bucket).collect() }
    }

    /// The app has stored a file.
    async fn stored(&self, bucket: &str) {
        self.expect(bucket, Duration::ZERO, AGAIN).await;
    }

    /// Somebody may store one as long as a link is valid.
    async fn linked(&self, bucket: &str, valid: Duration) {
        self.expect(bucket, OFTEN, valid + LATE).await;
    }

    /// A file that is stored must not become an error because this fails: it is found within the hour.
    async fn expect(&self, bucket: &str, within: Duration, until: Duration) {
        if !self.buckets.contains(bucket) {
            return;
        }
        let now = self.db.sql_now();
        let sql = format!("UPDATE watched SET since = {now}, until = greatest(until, {now} + $2), look_at = least(look_at, {now} + $3) WHERE bucket = $1");
        let (until, within) = (until.as_millis() as i64, within.as_millis() as i64);
        match self.db.query(&sql, &[(&bucket, Type::TEXT), (&until, Type::INT8), (&within, Type::INT8)]).await {
            Ok(_) => self.db.work().notify_one(),
            Err(e) => eprintln!("rondine-postgres: could not note that `{bucket}` has a new file: {e}"),
        }
    }
}

#[async_trait]
impl BlobStore for Watched {
    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<BlobInfo> {
        let info = self.inner.put(bucket, key, bytes, content_type).await?;
        self.stored(bucket).await;
        Ok(info)
    }
    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>> {
        self.inner.get(bucket, key).await
    }
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        self.inner.head(bucket, key).await
    }
    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>> {
        self.inner.get_range(bucket, key, range).await
    }
    async fn delete(&self, bucket: &str, key: &str) -> Result<()> {
        self.inner.delete(bucket, key).await
    }
    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        self.inner.list(bucket, prefix, cursor, limit).await
    }
    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest> {
        let link = self.inner.presign(bucket, key, method, expires_in).await?;
        if !matches!(method, PresignMethod::Get) {
            self.linked(bucket, expires_in).await;
        }
        Ok(link)
    }
    async fn create_upload(&self, bucket: &str, key: &str, content_type: Option<String>) -> Result<String> {
        self.inner.create_upload(bucket, key, content_type).await
    }
    async fn put_part(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()> {
        self.inner.put_part(at, number, bytes).await
    }
    async fn presign_part(&self, at: UploadAt<'_>, number: u32, expires_in: Duration) -> Result<PresignedRequest> {
        self.inner.presign_part(at, number, expires_in).await
    }
    async fn parts(&self, at: UploadAt<'_>) -> Result<Vec<UploadPart>> {
        self.inner.parts(at).await
    }
    async fn complete_upload(&self, at: UploadAt<'_>, parts: &[UploadPart]) -> Result<()> {
        let bucket = at.bucket;
        self.inner.complete_upload(at, parts).await?;
        self.stored(bucket).await;
        Ok(())
    }
    async fn abort_upload(&self, at: UploadAt<'_>) -> Result<()> {
        self.inner.abort_upload(at).await
    }
}
