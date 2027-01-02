//! Finds new files for `#[on_upload]` in a storage that doesn't report them.
//!
//! The listing of a bucket is compared with the files seen before, which are in a table. What is new gets a message, in the same
//! transaction, so a file is neither forgotten nor reported again when a process dies.

use crate::db::{lock_id, part, random, Db};
use rondine::arrivals::{message, QUEUE};
use rondine::blob::{BlobInfo, BlobStore};
use rondine::{App, BlobRef, Result, Ulid};
use std::collections::BTreeSet;
use std::sync::Arc;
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
        }
        Ok(new)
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
            Ok(new.len())
        };
        let done = done.await;
        tx.end(done).await
    }
}
