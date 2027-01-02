//! Blob storage by logical bucket name: `ctx.bucket::<Invoices>()`.

use crate::error::{Error, Result};
use crate::limits::MAX_PRESIGN_EXPIRY;
use crate::names::validate_blob_key;
use crate::BoxFuture;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use crate::time::Timestamp;
use crate::hand_over::UploadLinks;
use crate::upload::{UploadAt, UploadPart};
use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

/// A bucket declared in code. Implement it with `#[derive(Bucket)]`:
///
/// ```ignore
/// #[derive(Bucket)]
/// #[bucket(name = "invoices", replicate = true)]
/// pub struct Invoices;
/// ```
pub trait Bucket: Send + Sync + 'static {
    /// Logical bucket name.
    const NAME: &'static str;
    fn descriptor() -> BucketDescriptor;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BucketDescriptor {
    pub name: &'static str,
    pub replicate: bool,
}

/// A portable pointer to a blob: logical bucket plus key, valid in every region.
/// Store it in documents; never store presigned URLs.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(description = "A file in a bucket"))]
pub struct BlobRef {
    pub bucket: String,
    pub key: String,
}

/// A blob's contents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blob {
    pub bytes: Bytes,
    pub content_type: Option<String>,
    pub etag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobInfo {
    pub key: String,
    pub size: u64,
    pub etag: String,
    pub content_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobList {
    pub items: Vec<BlobInfo>,
    pub cursor: Option<String>,
}

/// Part of a blob, by byte offsets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// From `start` up to `end` (exclusive), or to the end of the blob. A range that runs past
    /// the end is cut short; one that starts at or past the end fails with `Invalid`.
    From { start: u64, end: Option<u64> },
    /// The last `n` bytes (the whole blob if it is shorter; `Invalid` for an empty blob).
    Last(u64),
}

/// Part of a blob's contents, from [`BucketHandle::get_range`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobRange {
    pub bytes: Bytes,
    /// Offset of the first returned byte within the blob.
    pub start: u64,
    /// Size of the whole blob.
    pub total_size: u64,
    pub content_type: Option<String>,
    pub etag: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresignMethod {
    Get,
    Put,
}

/// A request a client can make directly against blob storage, without credentials.
/// Clients replay it exactly: method, URL and every header. Providers differ in what they
/// need (Azure Blob Storage requires `x-ms-blob-type: BlockBlob` on uploads, for example),
/// so app and client code never build these requests themselves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresignedRequest {
    pub method: String,
    pub url: String,
    /// Headers the client must send, in addition to its own `content-type` and body.
    pub headers: BTreeMap<String, String>,
    pub expires_at: Timestamp,
}

/// Contract for blob store adapters.
#[async_trait]
pub trait BlobStore: Send + Sync {
    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<BlobInfo>;
    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>>;
    /// A blob's size, etag and content type without its contents.
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>>;
    /// Part of a blob (an HTTP `Range` read on every provider); see [`ByteRange`] for the rules.
    /// The core never passes an empty range.
    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>>;
    async fn delete(&self, bucket: &str, key: &str) -> Result<()>;
    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList>;
    /// A presigned GET must work as a plain GET with no extra headers (so it can be a redirect
    /// target), and must honour a `Range` header the client adds.
    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest>;

    // Uploads in parts (see `crate::upload`). The core checks numbers, sizes and that no part is missing.
    // Once an upload is complete, aborted or expired, all of these fail with `NotFound` (`UploadAt::gone`).

    /// Starts an upload and returns its id. The file doesn't change before `complete_upload`.
    async fn create_upload(&self, bucket: &str, key: &str, content_type: Option<String>) -> Result<String>;
    /// Stores a part, or replaces it.
    async fn put_part(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()>;
    /// A request that does what `put_part` does. It needs no answer of the client's to be reported back.
    async fn presign_part(&self, at: UploadAt<'_>, number: u32, expires_in: Duration) -> Result<PresignedRequest>;
    /// Every part that has arrived, in any order.
    async fn parts(&self, at: UploadAt<'_>) -> Result<Vec<UploadPart>>;
    /// Makes the file out of `parts`, which are in order and came from [`BlobStore::parts`].
    async fn complete_upload(&self, at: UploadAt<'_>, parts: &[UploadPart]) -> Result<()>;
    async fn abort_upload(&self, at: UploadAt<'_>) -> Result<()>;
    /// Links with which somebody else finishes or gives up an upload of up to `parts` parts (see [`crate::hand_over`]).
    async fn presign_end(&self, _at: UploadAt<'_>, _parts: u32, _expires_in: Duration) -> Result<UploadLinks> {
        Err(Error::internal("this storage can't hand over uploads"))
    }
}

/// Something that names a blob in a bucket: a key, or a [`BlobRef`] to that bucket.
pub trait BlobKey {
    fn blob_key(&self, bucket: &str) -> Result<String>;
}
impl BlobKey for str {
    fn blob_key(&self, _: &str) -> Result<String> {
        validate_blob_key(self).map_err(Error::invalid)?;
        Ok(self.to_owned())
    }
}
impl BlobKey for String {
    fn blob_key(&self, b: &str) -> Result<String> {
        self.as_str().blob_key(b)
    }
}
impl BlobKey for BlobRef {
    fn blob_key(&self, bucket: &str) -> Result<String> {
        if self.bucket != bucket {
            return Err(Error::invalid(format!(
                "blob ref points to bucket `{}`, not `{bucket}`",
                self.bucket
            )));
        }
        self.key.blob_key(bucket)
    }
}
impl<K: BlobKey + ?Sized> BlobKey for &K {
    fn blob_key(&self, bucket: &str) -> Result<String> {
        (**self).blob_key(bucket)
    }
}

/// Typed handle to one bucket.
pub struct BucketHandle<B> {
    pub(crate) store: Arc<dyn BlobStore>,
    _b: PhantomData<fn() -> B>,
}

impl<B: Bucket> BucketHandle<B> {
    #[doc(hidden)]
    pub fn new(store: Arc<dyn BlobStore>) -> Self {
        BucketHandle { store, _b: PhantomData }
    }

    /// Writes a blob; `.content_type(..)` is optional. Resolves to a [`BlobRef`].
    pub fn put(&self, key: impl Into<String>, bytes: impl Into<Bytes>) -> PutBlob<B> {
        PutBlob { store: self.store.clone(), key: key.into(), bytes: bytes.into(), content_type: None, _b: PhantomData }
    }

    /// Reads a blob; fails with `NotFound` if it does not exist.
    pub async fn get(&self, key: impl BlobKey) -> Result<Blob> {
        let key = key.blob_key(B::NAME)?;
        self.store
            .get(B::NAME, &key)
            .await?
            .ok_or_else(|| Error::not_found(format!("blob {}/{key} not found", B::NAME)))
    }

    /// Like [`BucketHandle::get`] but returns `None` when the blob does not exist.
    pub async fn try_get(&self, key: impl BlobKey) -> Result<Option<Blob>> {
        let key = key.blob_key(B::NAME)?;
        self.store.get(B::NAME, &key).await
    }

    /// A blob's size, etag and content type, or `None` if it does not exist.
    pub async fn head(&self, key: impl BlobKey) -> Result<Option<BlobInfo>> {
        let key = key.blob_key(B::NAME)?;
        self.store.head(B::NAME, &key).await
    }

    /// Part of a blob: `bucket.get_range(key, 0..4096)` or `bucket.get_range(key, 1024..)`.
    /// A range past the end is cut short; one starting at or past the end fails with `Invalid`.
    /// Fails with `NotFound` if the blob does not exist.
    pub async fn get_range(&self, key: impl BlobKey, range: impl std::ops::RangeBounds<u64>) -> Result<BlobRange> {
        use std::ops::Bound;
        let start = match range.start_bound() {
            Bound::Included(n) => *n,
            Bound::Excluded(n) => n.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(n) => Some(n.saturating_add(1)),
            Bound::Excluded(n) => Some(*n),
            Bound::Unbounded => None,
        };
        if end.is_some_and(|e| e <= start) {
            return Err(Error::invalid(format!("empty byte range {start}..{}", end.unwrap_or(start))));
        }
        self.range(key, ByteRange::From { start, end }).await
    }

    /// The last `n` bytes of a blob (all of it if shorter), such as a file footer.
    pub async fn get_last(&self, key: impl BlobKey, n: u64) -> Result<BlobRange> {
        if n == 0 {
            return Err(Error::invalid("get_last needs at least 1 byte"));
        }
        self.range(key, ByteRange::Last(n)).await
    }

    async fn range(&self, key: impl BlobKey, range: ByteRange) -> Result<BlobRange> {
        let key = key.blob_key(B::NAME)?;
        self.store
            .get_range(B::NAME, &key, range)
            .await?
            .ok_or_else(|| Error::not_found(format!("blob {}/{key} not found", B::NAME)))
    }

    /// Deletes a blob if it exists.
    pub async fn delete(&self, key: impl BlobKey) -> Result<()> {
        let key = key.blob_key(B::NAME)?;
        self.store.delete(B::NAME, &key).await
    }

    /// Lists blobs whose key starts with `prefix`, one page at a time.
    pub async fn list(&self, prefix: &str, cursor: Option<String>) -> Result<BlobList> {
        self.store.list(B::NAME, prefix, cursor, 1000).await
    }

    /// A short-lived URL that downloads the blob with a plain GET, on every provider,
    /// so it works as a redirect target or a link.
    pub async fn presign_get(&self, key: impl BlobKey, expires_in: Duration) -> Result<String> {
        let key = key.blob_key(B::NAME)?;
        check_expiry(expires_in)?;
        let req = self.store.presign(B::NAME, &key, PresignMethod::Get, expires_in).await?;
        if req.method != "GET" || !req.headers.is_empty() {
            return Err(Error::internal("adapter returned a presigned GET that needs extra headers; that is not portable"));
        }
        Ok(req.url)
    }

    /// A short-lived upload request a client replays as-is (method, URL and headers) to upload
    /// directly to storage, avoiding the 6 MB body limit. Serialize it and send it to the client.
    /// For files over 100 MB, or over bad connections, see [`crate::upload`].
    pub async fn presign_put(&self, key: impl BlobKey, expires_in: Duration) -> Result<PresignedRequest> {
        let key = key.blob_key(B::NAME)?;
        check_expiry(expires_in)?;
        self.store.presign(B::NAME, &key, PresignMethod::Put, expires_in).await
    }
}

pub(crate) fn check_expiry(d: Duration) -> Result<()> {
    if d.is_zero() || d > MAX_PRESIGN_EXPIRY {
        return Err(Error::invalid("presigned URL expiry must be between 1 second and 7 days"));
    }
    Ok(())
}

/// Builder returned by [`BucketHandle::put`].
pub struct PutBlob<B> {
    store: Arc<dyn BlobStore>,
    key: String,
    bytes: Bytes,
    content_type: Option<String>,
    _b: PhantomData<fn() -> B>,
}

impl<B: Bucket> PutBlob<B> {
    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }
}

impl<B: Bucket> IntoFuture for PutBlob<B> {
    type Output = Result<BlobRef>;
    type IntoFuture = BoxFuture<'static, Result<BlobRef>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            validate_blob_key(&self.key).map_err(Error::invalid)?;
            self.store.put(B::NAME, &self.key, self.bytes, self.content_type).await?;
            Ok(BlobRef { bucket: B::NAME.to_owned(), key: self.key })
        })
    }
}

impl ByteRange {
    /// The byte offsets `[start, end)` this range covers in a blob of `size` bytes, or `Invalid`
    /// if it starts at or past the end. For adapters that slice the blob themselves.
    pub fn resolve(self, size: u64) -> Result<(u64, u64)> {
        match self {
            ByteRange::From { start, end } => {
                if start >= size {
                    return Err(Error::invalid(format!("byte range starts at {start}, past the end of a {size}-byte blob")));
                }
                Ok((start, end.map_or(size, |e| e.min(size))))
            }
            ByteRange::Last(_) if size == 0 => Err(Error::invalid("a suffix range of an empty blob")),
            ByteRange::Last(n) => Ok((size.saturating_sub(n), size)),
        }
    }

    /// The HTTP `Range` header value (`bytes=0-99`, `bytes=100-`, `bytes=-512`).
    pub fn header_value(self) -> String {
        match self {
            ByteRange::From { start, end: Some(end) } => format!("bytes={start}-{}", end.saturating_sub(1)),
            ByteRange::From { start, end: None } => format!("bytes={start}-"),
            ByteRange::Last(n) => format!("bytes=-{n}"),
        }
    }
}

#[cfg(test)]
mod range_tests {
    use super::ByteRange;

    #[test]
    fn resolve() {
        let r = |start, end| ByteRange::From { start, end };
        assert_eq!(r(0, Some(10)).resolve(100).unwrap(), (0, 10));
        assert_eq!(r(90, Some(200)).resolve(100).unwrap(), (90, 100), "cut short");
        assert_eq!(r(10, None).resolve(100).unwrap(), (10, 100));
        assert!(r(100, None).resolve(100).is_err(), "starts at the end");
        assert!(r(0, None).resolve(0).is_err(), "empty blob");
        assert_eq!(ByteRange::Last(10).resolve(100).unwrap(), (90, 100));
        assert_eq!(ByteRange::Last(500).resolve(100).unwrap(), (0, 100));
        assert!(ByteRange::Last(5).resolve(0).is_err(), "nothing to read in an empty blob");
        assert_eq!(r(0, Some(100)).header_value(), "bytes=0-99");
        assert_eq!(ByteRange::Last(512).header_value(), "bytes=-512");
    }
}
