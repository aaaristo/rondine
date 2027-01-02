//! Large files, uploaded in parts.
//!
//! Whoever has the file uploads the parts directly to storage, in any order and several at the same
//! time, and repeats only a part that failed. After a lost connection or a restart it goes on with the
//! parts that are missing. The file appears once it is complete; nobody can read half of it.
//!
//! ```ignore
//! let upload = ctx.bucket::<Videos>().upload("holiday.mov").size(bytes).start().await?;
//! uploads.put(&Pending { id, user, upload: upload.reference().clone() }).await?;
//!
//! // in other requests
//! let upload = ctx.bucket::<Videos>().resume_upload(&pending.upload)?;
//! let arrived = upload.parts().await?;                    // what the storage has, not what the client says
//! let link = upload.presign_part(3, 1.hours()).await?;    // a request the client makes as it is
//! let video: BlobRef = upload.complete().await?;          // now the file exists
//! ```
//!
//! Part 1 is the first `part_size` bytes of the file, part 2 the next, and so on: all parts have the
//! same size, except that the last one may be smaller. A part that is uploaded again replaces the one before.
//!
//! A handler that produces a large file writes it with [`BucketHandle::writer`], which needs only the
//! memory of one part:
//!
//! ```ignore
//! let mut out = ctx.bucket::<Exports>().writer("orders.jsonl").content_type("application/jsonl");
//! while let Some(line) = next_line().await? {
//!     out.write(line).await?;
//! }
//! let file: BlobRef = out.finish().await?;
//! ```
//!
//! Somebody who has no access to the bucket can finish an upload with [`StartUpload::hand_over`], see
//! [`crate::hand_over`].
//!
//! An upload that nobody completes or aborts is deleted by the cloud after [`UPLOAD_TTL`]. Until then its
//! parts cost storage, although no list shows them. One key should have one upload at a time: on Azure,
//! completing one, or a `put` of the same key, discards the parts of the others.

use crate::blob::{check_expiry, BlobRef, BlobStore, Bucket, BucketHandle, PresignedRequest};
use crate::error::{Error, Result};
use crate::limits::{MAX_PARTS, MAX_PART_BYTES, MAX_UPLOAD_BYTES, MIN_PART_BYTES, UPLOAD_TTL};
use crate::names::validate_blob_key;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

pub(crate) const MIB: u64 = 1024 * 1024;
/// The size of a part when the app doesn't choose one, unless a larger file needs larger parts.
const DEFAULT_PART_BYTES: u64 = 16 * MIB;

/// Everything needed to go on with an upload. Store it in a document, together with whose upload it is.
/// Don't take it back from a client: it says which file is written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadRef {
    pub bucket: String,
    pub key: String,
    /// The storage's own name for this upload.
    pub id: String,
    pub part_size: u64,
    /// The size of the whole file, if the app knew it at the start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

/// A part that has arrived.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct UploadPart {
    /// From 1.
    pub number: u32,
    pub size: u64,
    pub etag: String,
}

/// An upload as the adapters see it.
#[derive(Debug, Clone, Copy)]
pub struct UploadAt<'a> {
    pub bucket: &'a str,
    pub key: &'a str,
    pub id: &'a str,
}

impl UploadAt<'_> {
    /// For adapters: the upload doesn't exist (any more).
    pub fn gone(&self) -> Error {
        Error::not_found(format!("no upload of {}/{} is going on: it is complete, aborted or older than {} days", self.bucket, self.key, UPLOAD_TTL.as_secs() / 86_400))
    }
}

/// Parts in a file of `size` bytes.
fn count(size: u64, part_size: u64) -> u64 {
    size.div_ceil(part_size)
}

pub(crate) fn check_part_size(part_size: u64) -> Result<()> {
    if part_size < MIN_PART_BYTES {
        return Err(Error::invalid(format!("a part has at least {} MiB (only the last one may be smaller)", MIN_PART_BYTES / MIB)));
    }
    if part_size > MAX_PART_BYTES {
        return Err(Error::limit_exceeded(format!("a part has at most {} MiB", MAX_PART_BYTES / MIB)));
    }
    Ok(())
}

/// The part size: what the app wants, or one that is large enough for the file.
fn plan(size: Option<u64>, part_size: Option<u64>) -> Result<u64> {
    if size == Some(0) {
        return Err(Error::invalid("an empty file can't be uploaded in parts; use `put`"));
    }
    if size.is_some_and(|s| s > MAX_UPLOAD_BYTES) {
        return Err(Error::limit_exceeded(format!("a file has at most {} GiB", MAX_UPLOAD_BYTES / MIB / 1024)));
    }
    let needed = size.map_or(0, |s| s.div_ceil(u64::from(MAX_PARTS)).div_ceil(MIB) * MIB);
    let part_size = part_size.unwrap_or(needed.max(DEFAULT_PART_BYTES));
    check_part_size(part_size)?;
    if size.is_some_and(|s| count(s, part_size) > u64::from(MAX_PARTS)) {
        return Err(Error::limit_exceeded(format!("a file has at most {MAX_PARTS} parts; this one needs parts of at least {} MiB", needed / MIB)));
    }
    Ok(part_size)
}

/// Whether the parts (in order) are the whole file.
fn check_complete(parts: &[UploadPart], part_size: u64, size: Option<u64>) -> Result<()> {
    let last = size.map_or(parts.len() as u64, |s| count(s, part_size)).max(1);
    for number in 1..=last.max(parts.len() as u64) {
        let Some(part) = parts.get(number as usize - 1).filter(|p| u64::from(p.number) == number) else {
            return Err(Error::invalid(format!("part {number} has not arrived")));
        };
        if number > last {
            return Err(Error::invalid(format!("part {number} is not in the file: {last} parts were expected")));
        }
        let ok = match size {
            Some(s) => part.size == part_len(number, part_size, s),
            None if number == last => (1..=part_size).contains(&part.size),
            None => part.size == part_size,
        };
        if !ok {
            return Err(Error::invalid(format!("part {number} has the wrong size: {} bytes", part.size)));
        }
    }
    Ok(())
}

/// The size of a part of a file of `size` bytes.
fn part_len(number: u64, part_size: u64, size: u64) -> u64 {
    size.saturating_sub((number - 1) * part_size).min(part_size)
}

impl<B: Bucket> BucketHandle<B> {
    /// A new upload in parts: `bucket.upload(key).size(bytes).start().await?` (see [`crate::upload`]).
    pub fn upload(&self, key: impl Into<String>) -> StartUpload<B> {
        StartUpload { store: self.store.clone(), key: key.into(), content_type: None, part_size: None, size: None, _b: PhantomData }
    }

    /// Goes on with an upload that was started before.
    pub fn resume_upload(&self, upload: &UploadRef) -> Result<Upload<B>> {
        if upload.bucket != B::NAME {
            return Err(Error::invalid(format!("the upload is for bucket `{}`, not `{}`", upload.bucket, B::NAME)));
        }
        validate_blob_key(&upload.key).map_err(Error::invalid)?;
        check_part_size(upload.part_size)?;
        Ok(Upload { store: self.store.clone(), at: upload.clone(), _b: PhantomData })
    }

    /// Writes a file of any size piece by piece (see [`crate::upload`]).
    pub fn writer(&self, key: impl Into<String>) -> BlobWriter<B> {
        BlobWriter { bucket: BucketHandle::new(self.store.clone()), key: key.into(), content_type: None, part_size: DEFAULT_PART_BYTES, buffer: Vec::new(), upload: None, sent: 0, failed: false }
    }
}

/// Builder returned by [`BucketHandle::upload`].
pub struct StartUpload<B> {
    pub(crate) store: Arc<dyn BlobStore>,
    pub(crate) key: String,
    content_type: Option<String>,
    pub(crate) part_size: Option<u64>,
    pub(crate) size: Option<u64>,
    _b: PhantomData<fn() -> B>,
}

impl<B: Bucket> StartUpload<B> {
    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }
    /// The size of the whole file. With it, the parts get a size that fits, and `complete` notices when
    /// the end of the file is missing. Without it, only a gap between the parts is noticed.
    pub fn size(mut self, bytes: u64) -> Self {
        self.size = Some(bytes);
        self
    }
    /// The size of each part but the last, [`MIN_PART_BYTES`] to [`MAX_PART_BYTES`]. By default 16 MiB, or
    /// more if the file would have too many parts.
    pub fn part_size(mut self, bytes: u64) -> Self {
        self.part_size = Some(bytes);
        self
    }
    pub async fn start(self) -> Result<Upload<B>> {
        validate_blob_key(&self.key).map_err(Error::invalid)?;
        let part_size = plan(self.size, self.part_size)?;
        let id = self.store.create_upload(B::NAME, &self.key, self.content_type).await?;
        let at = UploadRef { bucket: B::NAME.to_owned(), key: self.key, id, part_size, size: self.size };
        Ok(Upload { store: self.store, at, _b: PhantomData })
    }
}

/// An upload that was started and is not complete. Dropping it changes nothing: go on later with
/// [`BucketHandle::resume_upload`]. After `complete` or `abort`, everything fails with `NotFound`.
pub struct Upload<B> {
    store: Arc<dyn BlobStore>,
    at: UploadRef,
    _b: PhantomData<fn() -> B>,
}

impl<B: Bucket> Upload<B> {
    /// What to store to go on with this upload later.
    pub fn reference(&self) -> &UploadRef {
        &self.at
    }
    pub fn part_size(&self) -> u64 {
        self.at.part_size
    }
    /// How many parts the file has, if the size was given at the start.
    pub fn part_count(&self) -> Option<u32> {
        self.at.size.map(|s| count(s, self.at.part_size) as u32)
    }

    pub(crate) fn at(&self) -> UploadAt<'_> {
        UploadAt { bucket: B::NAME, key: &self.at.key, id: &self.at.id }
    }

    fn check_number(&self, number: u32) -> Result<()> {
        let last = self.part_count().unwrap_or(MAX_PARTS);
        if !(1..=last).contains(&number) {
            return Err(Error::invalid(format!("there is no part {number}: parts go from 1 to {last}")));
        }
        Ok(())
    }

    /// A request with which a client uploads one part directly to storage. Its body is the part.
    pub async fn presign_part(&self, number: u32, expires_in: Duration) -> Result<PresignedRequest> {
        self.check_number(number)?;
        check_expiry(expires_in)?;
        self.store.presign_part(self.at(), number, expires_in).await
    }

    /// Uploads one part from here.
    pub async fn put_part(&self, number: u32, bytes: impl Into<Bytes>) -> Result<()> {
        self.check_number(number)?;
        let bytes = bytes.into();
        let have = bytes.len() as u64;
        let ok = match self.at.size {
            Some(s) => have == part_len(u64::from(number), self.at.part_size, s),
            None => (1..=self.at.part_size).contains(&have),
        };
        if !ok {
            return Err(Error::invalid(format!("part {number} has the wrong size: {have} bytes")));
        }
        self.store.put_part(self.at(), number, bytes).await
    }

    /// The parts that have arrived, in order.
    pub async fn parts(&self) -> Result<Vec<UploadPart>> {
        let mut parts = self.store.parts(self.at()).await?;
        parts.sort_by_key(|p| p.number);
        Ok(parts)
    }

    /// Makes the file out of the parts. `Invalid` if one is missing or has the wrong size; upload it and
    /// call this again. If the answer got lost, the next call may fail with `NotFound`, and
    /// [`BucketHandle::head`] finds the file.
    pub async fn complete(&self) -> Result<BlobRef> {
        let parts = self.parts().await?;
        check_complete(&parts, self.at.part_size, self.at.size)?;
        self.store.complete_upload(self.at(), &parts).await?;
        Ok(BlobRef { bucket: self.at.bucket.clone(), key: self.at.key.clone() })
    }

    /// Gives up: the parts are deleted. Nothing happens if the upload is already gone.
    pub async fn abort(&self) -> Result<()> {
        match self.store.abort_upload(self.at()).await {
            Err(e) if e.kind() == crate::ErrorKind::NotFound => Ok(()),
            done => done,
        }
    }
}

/// Writes a file piece by piece; see [`BucketHandle::writer`]. The file appears with
/// [`BlobWriter::finish`]; without it nothing is written.
pub struct BlobWriter<B> {
    bucket: BucketHandle<B>,
    key: String,
    content_type: Option<String>,
    part_size: u64,
    buffer: Vec<u8>,
    upload: Option<Upload<B>>,
    sent: u32,
    failed: bool,
}

impl<B: Bucket> BlobWriter<B> {
    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }
    /// How much is kept in memory and sent at once: 16 MiB by default. A file has at most
    /// [`MAX_PARTS`] parts, so 16 MiB is enough for 156 GiB.
    pub fn part_size(mut self, bytes: u64) -> Self {
        self.part_size = bytes;
        self
    }

    /// Adds to the file. After an error the file can't be finished: start again with a new writer.
    pub async fn write(&mut self, bytes: impl AsRef<[u8]>) -> Result<()> {
        self.usable()?;
        let mut rest = bytes.as_ref();
        while !rest.is_empty() {
            // a full part waits for the next byte, so that the last one is never empty
            if self.buffer.len() as u64 == self.part_size {
                if let Err(e) = self.send().await {
                    self.failed = true;
                    if let Some(u) = self.upload.take() {
                        let _ = u.abort().await; // otherwise the cloud deletes it later
                    }
                    return Err(e);
                }
            }
            let (now, later) = rest.split_at(rest.len().min(self.part_size as usize - self.buffer.len()));
            self.buffer.extend_from_slice(now);
            rest = later;
        }
        Ok(())
    }

    fn usable(&self) -> Result<()> {
        if self.failed {
            return Err(Error::invalid(format!("writing {} failed before; start again", self.key)));
        }
        check_part_size(self.part_size)
    }

    async fn send(&mut self) -> Result<()> {
        if self.upload.is_none() {
            let mut start = self.bucket.upload(self.key.clone()).part_size(self.part_size);
            start.content_type = self.content_type.clone();
            self.upload = Some(start.start().await?);
        }
        if let Some(u) = &self.upload {
            u.put_part(self.sent + 1, std::mem::take(&mut self.buffer)).await?;
            self.sent += 1;
        }
        Ok(())
    }

    /// Writes what is left; now the file exists.
    pub async fn finish(mut self) -> Result<BlobRef> {
        self.usable()?;
        if self.upload.is_none() {
            let mut put = self.bucket.put(self.key, self.buffer);
            if let Some(ct) = self.content_type {
                put = put.content_type(ct);
            }
            return put.await;
        }
        let done = async {
            self.send().await?;
            self.upload.as_ref().ok_or_else(|| Error::internal("no upload"))?.complete().await
        }
        .await;
        if let (Err(_), Some(u)) = (&done, &self.upload) {
            let _ = u.abort().await;
        }
        done
    }

    /// Gives up; nothing is written.
    pub async fn abort(self) -> Result<()> {
        match &self.upload {
            Some(u) => u.abort().await,
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn part_sizes() {
        assert_eq!(plan(None, None).unwrap(), 16 * MIB);
        assert_eq!(plan(Some(1), None).unwrap(), 16 * MIB);
        assert_eq!(plan(Some(160_000 * MIB), None).unwrap(), 16 * MIB, "exactly 10,000 parts");
        assert_eq!(plan(Some(160_000 * MIB + 1), None).unwrap(), 17 * MIB);
        assert_eq!(plan(Some(MAX_UPLOAD_BYTES), None).unwrap(), MAX_PART_BYTES);
        assert_eq!(plan(Some(MAX_UPLOAD_BYTES + 1), None).unwrap_err().kind(), crate::ErrorKind::LimitExceeded);
        assert!(plan(Some(0), None).is_err() && plan(None, Some(MIN_PART_BYTES - 1)).is_err() && plan(None, Some(MAX_PART_BYTES + 1)).is_err());
        assert!(plan(Some(60_000 * MIB), Some(5 * MIB)).is_err(), "too many parts");
    }

    #[test]
    fn complete_or_not() {
        let part = |number, size| UploadPart { number, size, etag: String::new() };
        let ok = |parts: &[UploadPart], size| check_complete(parts, 10, size).is_ok();
        assert!(ok(&[part(1, 10), part(2, 3)], None) && ok(&[part(1, 10), part(2, 3)], Some(13)));
        assert!(ok(&[part(1, 3)], None) && ok(&[part(1, 10)], Some(10)));
        assert!(!ok(&[], None) && !ok(&[], Some(5)), "nothing arrived");
        assert!(!ok(&[part(2, 3)], None) && !ok(&[part(1, 10), part(3, 3)], None), "a gap");
        assert!(!ok(&[part(1, 10)], Some(13)), "the end is missing");
        assert!(!ok(&[part(1, 9), part(2, 3)], None) && !ok(&[part(1, 11)], None) && !ok(&[part(1, 10), part(2, 4)], Some(13)), "a wrong size");
        assert!(!ok(&[part(1, 10), part(2, 3)], Some(10)), "one too many");
    }
}
