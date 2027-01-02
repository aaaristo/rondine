use crate::bindings::Bindings;
use crate::storage::{blob_path, Storage};
use crate::util::{b64, hex, now, pct, random_bytes, unb64, xml_all, xml_text};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::blob::{Blob, BlobInfo, BlobList, BlobRange, BlobStore, ByteRange, PresignMethod, PresignedRequest};
use rondine::hand_over::{Finish, UploadLinks};
use rondine::upload::{UploadAt, UploadPart};
use rondine::{Error, Result};
use reqwest::Method;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

fn etag(s: Option<&str>) -> String {
    s.unwrap_or_default().trim_matches('"').to_owned()
}

/// Attempts of a suffix range read whose blob changes between sizing and reading it.
const RANGE_RETRIES: usize = 5;

/// `(start, total size)` from a `Content-Range: bytes 500-599/1000` header.
fn content_range(v: &str) -> Option<(u64, u64)> {
    let (range, total) = v.trim().strip_prefix("bytes ")?.split_once('/')?;
    let (start, _) = range.split_once('-')?;
    Some((start.trim().parse().ok()?, total.trim().parse().ok()?))
}

fn past_end(range: ByteRange, key: &str) -> Error {
    Error::invalid(format!("byte range {} starts past the end of blob {key}", range.header_value()))
}

fn empty_blob(key: &str) -> Error {
    Error::invalid(format!("blob {key} is empty, so no byte range of it exists"))
}

/// Azure has no uploads in parts, only blocks of a blob that nobody committed yet, which it deletes after a
/// week. So the id of an upload is a random name, which its blocks start with, and the content type, which
/// Azure takes only at the end. Two blocks that never become part of the file mark that the upload
/// was started and that it was aborted.
const STARTED: u32 = 0;
const ABORTED: u32 = 99_999;

/// All of a blob's block ids need the same length.
fn block_id(upload: &str, number: u32) -> String {
    b64(format!("{}-{number:05}", upload.split(':').next().unwrap_or_default()).as_bytes())
}

/// The number of a block, if it is one of this upload.
fn block_number(upload: &str, id: &str) -> Option<u32> {
    let id = String::from_utf8(unb64(id)?).ok()?;
    let (name, number) = id.split_once('-')?;
    if upload.split(':').next() != Some(name) {
        return None;
    }
    number.parse().ok()
}

/// Blobs in Blob Storage: one container per logical bucket, block blobs, SAS for presigning.
pub struct AzureBlobStore {
    storage: Arc<Storage>,
    bindings: Arc<Bindings>,
}

impl AzureBlobStore {
    pub fn new(storage: Arc<Storage>, bindings: Arc<Bindings>) -> Self {
        AzureBlobStore { storage, bindings }
    }

    async fn put_block(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()> {
        let s = &self.storage;
        let query = [("comp", "block".to_owned()), ("blockid", block_id(at.id, number))];
        let r = s.send(Method::PUT, &s.blob_endpoint, &blob_path(self.bindings.bucket(at.bucket)?, at.key), &query, &[], bytes, "Blob Storage put block").await?;
        if r.status == 201 { Ok(()) } else { Err(r.error("Blob Storage put block")) }
    }
}

#[async_trait]
impl BlobStore for AzureBlobStore {
    /// Get Blob Properties.
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        let s = &self.storage;
        let r = s
            .send(Method::HEAD, &s.blob_endpoint, &blob_path(self.bindings.bucket(bucket)?, key), &[], &[], Bytes::new(), "Blob Storage head")
            .await?;
        match r.status {
            200 => Ok(Some(BlobInfo {
                key: key.to_owned(),
                size: r.header("content-length").and_then(|n| n.parse().ok()).unwrap_or(0),
                etag: etag(r.header("etag")),
                content_type: r.header("content-type").filter(|c| !c.is_empty()).map(str::to_owned),
            })),
            404 => Ok(None),
            _ => Err(r.error("Blob Storage head")),
        }
    }

    /// Get Blob with `x-ms-range`. Blob Storage takes no suffix ranges (`bytes=-n`), so a
    /// `Last(n)` read sizes the blob first and reads from `size - n` under `If-Match`.
    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>> {
        let s = &self.storage;
        let path = blob_path(self.bindings.bucket(bucket)?, key);
        for _ in 0..RANGE_RETRIES {
            let (from, if_match) = match range {
                ByteRange::Last(n) => {
                    let Some(info) = self.head(bucket, key).await? else { return Ok(None) };
                    if info.size == 0 {
                        return Err(empty_blob(key));
                    }
                    (ByteRange::From { start: info.size.saturating_sub(n), end: None }, Some(info.etag))
                }
                from => (from, None),
            };
            let mut headers = vec![("x-ms-range", from.header_value())];
            if let Some(e) = if_match {
                headers.push(("if-match", format!("\"{e}\"")));
            }
            let r = s.send(Method::GET, &s.blob_endpoint, &path, &[], &headers, Bytes::new(), "Blob Storage get range").await?;
            let content_type = r.header("content-type").filter(|c| !c.is_empty()).map(str::to_owned);
            return match r.status {
                206 => {
                    let (start, total_size) = r
                        .header("content-range")
                        .and_then(content_range)
                        .ok_or_else(|| Error::internal("Blob Storage get range: missing or malformed Content-Range"))?;
                    // Blob Storage answers 416 here; Azurite answers an empty 206
                    if total_size == 0 {
                        return Err(empty_blob(key));
                    }
                    if start >= total_size {
                        return Err(past_end(from, key));
                    }
                    Ok(Some(BlobRange { bytes: r.body.clone(), start, total_size, content_type, etag: etag(r.header("etag")) }))
                }
                // the whole blob (a service that ignored the range): cut it here
                200 => {
                    let total_size = r.body.len() as u64;
                    if total_size == 0 {
                        return Err(empty_blob(key));
                    }
                    let (start, end) = range.resolve(total_size)?;
                    Ok(Some(BlobRange {
                        bytes: r.body.slice(start as usize..end as usize),
                        start,
                        total_size,
                        content_type,
                        etag: etag(r.header("etag")),
                    }))
                }
                404 => Ok(None),
                416 => Err(past_end(from, key)),
                412 => continue, // changed since it was sized
                _ => Err(r.error("Blob Storage get range")),
            };
        }
        Err(Error::unavailable(format!("blob {key} kept changing while reading its last bytes")))
    }

    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<BlobInfo> {
        let size = bytes.len() as u64;
        let mut headers = vec![("x-ms-blob-type", "BlockBlob".to_owned())];
        if bytes.is_empty() {
            // Put Blob requires Content-Length, which the HTTP client leaves out for an empty body
            headers.push(("content-length", "0".to_owned()));
        }
        if let Some(ct) = &content_type {
            headers.push(("content-type", ct.clone()));
        }
        let s = &self.storage;
        let r = s
            .send(Method::PUT, &s.blob_endpoint, &blob_path(self.bindings.bucket(bucket)?, key), &[], &headers, bytes, "Blob Storage put")
            .await?;
        if r.status != 201 {
            return Err(r.error("Blob Storage put"));
        }
        Ok(BlobInfo { key: key.to_owned(), size, etag: etag(r.header("etag")), content_type })
    }

    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>> {
        let s = &self.storage;
        let r = s
            .send(Method::GET, &s.blob_endpoint, &blob_path(self.bindings.bucket(bucket)?, key), &[], &[], Bytes::new(), "Blob Storage get")
            .await?;
        match r.status {
            200 => Ok(Some(Blob {
                content_type: r.header("content-type").filter(|c| !c.is_empty()).map(str::to_owned),
                etag: etag(r.header("etag")),
                bytes: r.body,
            })),
            404 => Ok(None),
            _ => Err(r.error("Blob Storage get")),
        }
    }

    async fn delete(&self, bucket: &str, key: &str) -> Result<()> {
        let s = &self.storage;
        let r = s
            .send(Method::DELETE, &s.blob_endpoint, &blob_path(self.bindings.bucket(bucket)?, key), &[], &[], Bytes::new(), "Blob Storage delete")
            .await?;
        match r.status {
            200 | 202 | 204 | 404 => Ok(()),
            _ => Err(r.error("Blob Storage delete")),
        }
    }

    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        let s = &self.storage;
        let mut query = vec![
            ("restype", "container".to_owned()),
            ("comp", "list".to_owned()),
            ("prefix", prefix.to_owned()),
            ("maxresults", limit.clamp(1, 1000).to_string()),
        ];
        if let Some(c) = cursor {
            query.push(("marker", c));
        }
        let r = s
            .send(Method::GET, &s.blob_endpoint, &format!("/{}", self.bindings.bucket(bucket)?), &query, &[], Bytes::new(), "Blob Storage list")
            .await?;
        if r.status != 200 {
            return Err(r.error("Blob Storage list"));
        }
        let xml = r.text();
        let items = xml_all(&xml, "Blob")
            .into_iter()
            .filter_map(|b| {
                Some(BlobInfo {
                    key: xml_text(b, "Name")?,
                    size: xml_text(b, "Content-Length").and_then(|n| n.parse().ok()).unwrap_or(0),
                    etag: etag(xml_text(b, "Etag").as_deref()),
                    content_type: xml_text(b, "Content-Type").filter(|c| !c.is_empty()),
                })
            })
            .collect();
        let cursor = xml_text(&xml, "NextMarker").filter(|m| !m.is_empty());
        Ok(BlobList { items, cursor })
    }

    /// A SAS URL; Blob Storage honours a `Range` header on a SAS GET like on any GET.
    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest> {
        let expires_at = now() + expires_in;
        let container = self.bindings.bucket(bucket)?;
        let (verb, permissions, headers) = match method {
            PresignMethod::Get => ("GET", "r", BTreeMap::new()),
            // Put Blob needs the blob type header; clients replay it
            PresignMethod::Put => ("PUT", "cw", BTreeMap::from([("x-ms-blob-type".to_owned(), "BlockBlob".to_owned())])),
        };
        let url = self.storage.sas_url(container, key, permissions, expires_at).await?;
        Ok(PresignedRequest { method: verb.to_owned(), url, headers, expires_at })
    }

    async fn create_upload(&self, bucket: &str, key: &str, content_type: Option<String>) -> Result<String> {
        let id = format!("{}:{}", hex(&random_bytes::<8>()), content_type.unwrap_or_default());
        self.put_block(UploadAt { bucket, key, id: &id }, STARTED, Bytes::from_static(b"-")).await?;
        Ok(id)
    }

    async fn put_part(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()> {
        self.parts(at).await?; // Azure would take a block for an upload that is over
        self.put_block(at, number, bytes).await
    }

    /// Azure can't limit a signature to one block: this one lets its owner write the whole file.
    async fn presign_part(&self, at: UploadAt<'_>, number: u32, expires_in: Duration) -> Result<PresignedRequest> {
        let expires_at = now() + expires_in;
        let url = self.storage.sas_url(self.bindings.bucket(at.bucket)?, at.key, "cw", expires_at).await?;
        let url = format!("{url}&comp=block&blockid={}", pct(&block_id(at.id, number), false));
        Ok(PresignedRequest { method: "PUT".to_owned(), url, headers: BTreeMap::new(), expires_at })
    }

    async fn parts(&self, at: UploadAt<'_>) -> Result<Vec<UploadPart>> {
        let s = &self.storage;
        let query = [("comp", "blocklist".to_owned()), ("blocklisttype", "uncommitted".to_owned())];
        let r = s.send(Method::GET, &s.blob_endpoint, &blob_path(self.bindings.bucket(at.bucket)?, at.key), &query, &[], Bytes::new(), "Blob Storage block list").await?;
        match r.status {
            200 => {}
            404 => return Err(at.gone()),
            _ => return Err(r.error("Blob Storage block list")),
        }
        let xml = r.text();
        let mut parts: Vec<UploadPart> = xml_all(&xml, "Block")
            .into_iter()
            .filter_map(|b| {
                let id = xml_text(b, "Name")?;
                Some(UploadPart { number: block_number(at.id, &id)?, size: xml_text(b, "Size")?.parse().ok()?, etag: id })
            })
            .collect();
        if !parts.iter().any(|p| p.number == STARTED) || parts.iter().any(|p| p.number == ABORTED) {
            return Err(at.gone());
        }
        parts.retain(|p| p.number != STARTED);
        Ok(parts)
    }

    async fn complete_upload(&self, at: UploadAt<'_>, parts: &[UploadPart]) -> Result<()> {
        let blocks: String = parts.iter().map(|p| format!("<Uncommitted>{}</Uncommitted>", block_id(at.id, p.number))).collect();
        let body = format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>{blocks}</BlockList>");
        let mut headers = vec![("content-type", "application/xml".to_owned())];
        if let Some((_, ct)) = at.id.split_once(':').filter(|(_, ct)| !ct.is_empty()) {
            headers.push(("x-ms-blob-content-type", ct.to_owned()));
        }
        let s = &self.storage;
        let query = [("comp", "blocklist".to_owned())];
        let r = s.send(Method::PUT, &s.blob_endpoint, &blob_path(self.bindings.bucket(at.bucket)?, at.key), &query, &headers, body.into(), "Blob Storage commit blocks").await?;
        match r.status {
            201 => Ok(()),
            400 if r.text().contains("InvalidBlockList") => Err(at.gone()), // completed or replaced meanwhile
            _ => Err(r.error("Blob Storage commit blocks")),
        }
    }

    async fn abort_upload(&self, at: UploadAt<'_>) -> Result<()> {
        self.parts(at).await?;
        self.put_block(at, ABORTED, Bytes::from_static(b"-")).await
    }

    /// One signature is good for everything about this file (see `presign_part`).
    async fn presign_end(&self, at: UploadAt<'_>, parts: u32, expires_in: Duration) -> Result<UploadLinks> {
        let abort = self.presign_part(at, ABORTED, expires_in).await?;
        let (file, _) = abort.url.split_once("&comp=").ok_or_else(|| Error::internal("a link without its block"))?;
        let mut headers = BTreeMap::from([("content-type".to_owned(), "application/xml".to_owned())]);
        if let Some((_, ct)) = at.id.split_once(':').filter(|(_, ct)| !ct.is_empty()) {
            headers.insert("x-ms-blob-content-type".to_owned(), ct.to_owned());
        }
        let complete = PresignedRequest { method: "PUT".to_owned(), url: format!("{file}&comp=blocklist"), headers, expires_at: abort.expires_at };
        Ok(UploadLinks { complete, abort, how: Finish::Blocks { ids: (1..=parts).map(|n| block_id(at.id, n)).collect() } })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_range() {
        assert_eq!(content_range("bytes 500-599/1000"), Some((500, 1000)));
        assert_eq!(content_range("bytes 0-0/1"), Some((0, 1)));
        assert_eq!(content_range("bytes */1000"), None);
        assert_eq!(content_range("garbage"), None);
    }
}
