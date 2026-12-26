use crate::bindings::Bindings;
use crate::storage::{blob_path, Storage};
use crate::util::{now, xml_all, xml_text};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::blob::{Blob, BlobInfo, BlobList, BlobRange, BlobStore, ByteRange, PresignMethod, PresignedRequest};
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

/// Blobs in Blob Storage: one container per logical bucket, block blobs, SAS for presigning.
pub struct AzureBlobStore {
    storage: Arc<Storage>,
    bindings: Arc<Bindings>,
}

impl AzureBlobStore {
    pub fn new(storage: Arc<Storage>, bindings: Arc<Bindings>) -> Self {
        AzureBlobStore { storage, bindings }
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
