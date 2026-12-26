use crate::bindings::Bindings;
use crate::rest::{enc, ApiError, Rest};
use crate::sign::{signed_url, Signer};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::blob::{Blob, BlobInfo, BlobList, BlobStore, ByteRange, PresignMethod, PresignedRequest};
use rondine::{BlobRange, Error, Result};
use reqwest::Method;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

fn gcs_err(e: ApiError) -> Error {
    e.into_error("Cloud Storage")
}

/// `bytes 10-19/1000` → `(10, 1000)`.
fn parse_content_range(v: &str) -> Option<(u64, u64)> {
    let (span, total) = v.trim().strip_prefix("bytes ")?.split_once('/')?;
    let (start, _end) = span.split_once('-')?;
    Some((start.trim().parse().ok()?, total.trim().parse().ok()?))
}

fn info(o: &Value) -> BlobInfo {
    BlobInfo {
        key: o["name"].as_str().unwrap_or_default().to_owned(),
        size: o["size"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0),
        etag: o["etag"].as_str().unwrap_or_default().to_owned(),
        content_type: o["contentType"].as_str().map(str::to_owned),
    }
}

/// Blobs in Cloud Storage (JSON API): one bucket per logical bucket.
pub struct GcsBlobs {
    rest: Rest,
    bindings: Arc<Bindings>,
    signer: Arc<dyn Signer>,
}

impl GcsBlobs {
    pub fn new(rest: Rest, bindings: Arc<Bindings>, signer: Arc<dyn Signer>) -> Self {
        GcsBlobs { rest, bindings, signer }
    }

    fn api(&self) -> &str {
        &self.bindings.endpoints.storage
    }
}

#[async_trait]
impl BlobStore for GcsBlobs {
    /// The object's metadata (JSON API `objects.get` without `alt=media`).
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        let url = format!("{}/storage/v1/b/{}/o/{}", self.api(), enc(self.bindings.bucket(bucket)?), enc(key));
        match self.rest.get_opt(&url).await.map_err(gcs_err)? {
            Some(o) => {
                let mut i = info(&o);
                if i.key.is_empty() {
                    i.key = key.to_owned();
                }
                Ok(Some(i))
            }
            None => Ok(None),
        }
    }

    /// A media download with a `Range` header. GCS answers 206 with `Content-Range`, 416 for a
    /// range that starts past the end, and 200 with the whole object when the range covers it.
    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>> {
        let url = format!("{}/storage/v1/b/{}/o/{}?alt=media", self.api(), enc(self.bindings.bucket(bucket)?), enc(key));
        let empty = || Error::invalid(format!("{bucket}/{key} is empty, so no byte range is in it"));
        let rb = self.rest.http().get(url).header("range", range.header_value());
        let res = match self.rest.send(rb).await {
            Ok(r) => r,
            Err(e) if e.is_not_found() => return Ok(None),
            Err(e) if e.status == 416 => {
                return Err(Error::invalid(format!("{bucket}/{key}: byte range starts past the end of the blob")))
            }
            Err(e) => return Err(gcs_err(e)),
        };
        let status = res.status().as_u16();
        let header = |n: &str| res.headers().get(n).and_then(|v| v.to_str().ok()).map(str::to_owned);
        let content_type = header("content-type");
        let etag = header("etag").or_else(|| header("x-goog-generation")).unwrap_or_default().trim_matches('"').to_owned();
        let content_range = header("content-range");
        let stored_size = header("x-goog-stored-content-length").and_then(|s| s.parse::<u64>().ok());
        let bytes = res.bytes().await.map_err(|e| Error::unavailable(format!("Cloud Storage read: {e}")))?;
        let (start, total_size, bytes) = match content_range.as_deref().and_then(parse_content_range) {
            Some((start, total)) if status == 206 => (start, total, bytes),
            _ if status == 206 => {
                // no usable Content-Range: work the offsets out from the object size
                let total = stored_size.ok_or_else(|| Error::internal("Cloud Storage: partial response without a size"))?;
                (range.resolve(total)?.0, total, bytes)
            }
            // 200: the whole object (the range covered it, or the server ignored the header)
            _ => {
                let total = bytes.len() as u64;
                if total == 0 {
                    return Err(empty());
                }
                let (start, end) = range.resolve(total)?;
                (start, total, bytes.slice(start as usize..end as usize))
            }
        };
        if total_size == 0 {
            return Err(empty()); // fake-gcs-server answers `206 bytes 0--1/0` for an empty object
        }
        Ok(Some(BlobRange { bytes, start, total_size, content_type, etag }))
    }
    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<BlobInfo> {
        let url = format!("{}/upload/storage/v1/b/{}/o?uploadType=media&name={}", self.api(), enc(self.bindings.bucket(bucket)?), enc(key));
        let rb = self
            .rest
            .http()
            .post(url)
            .header("content-type", content_type.as_deref().unwrap_or("application/octet-stream"))
            .body(bytes.clone());
        let res = self.rest.send(rb).await.map_err(gcs_err)?;
        let raw = res.bytes().await.map_err(|e| Error::unavailable(format!("Cloud Storage: {e}")))?;
        let o: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
        let mut i = info(&o);
        i.key = key.to_owned();
        i.size = bytes.len() as u64;
        i.content_type = content_type;
        Ok(i)
    }

    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>> {
        let url = format!("{}/storage/v1/b/{}/o/{}?alt=media", self.api(), enc(self.bindings.bucket(bucket)?), enc(key));
        let res = match self.rest.send(self.rest.http().get(url)).await {
            Ok(r) => r,
            Err(e) if e.is_not_found() => return Ok(None),
            Err(e) => return Err(gcs_err(e)),
        };
        let header = |n: &str| res.headers().get(n).and_then(|v| v.to_str().ok()).map(str::to_owned);
        let content_type = header("content-type");
        let etag = header("etag").or_else(|| header("x-goog-generation")).unwrap_or_default().trim_matches('"').to_owned();
        let bytes = res.bytes().await.map_err(|e| Error::unavailable(format!("Cloud Storage read: {e}")))?;
        Ok(Some(Blob { bytes, content_type, etag }))
    }

    async fn delete(&self, bucket: &str, key: &str) -> Result<()> {
        let url = format!("{}/storage/v1/b/{}/o/{}", self.api(), enc(self.bindings.bucket(bucket)?), enc(key));
        match self.rest.json(Method::DELETE, &url, None).await {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(gcs_err(e)),
        }
    }

    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        let mut url = format!(
            "{}/storage/v1/b/{}/o?prefix={}&maxResults={}",
            self.api(),
            enc(self.bindings.bucket(bucket)?),
            enc(prefix),
            limit.clamp(1, 1000)
        );
        if let Some(c) = &cursor {
            url.push_str(&format!("&pageToken={}", enc(c)));
        }
        let out = self.rest.get(&url).await.map_err(gcs_err)?;
        let items = out["items"].as_array().into_iter().flatten().map(info).collect();
        Ok(BlobList { items, cursor: out["nextPageToken"].as_str().map(str::to_owned) })
    }

    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest> {
        let method = match method {
            PresignMethod::Get => "GET",
            PresignMethod::Put => "PUT",
        };
        let now = crate::docs::now();
        let url = signed_url(
            self.signer.as_ref(),
            &self.bindings.endpoints.storage_public,
            method,
            self.bindings.bucket(bucket)?,
            key,
            now,
            expires_in,
        )
        .await?;
        Ok(PresignedRequest { method: method.to_owned(), url, headers: Default::default(), expires_at: now + expires_in })
    }
}

#[cfg(test)]
mod tests {
    use super::parse_content_range;

    #[test]
    fn content_range() {
        assert_eq!(parse_content_range("bytes 10-19/1000"), Some((10, 1000)));
        assert_eq!(parse_content_range("bytes 0-0/1"), Some((0, 1)));
        assert_eq!(parse_content_range("bytes */1000"), None);
        assert_eq!(parse_content_range("bytes 0-9/*"), None);
    }
}
