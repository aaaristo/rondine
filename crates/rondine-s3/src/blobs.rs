use async_trait::async_trait;
use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::config::{RequestChecksumCalculation, ResponseChecksumValidation};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::Client;
use bytes::Bytes;
use rondine::blob::{Blob, BlobInfo, BlobList, BlobRange, BlobStore, ByteRange, PresignMethod, PresignedRequest};
use rondine::upload::{UploadAt, UploadPart};
use rondine::{Error, ErrorKind, Result, Timestamp};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn s3_err<E: std::fmt::Debug>(e: SdkError<E>) -> Error {
    match &e {
        SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) => Error::unavailable(format!("S3: {e:?}")),
        _ => Error::internal(format!("S3: {e:?}")),
    }
}

fn status<E>(e: &SdkError<E, HttpResponse>) -> Option<u16> {
    e.raw_response().map(|r| r.status().as_u16())
}

/// `bytes 0-9/1000` → `(0, 1000)`.
fn parse_content_range(v: &str) -> Option<(u64, u64)> {
    let (span, total) = v.strip_prefix("bytes ")?.split_once('/')?;
    let (start, _) = span.split_once('-')?;
    Some((start.trim().parse().ok()?, total.trim().parse().ok()?))
}

fn etag(s: Option<&str>) -> String {
    s.unwrap_or_default().trim_matches('"').to_owned()
}

/// Logical bucket → the bucket's name in the storage.
pub trait BucketNames: Send + Sync {
    fn bucket(&self, logical: &str) -> Result<&str>;
}

impl BucketNames for HashMap<String, String> {
    fn bucket(&self, logical: &str) -> Result<&str> {
        self.get(logical).map(String::as_str).ok_or_else(|| Error::internal(format!("there is no storage for the bucket `{logical}`")))
    }
}

/// Blobs in S3: one bucket per logical bucket.
pub struct S3BlobStore {
    client: Client,
    /// For uploads in parts, without the SDK's own checksums: whoever uploads with a link sends none, and S3
    /// refuses to mix. S3 computes one of the whole file itself.
    plain: Client,
    /// The same two for making links, which may need another address.
    links: Client,
    part_links: Client,
    names: Arc<dyn BucketNames>,
}

fn upload_err<E: ProvideErrorMetadata + std::fmt::Debug>(at: UploadAt<'_>, e: SdkError<E, HttpResponse>) -> Error {
    match e.code() {
        Some("NoSuchUpload") => at.gone(),
        Some("InvalidPart") => Error::conflict(format!("a part of {} was replaced meanwhile", at.key)),
        _ => s3_err(e),
    }
}

fn now() -> Timestamp {
    Timestamp::from_millis(SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64))
}

fn presigned(req: &aws_sdk_s3::presigning::PresignedRequest, expires_in: Duration) -> PresignedRequest {
    let headers = req
        .headers()
        // inside Lambda the SDK adds a trace header; it is never signed, so the caller doesn't need it
        .filter(|(k, _)| !k.eq_ignore_ascii_case("host") && !k.eq_ignore_ascii_case("x-amzn-trace-id"))
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    PresignedRequest { method: req.method().to_owned(), url: req.uri().to_owned(), headers, expires_at: now() + expires_in }
}

impl S3BlobStore {
    pub fn new(client: Client, names: Arc<dyn BucketNames>) -> Self {
        let config = client.config().to_builder().request_checksum_calculation(RequestChecksumCalculation::WhenRequired).build();
        let plain = Client::from_conf(config);
        S3BlobStore { links: client.clone(), part_links: plain.clone(), client, plain, names }
    }

    /// Makes links with this address, for a storage that browsers reach under another one than the app. Both have to lead to the
    /// same server, and nothing on the way may change the host name, because signatures contain it.
    pub fn with_links_at(mut self, endpoint: &str) -> Self {
        let at = |c: &Client| Client::from_conf(c.config().to_builder().endpoint_url(endpoint).build());
        (self.links, self.part_links) = (at(&self.client), at(&self.plain));
        self
    }

    /// Aborts the uploads in parts that started longer than `age` ago, for servers that can't do it by themselves
    /// (see [`UPLOAD_TTL`](rondine::limits::UPLOAD_TTL)). Returns how many.
    pub async fn abort_unfinished(&self, bucket: &str, age: Duration) -> Result<usize> {
        self.abort_started_before(bucket, Some(now() - age)).await
    }

    /// Aborts all without a time.
    pub(crate) async fn abort_started_before(&self, bucket: &str, before: Option<Timestamp>) -> Result<usize> {
        let name = self.names.bucket(bucket)?;
        let (mut old, mut after) = (Vec::new(), (None, None));
        loop {
            let req = self.client.list_multipart_uploads().bucket(name).set_key_marker(after.0).set_upload_id_marker(after.1);
            let page = req.send().await.map_err(s3_err)?;
            for u in page.uploads() {
                let started = u.initiated().and_then(|t| t.to_millis().ok());
                if let (Some(key), Some(id), true) = (u.key(), u.upload_id(), before.is_none_or(|b| started.is_some_and(|t| t < b.as_millis()))) {
                    old.push((key.to_owned(), id.to_owned()));
                }
            }
            after = (page.next_key_marker().map(str::to_owned), page.next_upload_id_marker().map(str::to_owned));
            if page.is_truncated() != Some(true) || after.0.is_none() {
                break;
            }
        }
        for (key, id) in &old {
            match self.abort_upload(UploadAt { bucket, key, id }).await {
                // completed meanwhile
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                done => done?,
            }
        }
        Ok(old.len())
    }
}

#[async_trait]
impl BlobStore for S3BlobStore {
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        let out = match self.client.head_object().bucket(self.names.bucket(bucket)?).key(key).send().await {
            Ok(o) => o,
            Err(e) if e.as_service_error().is_some_and(|s| s.is_not_found()) || status(&e) == Some(404) => return Ok(None),
            Err(e) => return Err(s3_err(e)),
        };
        Ok(Some(BlobInfo {
            key: key.to_owned(),
            size: out.content_length().unwrap_or(0).max(0) as u64,
            etag: etag(out.e_tag()),
            content_type: out.content_type().map(str::to_owned),
        }))
    }

    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>> {
        // A whole-object checksum can't validate part of it (S3 sends none for ranged reads,
        // but some emulators send the whole object's), so don't ask for one.
        let no_checksum = aws_sdk_s3::config::Builder::default().response_checksum_validation(ResponseChecksumValidation::WhenRequired);
        let req = self.client.get_object().bucket(self.names.bucket(bucket)?).key(key).range(range.header_value());
        let out = match req.customize().config_override(no_checksum).send().await {
            Ok(o) => o,
            Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_key()) => return Ok(None),
            Err(e) if status(&e) == Some(416) || e.as_service_error().and_then(|s| s.code()) == Some("InvalidRange") => {
                return Err(Error::invalid(format!("byte range {} is past the end of {key}", range.header_value())));
            }
            Err(e) => return Err(s3_err(e)),
        };
        let content_type = out.content_type().map(str::to_owned);
        let etag = etag(out.e_tag());
        let content_range = out.content_range().and_then(parse_content_range);
        let bytes = out.body.collect().await.map_err(|e| Error::unavailable(format!("S3 read: {e}")))?.into_bytes();
        let (bytes, start, total_size) = match content_range {
            Some((start, total)) => (bytes, start, total),
            // no `Content-Range`: S3 ignored the range and sent the whole blob (an empty one does)
            None => {
                let total = bytes.len() as u64;
                if total == 0 {
                    return Err(Error::invalid(format!("byte range {} of the empty blob {key}", range.header_value())));
                }
                let (start, end) = range.resolve(total)?;
                (bytes.slice(start as usize..end as usize), start, total)
            }
        };
        Ok(Some(BlobRange { bytes, start, total_size, content_type, etag }))
    }
    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<BlobInfo> {
        let size = bytes.len() as u64;
        let out = self
            .client
            .put_object()
            .bucket(self.names.bucket(bucket)?)
            .key(key)
            .body(ByteStream::from(bytes))
            .set_content_type(content_type.clone())
            .send()
            .await
            .map_err(s3_err)?;
        Ok(BlobInfo { key: key.to_owned(), size, etag: etag(out.e_tag()), content_type })
    }

    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>> {
        let out = match self.client.get_object().bucket(self.names.bucket(bucket)?).key(key).send().await {
            Ok(o) => o,
            Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_key()) => return Ok(None),
            Err(e) => return Err(s3_err(e)),
        };
        let content_type = out.content_type().map(str::to_owned);
        let etag = etag(out.e_tag());
        let bytes = out.body.collect().await.map_err(|e| Error::unavailable(format!("S3 read: {e}")))?.into_bytes();
        Ok(Some(Blob { bytes, content_type, etag }))
    }

    async fn delete(&self, bucket: &str, key: &str) -> Result<()> {
        self.client.delete_object().bucket(self.names.bucket(bucket)?).key(key).send().await.map_err(s3_err)?;
        Ok(())
    }

    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        let out = self
            .client
            .list_objects_v2()
            .bucket(self.names.bucket(bucket)?)
            .prefix(prefix)
            .set_continuation_token(cursor)
            .max_keys(limit.clamp(1, 1000) as i32)
            .send()
            .await
            .map_err(s3_err)?;
        let items = out
            .contents()
            .iter()
            .map(|o| BlobInfo {
                key: o.key().unwrap_or_default().to_owned(),
                size: o.size().unwrap_or(0).max(0) as u64,
                etag: etag(o.e_tag()),
                content_type: None,
            })
            .collect();
        let cursor = if out.is_truncated() == Some(true) { out.next_continuation_token().map(str::to_owned) } else { None };
        Ok(BlobList { items, cursor })
    }

    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest> {
        let cfg = PresigningConfig::expires_in(expires_in).map_err(|e| Error::invalid(e.to_string()))?;
        let bucket = self.names.bucket(bucket)?;
        let req = match method {
            PresignMethod::Get => self.links.get_object().bucket(bucket).key(key).presigned(cfg).await.map_err(s3_err)?,
            PresignMethod::Put => self.links.put_object().bucket(bucket).key(key).presigned(cfg).await.map_err(s3_err)?,
        };
        Ok(presigned(&req, expires_in))
    }

    async fn create_upload(&self, bucket: &str, key: &str, content_type: Option<String>) -> Result<String> {
        let out = self.plain.create_multipart_upload().bucket(self.names.bucket(bucket)?).key(key).set_content_type(content_type).send().await.map_err(s3_err)?;
        out.upload_id().map(str::to_owned).ok_or_else(|| Error::internal("S3 returned no upload id"))
    }

    async fn put_part(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()> {
        let req = self.plain.upload_part().bucket(self.names.bucket(at.bucket)?).key(at.key).upload_id(at.id).part_number(number as i32);
        req.body(ByteStream::from(bytes)).send().await.map_err(|e| upload_err(at, e))?;
        Ok(())
    }

    async fn presign_part(&self, at: UploadAt<'_>, number: u32, expires_in: Duration) -> Result<PresignedRequest> {
        let cfg = PresigningConfig::expires_in(expires_in).map_err(|e| Error::invalid(e.to_string()))?;
        let req = self.part_links.upload_part().bucket(self.names.bucket(at.bucket)?).key(at.key).upload_id(at.id).part_number(number as i32);
        Ok(presigned(&req.presigned(cfg).await.map_err(s3_err)?, expires_in))
    }

    async fn parts(&self, at: UploadAt<'_>) -> Result<Vec<UploadPart>> {
        let (mut parts, mut after) = (Vec::new(), None);
        loop {
            let req = self.client.list_parts().bucket(self.names.bucket(at.bucket)?).key(at.key).upload_id(at.id);
            let page = req.set_part_number_marker(after).send().await.map_err(|e| upload_err(at, e))?;
            parts.extend(page.parts().iter().map(|p| UploadPart {
                number: p.part_number().unwrap_or(0).max(0) as u32,
                size: p.size().unwrap_or(0).max(0) as u64,
                etag: etag(p.e_tag()),
            }));
            after = page.next_part_number_marker().map(str::to_owned);
            if page.is_truncated() != Some(true) || after.is_none() {
                return Ok(parts);
            }
        }
    }

    async fn complete_upload(&self, at: UploadAt<'_>, parts: &[UploadPart]) -> Result<()> {
        use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
        let parts = parts.iter().map(|p| CompletedPart::builder().part_number(p.number as i32).e_tag(format!("\"{}\"", p.etag)).build()).collect();
        let req = self.client.complete_multipart_upload().bucket(self.names.bucket(at.bucket)?).key(at.key).upload_id(at.id);
        req.multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build()).send().await.map_err(|e| upload_err(at, e))?;
        Ok(())
    }

    async fn abort_upload(&self, at: UploadAt<'_>) -> Result<()> {
        self.client.abort_multipart_upload().bucket(self.names.bucket(at.bucket)?).key(at.key).upload_id(at.id).send().await.map_err(|e| upload_err(at, e))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Presigning needs no network. A redirect cannot carry headers, so a GET must not need any.
    #[tokio::test]
    async fn presigned_get_needs_no_headers() {
        use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("eu-north-1"))
            .credentials_provider(Credentials::new("a", "b", Some("token".into()), None, "test"))
            .build();
        // what Lambda sets for every invocation; the SDK then adds a trace header to its requests
        std::env::set_var("AWS_LAMBDA_FUNCTION_NAME", "f");
        std::env::set_var("_X_AMZN_TRACE_ID", "Root=1-5759e988-bd862e3fe1be46a994272793");
        let names = HashMap::from([("invoices".to_owned(), "b".to_owned())]);
        let store = S3BlobStore::new(Client::from_conf(config), Arc::new(names));
        let r = store.presign("invoices", "c/1.txt", PresignMethod::Get, Duration::from_secs(60)).await.unwrap();
        assert!(r.url.contains("X-Amz-SignedHeaders=host&"), "{}", r.url);
        assert!(r.headers.is_empty(), "{:?}", r.headers);
    }
}
