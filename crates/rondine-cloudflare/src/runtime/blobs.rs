//! Blobs in R2, one bucket binding per logical bucket; presigned URLs are served by the
//! Worker (see [`crate::presign`]).

use super::docs::PartitionDocs;
use super::platform::now;
use super::send::{again, r2, send};
use super::worker_err;
use crate::bindings::{Bindings, SIGNING_KEY_BINDING};
use crate::presign::{parse_range, sign_end_url, sign_part_url, sign_url, verify};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::blob::{Blob, BlobInfo, BlobList, BlobRange, BlobStore, ByteRange, PresignMethod, PresignedRequest};
use rondine::limits::{MAX_PART_BYTES, MAX_QUERY_LIMIT, UPLOAD_TTL};
use rondine::store::{Condition, DocStore, QueryRequest, WriteKind, WriteOp};
use rondine::hand_over::{Finish, UploadLinks};
use rondine::upload::{UploadAt, UploadPart};
use rondine::{Error, Result};
use sha2::Digest;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use worker::{Conditional, Data, Env, HttpMetadata, Include, Range, Request, Response};

pub struct R2Blobs {
    env: Env,
    bindings: Arc<Bindings>,
    /// Origin of the request being served, used when no `public_url` is bound.
    origin: Mutex<Option<String>>,
    uploads: PartitionDocs,
}

/// R2 doesn't tell a Worker which parts of an upload it has, so the Worker writes that down, as documents of
/// this table: one partition per upload, with one document per part and [`STARTED`].
const UPLOADS: &str = "_rn_uploads";
const STARTED: &str = "started";

fn upload_partition(at: UploadAt<'_>) -> String {
    sha2::Sha256::digest(format!("{}\n{}\n{}", at.bucket, at.key, at.id)).iter().map(|b| format!("{b:02x}")).collect()
}

fn upload_err(at: UploadAt<'_>, e: worker::Error) -> Error {
    let text = e.to_string();
    if text.contains("10024") || text.contains("does not exist") {
        return at.gone();
    }
    worker_err("R2 upload")(e)
}

impl R2Blobs {
    pub fn new(env: Env, bindings: Arc<Bindings>) -> Self {
        // buckets have no namespace, so neither have their uploads
        let uploads = PartitionDocs::new(env.clone(), Arc::new(bindings.with_namespace("")));
        R2Blobs { uploads, env, bindings, origin: Mutex::new(None) }
    }

    pub(crate) fn set_fallback_origin(&self, url: &str) {
        *self.origin.lock().unwrap_or_else(|p| p.into_inner()) = Some(url.trim_end_matches('/').to_owned());
    }

    pub(crate) fn fallback_origin(&self) -> Option<String> {
        self.origin.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn bucket(&self, logical: &str) -> Result<worker::Bucket> {
        self.env.bucket(self.bindings.bucket(logical)?).map_err(worker_err("R2 binding"))
    }

    async fn record(&self, at: UploadAt<'_>, sk: String, kind: WriteKind) -> Result<()> {
        let op = WriteOp {
            table: UPLOADS.to_owned(),
            pk: upload_partition(at),
            sk,
            kind,
            condition: Condition::None,
            indexes: Vec::new(),
            // R2 forgets the parts first
            expires_at: Some(now() + UPLOAD_TTL + Duration::from_secs(86_400)),
            trace: None,
        };
        self.uploads.write(op).await.map(|_| ())
    }

    /// A part that comes as a stream, so it can't be sent twice: whoever sends it has to try again.
    fn upload_part<'a>(&'a self, at: UploadAt<'a>, number: u32, size: u64, data: Data) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        send(async move {
            let upload = self.bucket(at.bucket)?.resume_multipart_upload(at.key, at.id).map_err(worker_err("R2 upload"))?;
            let etag = upload.upload_part(number as u16, data).await.map_err(|e| upload_err(at, e))?.etag();
            self.record_part(at, number, size, etag).await
        })
    }

    async fn record_part(&self, at: UploadAt<'_>, number: u32, size: u64, etag: String) -> Result<()> {
        self.record(at, format!("part-{number:05}"), WriteKind::Put(serde_json::json!({ "number": number, "size": size, "etag": etag }))).await
    }

    fn signing_key(&self) -> Result<String> {
        let name = self.bindings.signing_key.as_deref().unwrap_or(SIGNING_KEY_BINDING);
        self.env
            .secret(name)
            .map(|s| s.to_string())
            .map_err(|_| Error::internal(format!("presigned URLs need the `{name}` secret; the provisioner creates it")))
    }

    fn base_url(&self) -> Result<String> {
        self.bindings
            .public_url
            .clone()
            .or_else(|| self.origin.lock().unwrap_or_else(|p| p.into_inner()).clone())
            .ok_or_else(|| Error::internal("presigned URLs need `public_url` in RONDINE_BINDINGS outside of HTTP requests"))
    }
}

/// A ranged read: the object's metadata, the bytes, where they start and the object's size.
struct RangeRead {
    object: worker::Object,
    bytes: Vec<u8>,
    start: u64,
    total: u64,
}

/// Attempts at a ranged read when the object keeps changing between its `head` and `get`.
const RANGE_ATTEMPTS: usize = 5;

/// Reads part of an object: `head` for its size, then a ranged `get` of the exact resolved
/// offsets, conditional on the same etag (so the size and the bytes belong to one version).
/// This gives the core's [`ByteRange`] rules (cut short past the end, `Invalid` at or after
/// it) whatever R2 does with ranges that do not fit. `None` if the object does not exist.
async fn read_range(bucket: &worker::Bucket, key: &str, range: ByteRange) -> Result<Option<RangeRead>> {
    for _ in 0..RANGE_ATTEMPTS {
        let Some(head) = again(r2, || bucket.head(key)).await.map_err(worker_err("R2 head"))? else { return Ok(None) };
        let total = head.size();
        let (start, end) = range.resolve(total)?;
        if start == end {
            // a suffix of an empty object: nothing to read
            return Ok(Some(RangeRead { object: head, bytes: Vec::new(), start, total }));
        }
        let got = again(r2, || {
            let only_if = Conditional { etag_matches: Some(head.etag()), ..Default::default() };
            bucket.get(key).only_if(only_if).range(Range::OffsetWithLength { offset: start, length: end - start }).execute()
        })
        .await
        .map_err(worker_err("R2 get"))?;
        let Some(object) = got else { continue }; // deleted meanwhile: `head` says so next time
        let Some(body) = object.body() else { continue }; // replaced meanwhile
        let bytes = body.bytes().await.map_err(worker_err("R2 body"))?;
        return Ok(Some(RangeRead { object, bytes, start, total }));
    }
    Err(Error::unavailable(format!("R2 object {key} kept changing during a ranged read")))
}

#[async_trait]
impl BlobStore for R2Blobs {
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        let b = self.bucket(bucket)?;
        let key = key.to_owned();
        send(async move {
            let Some(o) = again(r2, || b.head(&key)).await.map_err(worker_err("R2 head"))? else { return Ok(None) };
            Ok(Some(BlobInfo { key, size: o.size(), etag: o.etag(), content_type: o.http_metadata().content_type }))
        })
        .await
    }

    async fn get_range(&self, bucket: &str, key: &str, range: ByteRange) -> Result<Option<BlobRange>> {
        let b = self.bucket(bucket)?;
        let key = key.to_owned();
        send(async move {
            let Some(r) = read_range(&b, &key, range).await? else { return Ok(None) };
            Ok(Some(BlobRange {
                content_type: r.object.http_metadata().content_type,
                etag: r.object.etag(),
                bytes: r.bytes.into(),
                start: r.start,
                total_size: r.total,
            }))
        })
        .await
    }

    async fn put(&self, bucket: &str, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<BlobInfo> {
        let b = self.bucket(bucket)?;
        let key = key.to_owned();
        send(async move {
            let o = again(r2, || {
                let meta = HttpMetadata { content_type: content_type.clone(), ..Default::default() };
                b.put(&key, bytes.to_vec()).http_metadata(meta).execute()
            })
            .await
            .map_err(worker_err("R2 put"))?
                .ok_or_else(|| Error::unavailable("R2 put returned nothing"))?;
            Ok(BlobInfo { key, size: o.size(), etag: o.etag(), content_type })
        })
        .await
    }

    async fn get(&self, bucket: &str, key: &str) -> Result<Option<Blob>> {
        let b = self.bucket(bucket)?;
        let key = key.to_owned();
        send(async move {
            let Some(o) = again(r2, || b.get(&key).execute()).await.map_err(worker_err("R2 get"))? else { return Ok(None) };
            let content_type = o.http_metadata().content_type;
            let etag = o.etag();
            let bytes = match o.body() {
                Some(body) => body.bytes().await.map_err(worker_err("R2 body"))?,
                None => Vec::new(),
            };
            Ok(Some(Blob { bytes: bytes.into(), content_type, etag }))
        })
        .await
    }

    async fn delete(&self, bucket: &str, key: &str) -> Result<()> {
        let b = self.bucket(bucket)?;
        let key = key.to_owned();
        send(async move { again(r2, || b.delete(&key)).await.map_err(worker_err("R2 delete")) }).await
    }

    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        let b = self.bucket(bucket)?;
        let prefix = prefix.to_owned();
        send(async move {
            let page = again(r2, || {
                let mut req = b.list().prefix(prefix.clone()).limit(limit.clamp(1, 1000) as u32).include(vec![Include::HttpMetadata]);
                if let Some(c) = &cursor {
                    req = req.cursor(c.clone());
                }
                req.execute()
            })
            .await
            .map_err(worker_err("R2 list"))?;
            let items = page
                .objects()
                .iter()
                .map(|o| BlobInfo { key: o.key(), size: o.size(), etag: o.etag(), content_type: o.http_metadata().content_type })
                .collect();
            Ok(BlobList { items, cursor: if page.truncated() { page.cursor() } else { None } })
        })
        .await
    }

    async fn presign(&self, bucket: &str, key: &str, method: PresignMethod, expires_in: Duration) -> Result<PresignedRequest> {
        self.bindings.bucket(bucket)?;
        let expires_at = now() + expires_in;
        let method = match method {
            PresignMethod::Get => "GET",
            PresignMethod::Put => "PUT",
        };
        let key_bytes = self.signing_key()?;
        let url = sign_url(&self.base_url()?, key_bytes.as_bytes(), method, bucket, key, expires_at.as_millis().div_euclid(1000));
        Ok(PresignedRequest { method: method.to_owned(), url, headers: BTreeMap::new(), expires_at })
    }

    async fn create_upload(&self, bucket: &str, key: &str, content_type: Option<String>) -> Result<String> {
        let b = self.bucket(bucket)?;
        let name = key.to_owned();
        let id = send(async move {
            let meta = HttpMetadata { content_type, ..Default::default() };
            let upload = b.create_multipart_upload(name).http_metadata(meta).execute().await.map_err(worker_err("R2 upload"))?;
            Ok::<_, Error>(upload.upload_id().await)
        })
        .await?;
        self.record(UploadAt { bucket, key, id: &id }, STARTED.to_owned(), WriteKind::Put(serde_json::json!({}))).await?;
        Ok(id)
    }

    async fn put_part(&self, at: UploadAt<'_>, number: u32, bytes: Bytes) -> Result<()> {
        let upload = self.bucket(at.bucket)?.resume_multipart_upload(at.key, at.id).map_err(worker_err("R2 upload"))?;
        send(async move {
            let part = again(r2, || upload.upload_part(number as u16, Data::Bytes(bytes.to_vec()))).await.map_err(|e| upload_err(at, e))?;
            self.record_part(at, number, bytes.len() as u64, part.etag()).await
        })
        .await
    }

    async fn presign_part(&self, at: UploadAt<'_>, number: u32, expires_in: Duration) -> Result<PresignedRequest> {
        self.bindings.bucket(at.bucket)?;
        let expires_at = now() + expires_in;
        let key = self.signing_key()?;
        let url = sign_part_url(&self.base_url()?, key.as_bytes(), at, number, expires_at.as_millis().div_euclid(1000));
        Ok(PresignedRequest { method: "PUT".to_owned(), url, headers: BTreeMap::new(), expires_at })
    }

    async fn parts(&self, at: UploadAt<'_>) -> Result<Vec<UploadPart>> {
        let mut q = QueryRequest { table: UPLOADS.to_owned(), index: None, pk: upload_partition(at), sort: None, descending: false, limit: MAX_QUERY_LIMIT, cursor: None };
        let (mut parts, mut started) = (Vec::new(), false);
        loop {
            let page = self.uploads.query(q.clone()).await?;
            for d in page.items {
                match d.body {
                    _ if d.sk == STARTED => started = true,
                    Some(b) => parts.push(serde_json::from_value(b)?),
                    None => {}
                }
            }
            q.cursor = page.cursor;
            if q.cursor.is_none() {
                return if started { Ok(parts) } else { Err(at.gone()) };
            }
        }
    }

    async fn complete_upload(&self, at: UploadAt<'_>, parts: &[UploadPart]) -> Result<()> {
        let upload = self.bucket(at.bucket)?.resume_multipart_upload(at.key, at.id).map_err(worker_err("R2 upload"))?;
        let parts = parts.to_vec();
        let done = send(async move {
            let parts: Vec<_> = parts.into_iter().map(|p| worker::UploadedPart::new(p.number as u16, p.etag)).collect();
            Ok::<_, Error>(upload.complete(parts).await.map(|_| ()))
        });
        done.await?.map_err(|e| upload_err(at, e))?;
        self.record(at, STARTED.to_owned(), WriteKind::Delete).await // the parts expire
    }

    async fn abort_upload(&self, at: UploadAt<'_>) -> Result<()> {
        let upload = self.bucket(at.bucket)?.resume_multipart_upload(at.key, at.id).map_err(worker_err("R2 upload"))?;
        send(async move { Ok::<_, Error>(upload.abort().await) }).await?.map_err(|e| upload_err(at, e))?;
        self.record(at, STARTED.to_owned(), WriteKind::Delete).await
    }

    async fn presign_end(&self, at: UploadAt<'_>, _: u32, expires_in: Duration) -> Result<UploadLinks> {
        self.bindings.bucket(at.bucket)?;
        let (expires_at, key, base) = (now() + expires_in, self.signing_key()?, self.base_url()?);
        let link = |method: &str| {
            let url = sign_end_url(&base, key.as_bytes(), at, method, expires_at.as_millis().div_euclid(1000));
            PresignedRequest { method: method.to_owned(), url, headers: BTreeMap::new(), expires_at }
        };
        Ok(UploadLinks { complete: link("POST"), abort: link("DELETE"), how: Finish::Rondine })
    }
}

/// Serves a presigned request on [`crate::presign::BLOB_ROUTE`].
pub async fn serve(blobs: &R2Blobs, mut req: Request) -> worker::Result<Response> {
    let url = req.url()?;
    let method = req.method().to_string();
    let key = match blobs.signing_key() {
        Ok(k) => k,
        Err(e) => {
            worker::console_error!("rondine: {e}");
            return Response::error("presigned URLs are not configured", 500);
        }
    };
    let v = match verify(key.as_bytes(), &method, url.path(), url.query(), now().as_millis().div_euclid(1000)) {
        Ok(v) => v,
        Err(why) => return Response::error(format!("forbidden: {why}"), 403),
    };
    let bucket = match blobs.bucket(&v.bucket) {
        Ok(b) => b,
        Err(_) => return Response::error("not found", 404),
    };
    match method.as_str() {
        "GET" => {
            let range = match req.headers().get("range")? {
                None => None,
                Some(h) => match parse_range(&h) {
                    Some(r) => Some(r),
                    None => return Response::error("unsupported Range header", 416),
                },
            };
            let (o, bytes, content_range) = match range {
                None => {
                    let Some(o) = bucket.get(&v.key).execute().await? else { return Response::error("not found", 404) };
                    let bytes = match o.body() {
                        Some(b) => b.bytes().await?,
                        None => Vec::new(),
                    };
                    (o, bytes, None)
                }
                Some(range) => match read_range(&bucket, &v.key, range).await {
                    Ok(Some(r)) => {
                        let last = (r.start + r.bytes.len() as u64).saturating_sub(1);
                        let content_range = format!("bytes {}-{last}/{}", r.start, r.total);
                        (r.object, r.bytes, Some(content_range))
                    }
                    Ok(None) => return Response::error("not found", 404),
                    Err(e) if e.kind() == rondine::ErrorKind::Invalid => {
                        let total = bucket.head(&v.key).await?.map(|o| o.size());
                        let res = Response::error(e.message(), 416)?;
                        return match total {
                            Some(t) => {
                                let headers = worker::Headers::new();
                                headers.set("content-range", &format!("bytes */{t}"))?;
                                Ok(res.with_headers(headers))
                            }
                            None => Ok(res),
                        };
                    }
                    Err(e) => {
                        worker::console_error!("rondine: presigned range read: {e}");
                        return Response::error("storage unavailable", 503);
                    }
                },
            };
            let headers = worker::Headers::new();
            let meta = o.http_metadata();
            for (name, value) in [
                ("content-type", meta.content_type),
                ("content-disposition", meta.content_disposition),
                ("content-encoding", meta.content_encoding),
                ("content-language", meta.content_language),
            ] {
                if let Some(v) = value {
                    headers.set(name, &v)?;
                }
            }
            headers.set("etag", &o.http_etag())?;
            headers.set("accept-ranges", "bytes")?;
            let res = Response::from_bytes(bytes)?;
            Ok(match content_range {
                Some(cr) => {
                    headers.set("content-range", &cr)?;
                    res.with_status(206).with_headers(headers)
                }
                None => res.with_headers(headers),
            })
        }
        "POST" | "DELETE" => {
            let Some((id, _)) = v.part else { return Response::error("method not allowed", 405) };
            let at = UploadAt { bucket: &v.bucket, key: &v.key, id: &id };
            let done = if method == "POST" {
                let body = req.bytes().await?;
                rondine::hand_over::finish_handed(blobs, at, &body).await
            } else {
                blobs.abort_upload(at).await
            };
            match done {
                Ok(()) => Ok(Response::empty()?.with_status(200)),
                Err(e) if e.kind() == rondine::ErrorKind::NotFound => Response::error(e.message(), 404),
                Err(e) if e.kind() == rondine::ErrorKind::Invalid => Response::error(e.message(), 400),
                Err(e) => {
                    worker::console_error!("rondine: ending an upload: {e}");
                    Response::error("storage unavailable", 503)
                }
            }
        }
        "PUT" if v.part.is_some() => {
            let (id, number) = v.part.unwrap_or_default();
            // R2 has to know the length of a stream; the part never is in the Worker's memory
            let size = req.headers().get("content-length")?.and_then(|l| l.parse::<u64>().ok());
            let (Some(size), Some(body)) = (size, req.inner().body()) else { return Response::error("a part needs a body and its content-length", 411) };
            if size > MAX_PART_BYTES {
                return Response::error("the part is too large", 413);
            }
            match blobs.upload_part(UploadAt { bucket: &v.bucket, key: &v.key, id: &id }, number, size, body.into()).await {
                Ok(()) => Ok(Response::empty()?.with_status(200)),
                Err(e) if e.kind() == rondine::ErrorKind::NotFound => Response::error(e.message(), 404),
                Err(e) => {
                    worker::console_error!("rondine: part {number}: {e}");
                    Response::error("storage unavailable", 503)
                }
            }
        }
        "PUT" => {
            let content_type = req.headers().get("content-type")?;
            let bytes = req.bytes().await?;
            bucket.put(&v.key, bytes).http_metadata(HttpMetadata { content_type, ..Default::default() }).execute().await?;
            Ok(Response::empty()?.with_status(200))
        }
        _ => Response::error("method not allowed", 405),
    }
}
