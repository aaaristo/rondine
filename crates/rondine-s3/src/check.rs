//! What a server that calls itself compatible with S3 can really do. Lists of providers get old, so this tries it.

use crate::{buckets, S3BlobStore};
use aws_sdk_s3::Client;
use bytes::Bytes;
use rondine::blob::{BlobStore, PresignMethod, PresignedRequest};
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::{HeaderMap, HeaderName, HeaderValue, Method};
use rondine::limits::MIN_PART_BYTES;
use rondine::upload::UploadAt;
use rondine::{Error, Result};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Something Rondine uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Need {
    /// Links to download and upload a file, and no access without one.
    Links,
    /// Uploads in parts, also with links.
    Parts,
    /// Links that work from the scripts of a website.
    Cors,
    /// Deleting the parts of uploads that nobody completed.
    UploadsExpire,
    /// Keeping files that were overwritten or deleted.
    Backups,
}

/// What it means that a server can't do something.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IfMissing {
    /// Apps can't use this storage.
    Refuse,
    /// Not for an environment whose data must not be lost.
    RefuseInProduction,
    /// The app does it itself, with [`S3BlobStore::abort_unfinished`].
    CleanUp,
    /// Only websites notice.
    Warn,
}

impl Need {
    pub const ALL: [Need; 5] = [Need::Links, Need::Parts, Need::Cors, Need::UploadsExpire, Need::Backups];

    pub fn if_missing(self) -> IfMissing {
        match self {
            Need::Links | Need::Parts => IfMissing::Refuse,
            Need::Backups => IfMissing::RefuseInProduction,
            Need::UploadsExpire => IfMissing::CleanUp,
            Need::Cors => IfMissing::Warn,
        }
    }

    /// For people.
    pub fn what(self) -> &'static str {
        match self {
            Need::Links => "links to download and upload files",
            Need::Parts => "uploads in parts",
            Need::Cors => "links that browsers can use (CORS)",
            Need::UploadsExpire => "deleting unfinished uploads",
            Need::Backups => "keeping deleted files",
        }
    }
}

const ORIGIN: &str = "https://rondine.example.com";
/// With what servers and proxies like to change.
const KEY: &str = "a folder/b+c%20ü.txt";

/// What [`check`] found.
#[derive(Debug)]
pub struct Found {
    /// What is wrong, for each need.
    pub needs: Vec<(Need, std::result::Result<(), String>)>,
    /// The bucket it couldn't delete again, and why.
    pub left: Option<(String, Error)>,
}

/// Tries everything in a new bucket, and deletes it again. Its name starts with `prefix`, which has up to 50 characters. Fails
/// if the bucket can't be created.
pub async fn check(client: &Client, prefix: &str) -> Result<Found> {
    let mut b = [0u8; 6];
    getrandom::getrandom(&mut b).map_err(|e| Error::internal(e.to_string()))?;
    let name = &format!("{prefix}-{}", b.iter().map(|x| format!("{x:02x}")).collect::<String>());
    buckets::create(client, name).await?;
    let store = S3BlobStore::new(client.clone(), Arc::new(HashMap::from([(name.to_owned(), name.to_owned())])));
    // some servers let their owner create a bucket that exists
    let there = match store.list(name, "", None, 1).await {
        Ok(page) => page,
        Err(e) => {
            // only works if it is empty, so no file of somebody else is lost
            let left = client.delete_bucket().bucket(name).send().await.is_err();
            let left = if left { format!("; the new bucket `{name}` is left") } else { String::new() };
            return Err(Error::new(e.kind(), format!("{}{left}", e.message())));
        }
    };
    if !there.items.is_empty() {
        return Err(Error::conflict(format!("the bucket `{name}` exists already")));
    }
    let mut needs = Vec::new();
    for need in Need::ALL {
        let tried = match need {
            Need::Links => links(&store, name).await,
            Need::Parts => parts(&store, name).await,
            Need::Cors => cors(client, &store, name).await,
            Need::UploadsExpire => uploads_expire(client, name).await,
            Need::Backups => backups(client, &store, name).await,
        };
        needs.push((need, tried.map_err(|e| e.message().to_owned())));
    }
    // an upload that failed halfway; if this fails, deleting the bucket says so
    let _ = store.abort_started_before(name, None).await;
    let left = buckets::delete(client, name).await.err().map(|e| (name.to_owned(), e));
    Ok(Found { needs, left })
}

fn ensure(ok: bool, why: impl FnOnce() -> String) -> Result<()> {
    if ok { Ok(()) } else { Err(Error::internal(why())) }
}

async fn send(method: Method, url: &str, headers: &[(&str, &str)], body: Bytes) -> Result<FetchResponse> {
    let invalid = |e: &dyn std::fmt::Display| Error::internal(e.to_string());
    let mut all = HeaderMap::new();
    for (k, v) in headers {
        all.insert(HeaderName::from_bytes(k.as_bytes()).map_err(|e| invalid(&e))?, HeaderValue::from_str(v).map_err(|e| invalid(&e))?);
    }
    let timeout = Duration::from_secs(60);
    rondine_fetch::fetch(FetchRequest { method, url: url.to_owned(), headers: all, body, timeout, follow_redirects: false, public_only: false, service: None, confidential: true }).await
}

/// What a client does with a link.
async fn follow(link: &PresignedRequest, more: &[(&str, &str)], body: Bytes) -> Result<FetchResponse> {
    let method = Method::from_bytes(link.method.as_bytes()).map_err(|e| Error::internal(e.to_string()))?;
    let headers: Vec<_> = link.headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).chain(more.iter().copied()).collect();
    send(method, &link.url, &headers, body).await
}

const MINUTE: Duration = Duration::from_secs(60);

async fn links(store: &S3BlobStore, name: &str) -> Result<()> {
    let put = store.presign(name, KEY, PresignMethod::Put, MINUTE).await?;
    let res = follow(&put, &[("content-type", "text/plain")], Bytes::from_static(b"hello")).await?;
    ensure(res.status.is_success(), || format!("a link to upload answered {}", res.status))?;
    let get = store.presign(name, KEY, PresignMethod::Get, MINUTE).await?;
    let res = follow(&get, &[], Bytes::new()).await?;
    ensure(res.status.as_u16() == 200 && res.body == "hello", || format!("a link to download answered {}", res.status))?;
    let kind = res.headers.get("content-type").and_then(|v| v.to_str().ok());
    ensure(kind == Some("text/plain"), || format!("a file uploaded as text/plain came back as {kind:?}"))?;
    let res = follow(&get, &[("range", "bytes=1-2")], Bytes::new()).await?;
    ensure(res.status.as_u16() == 206 && res.body == "el", || format!("a link to download ignores ranges: {}", res.status))?;
    let bare = get.url.split('?').next().unwrap_or_default();
    let res = send(Method::GET, bare, &[], Bytes::new()).await?;
    ensure(!res.status.is_success(), || "anyone can read the files without a link".to_owned())?;
    let listed = store.list(name, "a folder/", None, 10).await?;
    ensure(listed.items.iter().map(|i| i.key.as_str()).eq([KEY]), || format!("the file `{KEY}` is listed as {:?}", listed.items))
}

async fn parts(store: &S3BlobStore, name: &str) -> Result<()> {
    let key = "parts.bin";
    let id = store.create_upload(name, key, None).await?;
    let at = UploadAt { bucket: name, key, id: &id };
    let first = Bytes::from(vec![1u8; MIN_PART_BYTES as usize]);
    let res = follow(&store.presign_part(at, 1, MINUTE).await?, &[], first).await?;
    ensure(res.status.is_success(), || format!("a link to upload a part answered {}", res.status))?;
    store.put_part(at, 2, Bytes::from_static(b"end")).await?;
    let parts = store.parts(at).await?;
    let sizes: Vec<_> = parts.iter().map(|p| (p.number, p.size)).collect();
    ensure(sizes == [(1, MIN_PART_BYTES), (2, 3)], || format!("the parts are listed as {sizes:?}"))?;
    store.complete_upload(at, &parts).await?;
    let size = store.head(name, key).await?.map(|i| i.size);
    ensure(size == Some(MIN_PART_BYTES + 3), || format!("the file made of parts has the size {size:?}"))
}

async fn cors(client: &Client, store: &S3BlobStore, name: &str) -> Result<()> {
    buckets::ensure_cors(client, name, &[ORIGIN.to_owned()]).await?;
    let link = store.presign(name, KEY, PresignMethod::Put, MINUTE).await?;
    let asks = [("origin", ORIGIN), ("access-control-request-method", "PUT"), ("access-control-request-headers", "content-type")];
    let mut last = String::new();
    // some servers take a moment to apply it
    for _ in 0..10 {
        let res = send(Method::OPTIONS, &link.url, &asks, Bytes::new()).await?;
        let allowed = res.headers.get("access-control-allow-origin").and_then(|v| v.to_str().ok());
        if res.status.is_success() && matches!(allowed, Some(ORIGIN | "*")) {
            return Ok(());
        }
        last = format!("the question of a browser got {} and allows {allowed:?}", res.status);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(Error::internal(last))
}

async fn uploads_expire(client: &Client, name: &str) -> Result<()> {
    buckets::ensure_uploads_expire(client, name, false).await?;
    ensure(!buckets::ensure_uploads_expire(client, name, true).await?, || "the server forgot the rule".to_owned())
}

async fn backups(client: &Client, store: &S3BlobStore, name: &str) -> Result<()> {
    buckets::ensure_backups(client, name, 7, false).await?;
    ensure(!buckets::ensure_backups(client, name, 7, true).await?, || "the server forgot the setting".to_owned())?;
    let key = "kept.txt";
    for text in ["old", "new"] {
        store.put(name, key, text.into(), None).await?;
    }
    store.delete(name, key).await?;
    ensure(store.get(name, key).await?.is_none(), || "a deleted file is still there".to_owned())?;
    let mut kept = buckets::versions(client, name, key).await?;
    kept.sort();
    ensure(kept == ["new", "old"], || format!("of two deleted versions, it kept {kept:?}"))
}
