//! Static files of a web app, served at the same address as the API, so they need no CORS.
//!
//! The deploy crate names the folder: `Environments::new().assets("web/dist")`. `rondine build` puts
//! its files in the release, `rondine up` copies them to a private bucket that Rondine adds to the
//! app ([`BUCKET`]), and [`crate::App::handle_http`] serves them where no endpoint matches.
//!
//! The bucket holds `files/<hash>` (contents), `index/<id>.json` (path → file, one per upload) and
//! `kept.json` (the last file of every path ever deployed: a browser tab that is still open on the
//! previous version can load the scripts that version needs).

use crate::blob::BlobStore;
use crate::ctx::Ctx;
use crate::http::{header, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use crate::time::Timestamp;
use crate::{Error, ErrorKind, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

/// The bucket Rondine adds for the files. Apps can't declare one with this name.
pub const BUCKET: &str = "web-assets";
/// Environment variable with the id of the deployed set of files.
pub const ASSETS_VAR: &str = "RONDINE_ASSETS";
/// Environment variable with a folder to serve from instead (`rondine start`).
pub const ASSETS_DIR_VAR: &str = "RONDINE_ASSETS_DIR";
/// Files are sent whole, so they share the portable response limit.
pub const MAX_FILE_BYTES: usize = crate::limits::MAX_BODY_BYTES;

const KEPT_KEY: &str = "kept.json";
const KEPT_REFRESH_MS: i64 = 60_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Asset {
    /// SHA-256 of the contents, in hex.
    pub hash: String,
    pub content_type: String,
}

/// Path (without a leading `/`) → file.
pub type Index = BTreeMap<String, Asset>;

/// The files of one release, ready to upload.
#[derive(Clone)]
pub struct AssetSet {
    /// Changes whenever a file does.
    pub id: String,
    pub index: Index,
    /// Hash → contents.
    pub files: BTreeMap<String, Bytes>,
}

impl std::fmt::Debug for AssetSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AssetSet").field("id", &self.id).field("files", &self.index.len()).finish()
    }
}

fn file_key(hash: &str) -> String {
    format!("files/{hash}")
}

fn index_key(id: &str) -> String {
    format!("index/{id}.json")
}

async fn read_index(store: &dyn BlobStore, key: &str) -> Result<Option<Index>> {
    match store.get(BUCKET, key).await? {
        Some(b) => serde_json::from_slice(&b.bytes).map(Some).map_err(|e| Error::internal(format!("static files: {key}: {e}"))),
        None => Ok(None),
    }
}

impl AssetSet {
    /// Uploads what `store` doesn't have yet and returns the number of new files. Nothing is
    /// replaced or deleted, so the deployed version keeps working until the app switches to this one.
    pub async fn publish(&self, store: &dyn BlobStore) -> Result<usize> {
        use futures::{StreamExt, TryStreamExt};
        // the index is written last: with it, everything is there
        if store.head(BUCKET, &index_key(&self.id)).await?.is_some() {
            return Ok(0);
        }
        let mut have = BTreeSet::new();
        let mut cursor = None;
        loop {
            let page = store.list(BUCKET, "files/", cursor, 1000).await?;
            have.extend(page.items.into_iter().map(|i| i.key));
            cursor = page.cursor;
            if cursor.is_none() {
                break;
            }
        }
        let new: Vec<_> = self.files.iter().filter(|(h, _)| !have.contains(&file_key(h))).collect();
        futures::stream::iter(new.iter().map(|(hash, bytes)| put(store, file_key(hash), (*bytes).clone())))
            .buffer_unordered(8)
            .try_collect::<Vec<()>>()
            .await?;
        let mut kept = read_index(store, KEPT_KEY).await?.unwrap_or_default();
        kept.extend(self.index.clone());
        put(store, KEPT_KEY.to_owned(), json(&kept)?).await?;
        put(store, index_key(&self.id), json(&self.index)?).await?;
        Ok(new.len())
    }
}

fn json(index: &Index) -> Result<Bytes> {
    serde_json::to_vec(index).map(Bytes::from).map_err(|e| Error::internal(e.to_string()))
}

async fn put(store: &dyn BlobStore, key: String, bytes: Bytes) -> Result<()> {
    let mut last = None;
    for _ in 0..3 {
        match store.put(BUCKET, &key, bytes.clone(), Some("application/octet-stream".to_owned())).await {
            Ok(_) => return Ok(()),
            Err(e) if e.kind() == ErrorKind::Unavailable => last = Some(e),
            Err(e) => return Err(e),
        }
    }
    Err(last.unwrap_or_else(|| Error::unavailable("static files: upload failed")))
}

/// Whether a file or folder may be published: hidden ones (`.env`, `.git`) are not, except the
/// standard `.well-known`.
pub fn is_public(name: &str) -> bool {
    !name.starts_with('.') || name == ".well-known"
}

/// The media type for a file name.
pub fn content_type(path: &str) -> &'static str {
    let ext = path.rsplit('/').next().and_then(|n| n.rsplit_once('.')).map(|(_, e)| e.to_ascii_lowercase()).unwrap_or_default();
    match ext.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json",
        "webmanifest" => "application/manifest+json",
        "txt" => "text/plain; charset=utf-8",
        "md" => "text/markdown; charset=utf-8",
        "xml" => "application/xml",
        "csv" => "text/csv; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "otf" => "font/otf",
        "wasm" => "application/wasm",
        "pdf" => "application/pdf",
        "mp3" => "audio/mpeg",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        _ => "application/octet-stream",
    }
}

/// Whether the name ends in a hash a build tool put there (`index-BX3k9aZ_.js`,
/// `main.8f14e45fceea.css`), so the contents never change under it. Strict on purpose: a missed
/// hash costs one short request per visit, a wrong guess would show old contents for a year.
fn has_build_hash(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    let Some((stem, _)) = name.rsplit_once('.') else { return false };
    let has = |s: &str, f: fn(&u8) -> bool| s.bytes().any(|b| f(&b));
    let hash = |s: &str| {
        let letter_and_digit = has(s, u8::is_ascii_digit) && has(s, u8::is_ascii_alphabetic);
        let hex = s.len() >= 8 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        let word = s.len() == 8 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') && has(s, u8::is_ascii_uppercase);
        letter_and_digit && (hex || word)
    };
    let after_separator = stem.rfind(['-', '.']).is_some_and(|i| hash(&stem[i + 1..]));
    // Vite's hashes may contain `-` themselves
    let last_eight = stem.len() > 9
        && stem.is_char_boundary(stem.len() - 8)
        && matches!(stem.as_bytes()[stem.len() - 9], b'-' | b'.')
        && hash(&stem[stem.len() - 8..]);
    after_separator || last_eight
}

#[derive(Default)]
struct Cache {
    current: Option<(String, Arc<Index>)>,
    kept: Option<(Timestamp, Arc<Index>)>,
}

/// Serves the files and remembers the index between requests.
#[derive(Clone, Default)]
pub(crate) struct Assets(Arc<Mutex<Cache>>);

/// A file that was found: its contents, or only the tag if the browser already has it.
struct Found {
    path: String,
    content_type: String,
    etag: String,
    /// `None`: read it from the bucket.
    bytes: Option<Bytes>,
}

enum Source {
    Dir(String),
    Deployed(String),
}

impl Assets {
    /// The answer to a GET or HEAD that no endpoint takes; `None` if no file fits.
    pub(crate) async fn serve(&self, ctx: &Ctx, req: &RawRequest) -> Option<RawResponse> {
        let set = |name| ctx.var(name).filter(|v| !v.is_empty());
        let source = match (set(ASSETS_DIR_VAR), set(ASSETS_VAR)) {
            (Some(dir), _) => Source::Dir(dir),
            (None, Some(id)) => Source::Deployed(id),
            (None, None) => return None,
        };
        match self.answer(ctx, req, &source).await {
            Ok(res) => res,
            Err(e) => Some(crate::http::ApiError::from(e).into_response()),
        }
    }

    async fn answer(&self, ctx: &Ctx, req: &RawRequest, source: &Source) -> Result<Option<RawResponse>> {
        let Some(path) = crate::app::percent_decode(&req.path) else { return Ok(None) };
        let path = path.trim_start_matches('/').to_owned();
        let name = path.rsplit('/').next().unwrap_or_default().to_owned();
        let page = req.header_str("accept").is_some_and(|a| a.contains("text/html"));

        let candidates = if name.is_empty() {
            vec![format!("{path}index.html")]
        } else {
            vec![path.clone(), format!("{path}/index.html"), format!("{path}.html")]
        };
        for c in &candidates {
            if let Some(f) = self.find(ctx, source, c).await? {
                return self.respond(ctx, req, f, StatusCode::OK).await.map(Some);
            }
        }
        if name.contains('.') {
            if let (Source::Deployed(_), Some(a)) = (source, self.kept(ctx).await?.get(&path)) {
                return self.respond(ctx, req, found(&path, a), StatusCode::OK).await.map(Some);
            }
        }
        // only for a page someone opens: a script with a wrong API path must see a 404
        if page {
            if let Some(f) = self.find(ctx, source, "404.html").await? {
                return self.respond(ctx, req, f, StatusCode::NOT_FOUND).await.map(Some);
            }
            if !name.contains('.') {
                if let Some(f) = self.find(ctx, source, "index.html").await? {
                    return self.respond(ctx, req, f, StatusCode::OK).await.map(Some);
                }
            }
        }
        Ok(None)
    }

    async fn find(&self, ctx: &Ctx, source: &Source, path: &str) -> Result<Option<Found>> {
        match source {
            Source::Dir(dir) => Ok(read_local(dir, path)),
            Source::Deployed(id) => Ok(self.current(ctx, id).await?.get(path).map(|a| found(path, a))),
        }
    }

    async fn current(&self, ctx: &Ctx, id: &str) -> Result<Arc<Index>> {
        if let Some((have, index)) = &self.0.lock().unwrap().current {
            if have == id {
                return Ok(index.clone());
            }
        }
        let store = ctx.platform().blobs();
        let index = read_index(&*store, &index_key(id)).await?.ok_or_else(|| Error::internal(format!("static files {id} are missing")))?;
        let index = Arc::new(index);
        self.0.lock().unwrap().current = Some((id.to_owned(), index.clone()));
        Ok(index)
    }

    async fn kept(&self, ctx: &Ctx) -> Result<Arc<Index>> {
        let now = ctx.now();
        if let Some((read, index)) = &self.0.lock().unwrap().kept {
            if now.as_millis() - read.as_millis() < KEPT_REFRESH_MS {
                return Ok(index.clone());
            }
        }
        let store = ctx.platform().blobs();
        let index = Arc::new(read_index(&*store, KEPT_KEY).await?.unwrap_or_default());
        self.0.lock().unwrap().kept = Some((now, index.clone()));
        Ok(index)
    }

    async fn respond(&self, ctx: &Ctx, req: &RawRequest, f: Found, status: StatusCode) -> Result<RawResponse> {
        let caching = match f.bytes {
            None if status == StatusCode::OK && has_build_hash(&f.path) => "public, max-age=31536000, immutable",
            // may be kept, but the browser asks whether it changed
            _ => "no-cache",
        };
        let base = |status| {
            RawResponse::new(status)
                .with_header("etag", &f.etag)
                .with_header("cache-control", caching)
                .with_header("x-content-type-options", "nosniff")
        };
        let known = req.headers.get_all(header::IF_NONE_MATCH).iter().filter_map(|v| v.to_str().ok());
        let same = known.flat_map(|v| v.split(',')).any(|t| t.trim().trim_start_matches("W/") == f.etag);
        if same && status == StatusCode::OK {
            return Ok(base(StatusCode::NOT_MODIFIED));
        }
        let res = base(status).with_header("content-type", &f.content_type);
        if req.method == Method::HEAD {
            return Ok(res);
        }
        let bytes = match f.bytes {
            Some(b) => b,
            None => {
                let key = file_key(f.etag.trim_matches('"'));
                let blob = ctx.platform().blobs().get(BUCKET, &key).await?;
                blob.ok_or_else(|| Error::internal(format!("static file {} is missing", f.path)))?.bytes
            }
        };
        Ok(res.with_body(bytes))
    }
}

fn found(path: &str, a: &Asset) -> Found {
    Found { path: path.to_owned(), content_type: a.content_type.clone(), etag: format!("\"{}\"", a.hash), bytes: None }
}

/// A file of the folder itself, read on every request so that changes show at once.
fn read_local(dir: &str, path: &str) -> Option<Found> {
    crate::names::validate_blob_key(path).ok()?;
    let mut at = std::path::PathBuf::from(dir);
    for segment in path.split('/') {
        // the same files a release would hold
        if !is_public(segment) {
            return None;
        }
        at.push(segment);
        if std::fs::symlink_metadata(&at).ok()?.is_symlink() {
            return None;
        }
    }
    let meta = std::fs::metadata(&at).ok().filter(|m| m.is_file())?;
    let modified = meta.modified().ok()?.duration_since(std::time::UNIX_EPOCH).ok()?.as_nanos();
    let bytes = Bytes::from(std::fs::read(&at).ok()?);
    let etag = format!("\"{modified:x}-{:x}\"", bytes.len());
    Some(Found { path: path.to_owned(), content_type: content_type(path).to_owned(), etag, bytes: Some(bytes) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_hashes_are_told_from_names() {
        for yes in ["assets/index-BX3k9aZ_.js", "assets/index-B-3k9aZx.js", "main.8f14e45fceea167a.css", "chunk-7QJXKZ2A.js", "a.1a2b3c4d.chunk.js/x-1a2b3c4d.js"] {
            assert!(has_build_hash(yes), "{yes}");
        }
        for no in ["index.html", "my-component.js", "report-version2.js", "my-DataTable.js", "logo-20240101.png", "robots.txt", "LICENSE", "a-é1234567.js"] {
            assert!(!has_build_hash(no), "{no}");
        }
    }

    #[test]
    fn hidden_files_are_private() {
        assert!(is_public(".well-known") && is_public("app.js"));
        assert!(!is_public(".env") && !is_public(".git"));
    }
}
