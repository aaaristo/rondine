//! An upload that somebody else finishes, with nothing but links.
//!
//! The app that owns the bucket starts the upload and gives the [`HandedUpload`] away, for example in a request to
//! another app. Whoever has it can write this one file and nothing else, until it expires. The file appears, and
//! `#[on_upload]` runs, when the other party has finished it.
//!
//! ```ignore
//! // the owner of the bucket: at most 2 GiB, within 6 hours
//! let place = ctx.bucket::<Uploads>().upload(format!("scanned/{id}")).hand_over(2 << 30, 6.hours()).await?;
//! ctx.app("scanner").post("/files").json(&NewFile { id, deliver_to: place }).await?;
//!
//! // the other party, in a job; in a handler it is `writer(&ctx)`
//! let mut out = new_file.deliver_to.writer(&job)?;
//! while let Some(piece) = next_piece().await? {
//!     out.write(piece).await?;
//! }
//! out.finish().await?;
//! ```
//!
//! **Trying again is harmless:** start with a new writer and send the same file. If it was finished before, `finish`
//! notices and succeeds. So the key must not have a file yet when the upload is handed over, and nothing else should
//! write to it.
//!
//! **Give it only to somebody who may decide what is in this file.** The storage checks the key and the expiry. The
//! writer checks the size, but somebody who uses the links without it could send more. On Azure, whoever has the links
//! can also replace the file until they expire, even after it was finished or given up.
//!
//! Treat it like a password: the links work for everybody who has them.

use crate::blob::{check_expiry, BlobStore, Bucket, PresignedRequest};
use crate::ctx::Ctx;
use crate::error::{Error, ErrorKind, Result};
use crate::fetch::{FetchRequest, FetchResponse};
use crate::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use crate::limits::{MAX_BODY_BYTES, MAX_FETCH_TIMEOUT, MAX_HANDED_PARTS, MAX_PART_BYTES};
use crate::time::Timestamp;
use crate::upload::{check_part_size, StartUpload, UploadAt, UploadPart, MIB};
use crate::BoxFuture;
use bytes::Bytes;
use futures::stream::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// How often a request is sent before the writer gives up.
const ATTEMPTS: u32 = 5;

/// An upload for somebody else, with the links to write, finish or give up this one file; see
/// [`hand_over`](crate::hand_over). It can be sent as JSON: up to 100 links, so up to about 250 KB.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandedUpload {
    /// The size of every part but the last.
    pub part_size: u64,
    /// The size of the file, if the owner knew it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// The file may not be larger.
    pub max_size: u64,
    pub expires_at: Timestamp,
    parts: Vec<PresignedRequest>,
    links: UploadLinks,
}

/// What an adapter adds to the links of the parts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadLinks {
    pub complete: PresignedRequest,
    pub abort: PresignedRequest,
    pub how: Finish,
}

/// What the request that finishes the file has to say.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Finish {
    /// S3 and Cloud Storage: every part with its ETag. `check` is a `HEAD` of the file.
    Etags { check: PresignedRequest },
    /// Azure: the ids of the blocks of all parts that are possible.
    Blocks { ids: Vec<String> },
    /// Rondine serves the links itself, and [`finish_handed`] answers.
    Rondine,
}

/// The body for [`Finish::Rondine`].
#[derive(Serialize, Deserialize)]
struct Finished {
    parts: usize,
    size: u64,
}

/// For adapters that serve the links themselves: finishes the upload, or finds that it was finished before.
pub async fn finish_handed(store: &dyn BlobStore, at: UploadAt<'_>, body: &[u8]) -> Result<()> {
    let want: Finished = serde_json::from_slice(body).map_err(|e| Error::invalid(format!("expected the number of parts and the size: {e}")))?;
    let gone = match store.parts(at).await {
        Ok(mut parts) => {
            parts.sort_by_key(|p| p.number);
            let whole = parts.iter().zip(1..).all(|(p, n)| p.number == n);
            if !whole || parts.is_empty() || parts.len() != want.parts || parts.iter().map(|p| p.size).sum::<u64>() != want.size {
                return Err(Error::invalid("the parts that arrived are not the whole file"));
            }
            match store.complete_upload(at, &parts).await {
                Err(e) if e.kind() == ErrorKind::NotFound => e,
                done => return done,
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => e,
        Err(e) => return Err(e),
    };
    match store.head(at.bucket, at.key).await? {
        Some(file) if file.size == want.size => Ok(()),
        _ => Err(gone),
    }
}

/// The size of the parts, so that `max` bytes need at most [`MAX_HANDED_PARTS`].
fn plan(max: u64, part_size: Option<u64>) -> Result<(u64, u32)> {
    let limit = u64::from(MAX_HANDED_PARTS);
    if max == 0 {
        return Err(Error::invalid("an empty file can't be handed over"));
    }
    if max > limit * MAX_PART_BYTES {
        return Err(Error::limit_exceeded(format!("an upload for somebody else has at most {} MiB", limit * MAX_PART_BYTES / MIB)));
    }
    let needed = max.div_ceil(limit).div_ceil(MIB) * MIB;
    let part_size = part_size.unwrap_or(needed.max(16 * MIB));
    check_part_size(part_size)?;
    let parts = max.div_ceil(part_size);
    if parts > limit {
        return Err(Error::limit_exceeded(format!("an upload for somebody else has at most {limit} parts; this one needs parts of at least {} MiB", needed / MIB)));
    }
    Ok((part_size, parts as u32))
}

impl<B: Bucket> StartUpload<B> {
    /// Starts the upload for somebody else, who finishes it with the returned links and can do nothing else with them;
    /// see [`hand_over`](crate::hand_over). `max_bytes` is the most the file can have: 9500 MiB at most.
    ///
    /// `Conflict` if there is a file with this key. On AWS, the links can end before `expires_in`, together with the
    /// temporary credentials of the function that made them.
    pub async fn hand_over(mut self, max_bytes: u64, expires_in: Duration) -> Result<HandedUpload> {
        check_expiry(expires_in)?;
        if self.size.is_some_and(|s| s > max_bytes) {
            return Err(Error::invalid("the file is larger than the most it can have"));
        }
        let (part_size, count) = plan(self.size.unwrap_or(max_bytes), self.part_size)?;
        self.part_size = Some(part_size);
        let (store, size) = (self.store.clone(), self.size);
        crate::names::validate_blob_key(&self.key).map_err(Error::invalid)?;
        if store.head(B::NAME, &self.key).await?.is_some() {
            return Err(Error::conflict(format!("there is a file `{}` already; hand over an upload to a new key", self.key)));
        }
        let upload = self.start().await?;
        let at = upload.at();
        let links = async {
            // on Google Cloud every link is a request
            let parts = futures::stream::iter(1..=count).map(|n| store.presign_part(at, n, expires_in)).buffered(16).try_collect::<Vec<_>>().await?;
            Ok((parts, store.presign_end(at, count, expires_in).await?))
        };
        match links.await {
            Ok((parts, links)) => {
                let expires_at = links.complete.expires_at;
                Ok(HandedUpload { part_size, size, max_size: size.unwrap_or(max_bytes), expires_at, parts, links })
            }
            Err(e) => {
                let _ = upload.abort().await; // otherwise the cloud deletes it later
                Err(e)
            }
        }
    }
}

/// What can send the parts: a [`Ctx`], or the job of `rondine-jobs`.
pub trait Sends: Send + Sync {
    fn send(&self, req: FetchRequest) -> BoxFuture<'_, Result<FetchResponse>>;
    /// Before something is tried again.
    fn wait(&self, d: Duration) -> BoxFuture<'_, ()>;
}

/// Requests of a handler have up to 6 MB, so it needs an upload with `.part_size(5 << 20)`: up to 500 MiB.
impl Sends for Ctx {
    fn send(&self, mut req: FetchRequest) -> BoxFuture<'_, Result<FetchResponse>> {
        Box::pin(async move {
            if req.body.len() > MAX_BODY_BYTES {
                return Err(Error::limit_exceeded("a handler sends up to 6 MB in one request: hand the upload over with `.part_size(5 << 20)`, or write it in a job"));
            }
            req.timeout = req.timeout.min(MAX_FETCH_TIMEOUT);
            self.platform().fetch(req).await
        })
    }
    fn wait(&self, d: Duration) -> BoxFuture<'_, ()> {
        Box::pin(self.sleep(d))
    }
}

impl HandedUpload {
    /// Writes the file piece by piece. It needs the memory of one part.
    pub fn writer<'a>(&'a self, via: &'a dyn Sends) -> Result<HandedWriter<'a>> {
        // it may come from somebody else
        check_part_size(self.part_size)?;
        if self.parts.len() > MAX_HANDED_PARTS as usize || self.max_size.div_ceil(self.part_size) > self.parts.len() as u64 || self.size.is_some_and(|s| s > self.max_size) {
            return Err(Error::invalid("the links don't fit the size of the upload"));
        }
        if let Finish::Blocks { ids } = &self.links.how {
            if ids.len() != self.parts.len() {
                return Err(Error::invalid("the links don't fit their blocks"));
            }
        }
        Ok(HandedWriter { to: self, via, public_only: false, buffer: Vec::new(), sent: Vec::new(), over: false, failed: false })
    }

    /// Gives up: what was sent is deleted, and nobody can finish the file any more. On Azure the links go on working until
    /// they expire. Nothing happens if the upload is already over; a file that is finished stays.
    pub async fn abort(&self, via: &dyn Sends) -> Result<()> {
        // on Azure it is a block that marks the end
        let body = if matches!(self.links.how, Finish::Blocks { .. }) { Bytes::from_static(b"-") } else { Bytes::new() };
        let res = send(via, &self.links.abort, body, false).await?;
        if res.status.is_success() || res.status == StatusCode::NOT_FOUND { Ok(()) } else { Err(self.refused(&res)) }
    }

    fn refused(&self, res: &FetchResponse) -> Error {
        let code = crate::hand_over::code(&res.body).map(|c| format!(" ({c})")).unwrap_or_default();
        match res.status {
            StatusCode::NOT_FOUND => Error::not_found("the upload is over: it was given up, or it is too old"),
            StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => Error::invalid(format!("the storage refused the link{code}; it was valid until {}", self.expires_at)),
            s => Error::invalid(format!("the storage answered {s}{code}")),
        }
    }
}

/// The code of an error in XML.
fn code(body: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(body.get(..2000).unwrap_or(body)).into_owned();
    let (_, rest) = text.split_once("<Code>")?;
    rest.split_once("</Code>").map(|(code, _)| code.to_owned())
}

/// Sends a request with a link, again if the storage has a problem.
async fn send(via: &dyn Sends, link: &PresignedRequest, body: Bytes, public_only: bool) -> Result<FetchResponse> {
    let bad = |what: &str| Error::invalid(format!("the link has a bad {what}"));
    let mut headers = HeaderMap::new();
    for (k, v) in &link.headers {
        headers.insert(HeaderName::from_bytes(k.as_bytes()).map_err(|_| bad("header"))?, HeaderValue::from_str(v).map_err(|_| bad("header"))?);
    }
    if !(link.url.starts_with("https://") || link.url.starts_with("http://")) {
        return Err(bad("address"));
    }
    let method = Method::from_bytes(link.method.as_bytes()).map_err(|_| bad("method"))?;
    let req = FetchRequest { method, url: link.url.clone(), headers, body, timeout: Duration::from_secs(600), follow_redirects: false, service: None, confidential: true, public_only };
    req.check_address()?;
    let mut attempt = 1;
    loop {
        let failed = match via.send(req.clone()).await {
            // S3 and Cloud Storage may start to answer before they know
            Ok(r) if r.status.is_success() && String::from_utf8_lossy(&r.body).contains("<Error>") => Error::unavailable("the storage could not finish the file"),
            Ok(r) if r.status.is_server_error() || [StatusCode::TOO_MANY_REQUESTS, StatusCode::REQUEST_TIMEOUT].contains(&r.status) => {
                Error::unavailable(format!("the storage answered {}", r.status))
            }
            Ok(r) => return Ok(r),
            Err(e) if e.kind() == ErrorKind::Unavailable => e,
            Err(e) => return Err(e),
        };
        if attempt == ATTEMPTS {
            return Err(failed);
        }
        via.wait(Duration::from_millis(500 << attempt)).await;
        attempt += 1;
    }
}

/// Writes the file of a [`HandedUpload`]. It appears with [`finish`](HandedWriter::finish).
pub struct HandedWriter<'a> {
    to: &'a HandedUpload,
    via: &'a dyn Sends,
    public_only: bool,
    buffer: Vec<u8>,
    /// What was sent, in order.
    sent: Vec<UploadPart>,
    /// The storage doesn't know the upload any more. Only `finish` can tell whether it was finished before.
    over: bool,
    failed: bool,
}

impl HandedWriter<'_> {
    /// For links that come from somebody you don't trust: they must lead to the public internet, see
    /// [`Fetch::public_only`](crate::fetch::Fetch::public_only). Links of `rondine start` don't.
    pub fn public_only(mut self) -> Self {
        self.public_only = true;
        self
    }

    fn total(&self) -> u64 {
        self.sent.iter().map(|p| p.size).sum::<u64>() + self.buffer.len() as u64
    }

    /// Adds to the file. After an error, start again with a new writer.
    pub async fn write(&mut self, bytes: impl AsRef<[u8]>) -> Result<()> {
        self.usable()?;
        let mut rest = bytes.as_ref();
        let max = self.to.size.unwrap_or(self.to.max_size);
        if self.total() + rest.len() as u64 > max {
            self.failed = true;
            return Err(Error::limit_exceeded(format!("the file is larger than the {max} bytes it may have")));
        }
        while !rest.is_empty() {
            // a full part waits for the next byte, so that the last one is never empty
            if self.buffer.len() as u64 == self.to.part_size {
                self.send_part().await?;
            }
            let (now, later) = rest.split_at(rest.len().min(self.to.part_size as usize - self.buffer.len()));
            self.buffer.extend_from_slice(now);
            rest = later;
        }
        Ok(())
    }

    fn usable(&self) -> Result<()> {
        if self.failed { Err(Error::invalid("writing the file failed before; start again with a new writer")) } else { Ok(()) }
    }

    async fn send_part(&mut self) -> Result<()> {
        self.failed = true;
        let body = Bytes::from(std::mem::take(&mut self.buffer));
        let (number, size) = (self.sent.len() as u32 + 1, body.len() as u64);
        let mut etag = String::new();
        if !self.over {
            let link = self.to.parts.get(number as usize - 1).ok_or_else(|| Error::internal("a part without a link"))?;
            let res = send(self.via, link, body, self.public_only).await?;
            match res.status {
                s if s.is_success() => etag = res.header_str("etag").unwrap_or_default().to_owned(),
                StatusCode::NOT_FOUND => self.over = true,
                _ => return Err(self.to.refused(&res)),
            }
        }
        self.sent.push(UploadPart { number, size, etag });
        self.failed = false;
        Ok(())
    }

    /// Sends the rest; now the file exists, and its owner hears about it. Succeeds too if the same file was finished
    /// before. `NotFound` if the upload was given up.
    pub async fn finish(mut self) -> Result<()> {
        self.usable()?;
        let total = self.total();
        if total == 0 {
            return Err(Error::invalid("the file is empty"));
        }
        if let Some(size) = self.to.size.filter(|s| *s != total) {
            return Err(Error::invalid(format!("the file has {total} bytes instead of {size}")));
        }
        self.send_part().await?;
        let links = &self.to.links;
        let body = match &links.how {
            Finish::Etags { check } if self.over => return self.check(check, total).await,
            Finish::Etags { .. } => etags(&self.sent)?,
            Finish::Blocks { ids } => blocks(&ids[..self.sent.len()])?,
            Finish::Rondine => serde_json::to_string(&Finished { parts: self.sent.len(), size: total })?,
        };
        let res = send(self.via, &links.complete, body.into(), self.public_only).await?;
        match (&links.how, res.status) {
            (_, s) if s.is_success() => Ok(()),
            (Finish::Etags { check }, StatusCode::NOT_FOUND) => self.check(check, total).await,
            _ => Err(self.to.refused(&res)),
        }
    }

    /// Whether the file is there. When the upload was handed over, there was none.
    async fn check(&self, link: &PresignedRequest, total: u64) -> Result<()> {
        let res = send(self.via, link, Bytes::new(), self.public_only).await?;
        // without the permission to list files, S3 says 403 when there is none
        if !res.status.is_success() {
            return Err(Error::not_found("the upload is over: it was given up, or it is too old"));
        }
        let size = res.header_str("content-length").and_then(|s| s.parse::<u64>().ok());
        match size {
            Some(s) if s != total => Err(Error::conflict(format!("another file is there: it has {s} bytes instead of {total}"))),
            _ => Ok(()),
        }
    }
}

fn plain(s: &str) -> Result<&str> {
    // the other party gets these from storage or from the links; they have no reason to contain markup
    if s.is_empty() || s.contains(['<', '>', '&']) { Err(Error::internal("the storage returned a part without a usable name")) } else { Ok(s) }
}

fn etags(parts: &[UploadPart]) -> Result<String> {
    let mut xml = String::from("<CompleteMultipartUpload>");
    for p in parts {
        xml.push_str(&format!("<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>", p.number, plain(&p.etag)?));
    }
    Ok(xml + "</CompleteMultipartUpload>")
}

fn blocks(ids: &[String]) -> Result<String> {
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
    for id in ids {
        // `Latest` finds the blocks of a file that was finished before, too
        xml.push_str(&format!("<Latest>{}</Latest>", plain(id)?));
    }
    Ok(xml + "</BlockList>")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_of_a_handed_upload() {
        assert_eq!(plan(1, None).unwrap(), (16 * MIB, 1));
        assert_eq!(plan(1600 * MIB, None).unwrap(), (16 * MIB, 100));
        assert_eq!(plan(1600 * MIB + 1, None).unwrap(), (17 * MIB, 95));
        assert_eq!(plan(9500 * MIB, None).unwrap(), (95 * MIB, 100));
        assert_eq!(plan(9500 * MIB + 1, None).unwrap_err().kind(), ErrorKind::LimitExceeded);
        assert_eq!(plan(500 * MIB, Some(5 * MIB)).unwrap(), (5 * MIB, 100));
        assert!(plan(500 * MIB + 1, Some(5 * MIB)).is_err() && plan(0, None).is_err() && plan(1, Some(MIB)).is_err());
    }

    #[test]
    fn what_finishes_a_file() {
        let part = |number, etag: &str| UploadPart { number, size: 1, etag: etag.into() };
        assert_eq!(etags(&[part(1, "\"a\""), part(2, "\"b\"")]).unwrap(), "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"a\"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>\"b\"</ETag></Part></CompleteMultipartUpload>");
        assert!(etags(&[part(1, "")]).is_err() && blocks(&["</Latest>".into()]).is_err());
        assert_eq!(code(b"<?xml?><Error><Code>AccessDenied</Code></Error>").as_deref(), Some("AccessDenied"));
    }
}
