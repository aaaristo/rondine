//! Presigned blob URLs, served by the Worker itself.
//!
//! R2's S3-compatible presigning needs an S3 API token (an access key pair) inside the
//! Worker, which is a second credential the provisioner would have to mint, rotate and keep
//! in sync with the bucket bindings, and the S3 endpoint does not exist in local emulation.
//! Instead, a presigned URL points at the script's own reserved route
//! `/_rondine/blobs/<bucket>/<key>?x=<expiry>&s=<signature>`, where the signature is an
//! HMAC-SHA256 (key: the `RONDINE_SIGNING_KEY` secret) over the method, logical bucket,
//! key and expiry. The Worker verifies it and streams the object from or to the R2 binding.
//!
//! - A presigned GET is a plain GET: no headers, so it works as a redirect target.
//! - A presigned PUT is `PUT <url>` with no required headers; the client's `content-type`
//!   is stored with the object. It can be replayed until it expires (the same bytes give
//!   the same object).
//! - One part of an upload has `&u=<upload>&n=<number>` too, and the signature covers both.
//! - Finishing an upload (`POST`) or giving it up (`DELETE`) has `&u=<upload>`.
//! - Trade-off: transfers go through the Worker (Workers request bodies are limited to
//!   100 MB on the Free and Pro plans), and each one is billed as a request.

use hmac::{Hmac, Mac};
use sha2::Sha256;

/// Reserved path prefix of presigned blob requests.
pub const BLOB_ROUTE: &str = "/_rondine/blobs/";
/// A header on every answer of that route. Without it, the answer comes from Cloudflare and not from the Worker.
pub const MARK: &str = "rondine-storage";

fn mac(key: &[u8], method: &str, bucket: &str, blob_key: &str, expires: i64) -> Hmac<Sha256> {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    m.update(format!("{method}\n{bucket}\n{blob_key}\n{expires}").as_bytes());
    m
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok()).collect()
}

/// Percent-encodes everything except unreserved characters and `/`.
pub fn encode_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// The presigned URL of `method` on `bucket/key`, valid until `expires` (Unix seconds).
pub fn sign_url(base: &str, key: &[u8], method: &str, bucket: &str, blob_key: &str, expires: i64) -> String {
    let sig = hex(&mac(key, method, bucket, blob_key, expires).finalize().into_bytes());
    format!("{}{BLOB_ROUTE}{bucket}/{}?x={expires}&s={sig}", base.trim_end_matches('/'), encode_path(blob_key))
}

/// What the signature of a part's URL covers in place of the method, which it can't be confused with.
fn part_scope(upload: &str, number: u32) -> String {
    format!("PUT part {number} of {upload}")
}

/// The presigned URL that uploads one part.
pub fn sign_part_url(base: &str, key: &[u8], at: rondine::upload::UploadAt<'_>, number: u32, expires: i64) -> String {
    let sig = hex(&mac(key, &part_scope(at.id, number), at.bucket, at.key, expires).finalize().into_bytes());
    let id = encode_path(at.id).replace('/', "%2F");
    format!("{}{BLOB_ROUTE}{}/{}?x={expires}&u={id}&n={number}&s={sig}", base.trim_end_matches('/'), at.bucket, encode_path(at.key))
}

/// What the signature of a URL that ends an upload covers in place of the method.
fn end_scope(upload: &str, method: &str) -> String {
    format!("{method} upload {upload}")
}

/// The presigned URL that finishes (`POST`) or gives up (`DELETE`) one upload.
pub fn sign_end_url(base: &str, key: &[u8], at: rondine::upload::UploadAt<'_>, method: &str, expires: i64) -> String {
    let sig = hex(&mac(key, &end_scope(at.id, method), at.bucket, at.key, expires).finalize().into_bytes());
    let id = encode_path(at.id).replace('/', "%2F");
    format!("{}{BLOB_ROUTE}{}/{}?x={expires}&u={id}&s={sig}", base.trim_end_matches('/'), at.bucket, encode_path(at.key))
}

/// A verified presigned request: logical bucket and key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verified {
    pub bucket: String,
    pub key: String,
    /// The upload and the number of the part, if it uploads one. The number is 0 if it ends the upload.
    pub part: Option<(String, u32)>,
}

/// Checks a request on [`BLOB_ROUTE`]. `path` is the raw (still percent-encoded) path,
/// `now` Unix seconds. Errors are messages for a 403.
pub fn verify(key: &[u8], method: &str, path: &str, query: Option<&str>, now: i64) -> Result<Verified, &'static str> {
    let rest = path.strip_prefix(BLOB_ROUTE).ok_or("not a blob URL")?;
    let (bucket, raw_key) = rest.split_once('/').ok_or("no blob key")?;
    let blob_key = rondine::app::percent_decode(raw_key).ok_or("bad key encoding")?;
    let (mut expires, mut sig, mut upload, mut number) = (None, None, None, None);
    for pair in query.unwrap_or("").split('&') {
        match pair.split_once('=') {
            Some(("x", v)) => expires = v.parse::<i64>().ok(),
            Some(("s", v)) => sig = unhex(v),
            Some(("u", v)) => upload = Some(rondine::app::percent_decode(v).ok_or("bad upload encoding")?),
            Some(("n", v)) => number = v.parse::<u32>().ok(),
            _ => {}
        }
    }
    let (expires, sig) = (expires.ok_or("missing expiry")?, sig.ok_or("missing signature")?);
    let part = match upload {
        Some(u) if method == "POST" || method == "DELETE" => Some((u, 0)),
        Some(_) if method != "PUT" => return Err("bad signature"),
        Some(u) => Some((u, number.ok_or("missing part number")?)),
        None => None,
    };
    let scope = part.as_ref().map_or_else(|| method.to_owned(), |(u, n)| if method == "PUT" { part_scope(u, *n) } else { end_scope(u, method) });
    mac(key, &scope, bucket, &blob_key, expires).verify_slice(&sig).map_err(|_| "bad signature")?;
    if now > expires {
        return Err("expired");
    }
    Ok(Verified { bucket: bucket.to_owned(), key: blob_key, part })
}

/// A single-range `Range` header of a presigned GET: `bytes=0-99`, `bytes=100-` or
/// `bytes=-512` (the local adapter's rules). `None` for anything else (multiple ranges,
/// other units, malformed), which the Worker answers with 416.
pub fn parse_range(h: &str) -> Option<rondine::blob::ByteRange> {
    use rondine::blob::ByteRange;
    let spec = h.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (a, b) = spec.split_once('-')?;
    match (a.trim(), b.trim()) {
        ("", n) => n.parse().ok().filter(|n| *n > 0).map(ByteRange::Last),
        (s, "") => Some(ByteRange::From { start: s.parse().ok()?, end: None }),
        (s, e) => {
            let (s, e): (u64, u64) = (s.parse().ok()?, e.parse().ok()?);
            (e >= s).then_some(ByteRange::From { start: s, end: Some(e.checked_add(1)?) })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_headers() {
        use rondine::blob::ByteRange;
        assert_eq!(parse_range("bytes=0-99"), Some(ByteRange::From { start: 0, end: Some(100) }));
        assert_eq!(parse_range("bytes=100-"), Some(ByteRange::From { start: 100, end: None }));
        assert_eq!(parse_range("bytes=-512"), Some(ByteRange::Last(512)));
        for bad in ["bytes=-0", "bytes=5-1", "bytes=0-1,4-5", "items=0-1", "bytes=x-", "bytes=0-18446744073709551615"] {
            assert_eq!(parse_range(bad), None, "{bad}");
        }
    }

    #[test]
    fn signs_and_verifies() {
        let url = sign_url("https://x.workers.dev/", b"k", "GET", "invoices", "c1/a b+é.pdf", 1000);
        assert!(url.starts_with("https://x.workers.dev/_rondine/blobs/invoices/c1/a%20b%2B%C3%A9.pdf?x=1000&s="), "{url}");
        let (path, query) = url.trim_start_matches("https://x.workers.dev").split_once('?').unwrap();
        let ok = verify(b"k", "GET", path, Some(query), 999).unwrap();
        assert_eq!(ok, Verified { bucket: "invoices".into(), key: "c1/a b+é.pdf".into(), part: None });
        assert_eq!(verify(b"k", "GET", path, Some(query), 1001), Err("expired"));
        assert_eq!(verify(b"k", "PUT", path, Some(query), 999), Err("bad signature"));
        assert_eq!(verify(b"other", "GET", path, Some(query), 999), Err("bad signature"));
        let tampered = path.replace("invoices", "secrets");
        assert_eq!(verify(b"k", "GET", &tampered, Some(query), 999), Err("bad signature"));
        assert_eq!(verify(b"k", "GET", path, Some("x=1000"), 999), Err("missing signature"));
    }

    #[test]
    fn a_link_for_one_part_is_only_that() {
        let at = rondine::upload::UploadAt { bucket: "videos", key: "a b.mov", id: "x/+&=y" };
        let url = sign_part_url("https://w.dev", b"k", at, 3, 1000);
        let (path, query) = url.strip_prefix("https://w.dev").unwrap().split_once('?').unwrap();
        let ok = verify(b"k", "PUT", path, Some(query), 999).unwrap();
        assert_eq!(ok, Verified { bucket: "videos".into(), key: "a b.mov".into(), part: Some(("x/+&=y".into(), 3)) });
        assert!(verify(b"k", "PUT", path, Some(&query.replace("n=3", "n=4")), 999).is_err(), "another part");
        assert!(verify(b"k", "GET", path, Some(query), 999).is_err(), "reading");
        let whole = query.split('&').filter(|p| !p.starts_with("u=") && !p.starts_with("n=")).collect::<Vec<_>>().join("&");
        assert!(verify(b"k", "PUT", path, Some(&whole), 999).is_err(), "the whole file");
    }

    #[test]
    fn a_link_that_ends_an_upload_is_only_that() {
        let at = rondine::upload::UploadAt { bucket: "videos", key: "a.mov", id: "x/y" };
        let query = |url: &str| url.split_once('?').unwrap().1.to_owned();
        let (post, delete, part) = (sign_end_url("https://w.dev", b"k", at, "POST", 1000), sign_end_url("https://w.dev", b"k", at, "DELETE", 1000), sign_part_url("https://w.dev", b"k", at, 1, 1000));
        let path = format!("{BLOB_ROUTE}videos/a.mov");
        let check = |method, query: &str, now| verify(b"k", method, &path, Some(query), now);
        assert_eq!(check("POST", &query(&post), 999).unwrap().part, Some(("x/y".into(), 0)));
        assert!(check("DELETE", &query(&delete), 999).is_ok());
        for (method, q) in [("DELETE", &post), ("POST", &delete), ("POST", &part), ("GET", &post), ("PUT", &post)] {
            assert!(check(method, &query(q), 999).is_err(), "{method} {q}");
        }
        assert!(check("PUT", &(query(&post) + "&n=0"), 999).is_err() && check("POST", &query(&post).replace("&u=x%2Fy", ""), 999).is_err());
        assert_eq!(check("POST", &query(&post), 1001), Err("expired"));
    }
}
