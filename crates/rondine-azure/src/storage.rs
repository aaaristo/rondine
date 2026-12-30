//! A thin client for Blob and Queue Storage REST: Shared Key signing (emulators) or Entra ID
//! bearer tokens (deployed apps), plus SAS URLs (service SAS with a key, user delegation SAS
//! with a token).

use crate::util::{pause, retry_after};
use rondine::pauses::Pauses;
use crate::auth::{Credential, STORAGE_SCOPE};
use crate::util::{b64, hmac_sha256, iso_seconds, now, pct, rfc1123, transport, unb64, xml_text};
use bytes::Bytes;
use rondine::{Error, Result, Timestamp};
use reqwest::header::HeaderMap;
use reqwest::Method;
use std::time::Duration;

const API_VERSION: &str = "2021-12-02";
/// SAS version; its string-to-sign layout is the one implemented below.
const SAS_VERSION: &str = "2020-12-06";

pub enum StorageAuth {
    /// The account key (emulators, or accounts with shared key access enabled).
    Key(Vec<u8>),
    /// Entra ID (managed identity); needs Storage data-plane role assignments.
    Token(Credential),
}

impl StorageAuth {
    pub fn key(base64_key: &str) -> Result<Self> {
        unb64(base64_key).map(StorageAuth::Key).ok_or_else(|| Error::internal("the storage account key is not base64"))
    }
}

pub struct Response {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
    pub fn error(&self, what: &str) -> Error {
        let text = self.text();
        let detail = xml_text(&text, "Message").unwrap_or(text);
        let detail = detail.lines().next().unwrap_or_default().to_owned();
        match self.status {
            400 | 413 => Error::invalid(format!("{what}: {detail}")),
            401 | 403 => Error::internal(format!("{what}: access denied (HTTP {}): {detail}", self.status)),
            408 | 429 | 500.. => Error::unavailable(format!("{what}: HTTP {}: {detail}", self.status)),
            _ => Error::internal(format!("{what}: HTTP {}: {detail}", self.status)),
        }
    }
}

struct DelegationKey {
    oid: String,
    tid: String,
    start: String,
    expiry: String,
    expires_at: Timestamp,
    service: String,
    version: String,
    value: Vec<u8>,
}

pub struct Storage {
    http: reqwest::Client,
    pub account: String,
    pub blob_endpoint: String,
    pub queue_endpoint: String,
    auth: StorageAuth,
    delegation: tokio::sync::Mutex<Option<DelegationKey>>,
}

/// The Shared Key string-to-sign of a request (Blob and Queue services, version 2015-02-21+).
pub fn shared_key_string(
    method: &str,
    account: &str,
    url_path: &str,
    query: &[(String, String)],
    headers: &[(String, String)],
    content_length: usize,
) -> String {
    let h = |name: &str| {
        headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str()).unwrap_or_default().to_owned()
    };
    let mut ms: Vec<(String, String)> = headers
        .iter()
        .filter(|(k, _)| k.to_lowercase().starts_with("x-ms-"))
        .map(|(k, v)| (k.to_lowercase(), v.trim().to_owned()))
        .collect();
    ms.sort();
    let mut s = format!(
        "{method}\n{}\n{}\n{}\n{}\n{}\n\n{}\n{}\n{}\n{}\n{}\n",
        h("content-encoding"),
        h("content-language"),
        if content_length == 0 { String::new() } else { content_length.to_string() },
        h("content-md5"),
        h("content-type"),
        h("if-modified-since"),
        h("if-match"),
        h("if-none-match"),
        h("if-unmodified-since"),
        h("range"),
    );
    for (k, v) in ms {
        s += &format!("{k}:{v}\n");
    }
    s += &format!("/{account}{url_path}");
    let mut q: Vec<(String, String)> = query.iter().map(|(k, v)| (k.to_lowercase(), v.clone())).collect();
    q.sort();
    let mut grouped: Vec<(String, Vec<String>)> = Vec::new();
    for (k, v) in q {
        match grouped.last_mut() {
            Some((last, vals)) if *last == k => vals.push(v),
            _ => grouped.push((k, vec![v])),
        }
    }
    for (k, vals) in grouped {
        s += &format!("\n{k}:{}", vals.join(","));
    }
    s
}

/// Fields of a blob SAS.
pub struct SasRequest<'a> {
    pub account: &'a str,
    pub container: &'a str,
    pub blob: &'a str,
    pub permissions: &'a str,
    pub expiry: Timestamp,
    /// `Some("https")` in production; `None` allows http (emulators).
    pub protocol: Option<&'a str>,
}

/// A service SAS signed with the account key: the query string (without `?`).
pub fn service_sas(key: &[u8], r: &SasRequest<'_>) -> String {
    let se = iso_seconds(r.expiry);
    let canonical = format!("/blob/{}/{}/{}", r.account, r.container, r.blob);
    let spr = r.protocol.unwrap_or_default();
    // sp, st, se, resource, si, sip, spr, sv, sr, snapshot, ses, rscc, rscd, rsce, rscl, rsct
    let text = format!("{}\n\n{se}\n{canonical}\n\n\n{spr}\n{SAS_VERSION}\nb\n\n\n\n\n\n\n", r.permissions);
    let sig = b64(&hmac_sha256(key, text.as_bytes()));
    let mut q = vec![("sv", SAS_VERSION.to_owned()), ("sr", "b".into()), ("sp", r.permissions.into()), ("se", se)];
    if let Some(p) = r.protocol {
        q.push(("spr", p.into()));
    }
    q.push(("sig", sig));
    q.iter().map(|(k, v)| format!("{k}={}", pct(v, false))).collect::<Vec<_>>().join("&")
}

fn delegation_sas(k: &DelegationKey, r: &SasRequest<'_>) -> String {
    let se = iso_seconds(r.expiry);
    let canonical = format!("/blob/{}/{}/{}", r.account, r.container, r.blob);
    let spr = r.protocol.unwrap_or_default();
    // sp, st, se, resource, skoid, sktid, skt, ske, sks, skv, saoid, suoid, scid, sip, spr, sv,
    // sr, snapshot, ses, rscc, rscd, rsce, rscl, rsct
    let text = format!(
        "{}\n\n{se}\n{canonical}\n{}\n{}\n{}\n{}\n{}\n{}\n\n\n\n\n{spr}\n{SAS_VERSION}\nb\n\n\n\n\n\n\n",
        r.permissions, k.oid, k.tid, k.start, k.expiry, k.service, k.version
    );
    let sig = b64(&hmac_sha256(&k.value, text.as_bytes()));
    let mut q = vec![
        ("sv", SAS_VERSION.to_owned()),
        ("sr", "b".into()),
        ("sp", r.permissions.into()),
        ("se", se),
        ("skoid", k.oid.clone()),
        ("sktid", k.tid.clone()),
        ("skt", k.start.clone()),
        ("ske", k.expiry.clone()),
        ("sks", k.service.clone()),
        ("skv", k.version.clone()),
    ];
    if let Some(p) = r.protocol {
        q.push(("spr", p.into()));
    }
    q.push(("sig", sig));
    q.iter().map(|(k, v)| format!("{k}={}", pct(v, false))).collect::<Vec<_>>().join("&")
}

/// The URL path of a blob: `/{container}/{key}` with each key segment percent-encoded.
pub fn blob_path(container: &str, key: &str) -> String {
    format!("/{container}/{}", pct(key, true))
}

impl Storage {
    pub fn new(http: reqwest::Client, account: &str, blob_endpoint: &str, queue_endpoint: &str, auth: StorageAuth) -> Self {
        Storage {
            http,
            account: account.to_owned(),
            blob_endpoint: blob_endpoint.trim_end_matches('/').to_owned(),
            queue_endpoint: queue_endpoint.trim_end_matches('/').to_owned(),
            auth,
            delegation: tokio::sync::Mutex::new(None),
        }
    }

    /// One request against `endpoint` + `path` (already percent-encoded).
    #[allow(clippy::too_many_arguments)]
    pub async fn send(
        &self,
        method: Method,
        endpoint: &str,
        path: &str,
        query: &[(&str, String)],
        headers: &[(&str, String)],
        body: Bytes,
        what: &str,
    ) -> Result<Response> {
        let base_path = reqwest::Url::parse(endpoint).map(|u| u.path().trim_end_matches('/').to_owned()).unwrap_or_default();
        let url_path = format!("{base_path}{path}");
        let query_string: String = query.iter().map(|(k, v)| format!("{k}={}", pct(v, false))).collect::<Vec<_>>().join("&");
        let origin = endpoint.trim_end_matches(&base_path as &str).trim_end_matches('/');
        let url = if query_string.is_empty() { format!("{origin}{url_path}") } else { format!("{origin}{url_path}?{query_string}") };
        let mut pauses = Pauses::for_requests();
        loop {
            let mut all: Vec<(String, String)> = headers.iter().map(|(k, v)| ((*k).to_owned(), v.clone())).collect();
            all.push(("x-ms-date".into(), rfc1123(now())));
            all.push(("x-ms-version".into(), API_VERSION.into()));
            let authorization = match &self.auth {
                StorageAuth::Key(key) => {
                    let q: Vec<(String, String)> = query.iter().map(|(k, v)| ((*k).to_owned(), v.clone())).collect();
                    let text = shared_key_string(method.as_str(), &self.account, &url_path, &q, &all, body.len());
                    format!("SharedKey {}:{}", self.account, b64(&hmac_sha256(key, text.as_bytes())))
                }
                StorageAuth::Token(c) => format!("Bearer {}", c.token(STORAGE_SCOPE).await?.token),
            };
            let mut req = self.http.request(method.clone(), &url).header("authorization", authorization).timeout(Duration::from_secs(60));
            for (k, v) in &all {
                req = req.header(k.as_str(), v.as_str());
            }
            if !body.is_empty() || matches!(method, Method::PUT | Method::POST) {
                req = req.body(body.clone());
            }
            let res = match req.send().await {
                Ok(r) => r,
                Err(e) if (e.is_connect() || e.is_timeout()) && pause(&mut pauses, None).await => continue,
                Err(e) => return Err(transport(what)(e)),
            };
            let status = res.status().as_u16();
            let headers = res.headers().clone();
            let body = res.bytes().await.map_err(transport(what))?;
            if matches!(status, 429 | 500 | 503) && pause(&mut pauses, retry_after(&headers)).await {
                continue;
            }
            return Ok(Response { status, headers, body });
        }
    }

    async fn delegation_key(&self, until: Timestamp) -> Result<tokio::sync::MappedMutexGuard<'_, DelegationKey>> {
        let mut guard = self.delegation.lock().await;
        let fresh = guard.as_ref().is_some_and(|k| k.expires_at > until);
        if !fresh {
            let start = now() - Duration::from_secs(300);
            let expiry = now() + Duration::from_secs(7 * 24 * 3600 - 600);
            let body = format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><KeyInfo><Start>{}</Start><Expiry>{}</Expiry></KeyInfo>", iso_seconds(start), iso_seconds(expiry));
            let r = self
                .send(
                    Method::POST,
                    &self.blob_endpoint,
                    "/",
                    &[("restype", "service".into()), ("comp", "userdelegationkey".into())],
                    &[("content-type", "application/xml".into())],
                    Bytes::from(body),
                    "Blob Storage user delegation key",
                )
                .await?;
            if r.status != 200 {
                return Err(r.error("Blob Storage user delegation key"));
            }
            let x = r.text();
            let field = |t: &str| xml_text(&x, t).ok_or_else(|| Error::unavailable(format!("user delegation key without {t}")));
            let value = unb64(&field("Value")?).ok_or_else(|| Error::unavailable("user delegation key is not base64"))?;
            let expiry_s = field("SignedExpiry")?;
            *guard = Some(DelegationKey {
                oid: field("SignedOid")?,
                tid: field("SignedTid")?,
                start: field("SignedStart")?,
                expires_at: Timestamp::parse_rfc3339(&expiry_s).unwrap_or(expiry),
                expiry: expiry_s,
                service: field("SignedService")?,
                version: field("SignedVersion")?,
                value,
            });
        }
        Ok(tokio::sync::MutexGuard::map(guard, |k| k.as_mut().expect("just set")))
    }

    /// Creates a blob container if missing (emulators and tests; the provisioner uses ARM).
    pub async fn ensure_container(&self, name: &str) -> Result<()> {
        let r = self
            .send(Method::PUT, &self.blob_endpoint, &format!("/{name}"), &[("restype", "container".into())], &[], Bytes::new(), "Blob Storage create container")
            .await?;
        match r.status {
            201 | 409 => Ok(()),
            _ => Err(r.error("Blob Storage create container")),
        }
    }

    /// A SAS URL for one blob.
    pub async fn sas_url(&self, container: &str, key: &str, permissions: &str, expiry: Timestamp) -> Result<String> {
        let protocol = if self.blob_endpoint.starts_with("https://") { Some("https") } else { None };
        let r = SasRequest { account: &self.account, container, blob: key, permissions, expiry, protocol };
        let query = match &self.auth {
            StorageAuth::Key(k) => service_sas(k, &r),
            StorageAuth::Token(_) => delegation_sas(&*self.delegation_key(expiry).await?, &r),
        };
        Ok(format!("{}{}?{query}", self.blob_endpoint, blob_path(container, key)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_key_layout() {
        let headers = vec![
            ("x-ms-version".to_owned(), "2021-12-02".to_owned()),
            ("x-ms-date".to_owned(), "Fri, 25 Dec 2026 18:45:59 GMT".to_owned()),
            ("x-ms-blob-type".to_owned(), "BlockBlob".to_owned()),
            ("content-type".to_owned(), "text/plain".to_owned()),
        ];
        let q = vec![("comp".to_owned(), "list".to_owned()), ("restype".to_owned(), "container".to_owned())];
        let s = shared_key_string("PUT", "acct", "/c/a%20b", &q, &headers, 5);
        assert_eq!(
            s,
            "PUT\n\n\n5\n\ntext/plain\n\n\n\n\n\n\nx-ms-blob-type:BlockBlob\nx-ms-date:Fri, 25 Dec 2026 18:45:59 GMT\nx-ms-version:2021-12-02\n/acct/c/a%20b\ncomp:list\nrestype:container"
        );
        assert!(shared_key_string("GET", "a", "/c", &[], &[], 0).starts_with("GET\n\n\n\n"));
    }

    #[test]
    fn sas_has_the_expected_fields() {
        let r = SasRequest {
            account: "acct",
            container: "c",
            blob: "dir/a b.txt",
            permissions: "r",
            expiry: Timestamp::parse_rfc3339("2026-12-25T18:00:00Z").unwrap(),
            protocol: Some("https"),
        };
        let q = service_sas(b"key", &r);
        assert!(q.starts_with("sv=2020-12-06&sr=b&sp=r&se=2026-12-25T18%3A00%3A00Z&spr=https&sig="), "{q}");
        let k = DelegationKey {
            oid: "o".into(),
            tid: "t".into(),
            start: "s".into(),
            expiry: "e".into(),
            expires_at: Timestamp::UNIX_EPOCH,
            service: "b".into(),
            version: "2021-12-02".into(),
            value: b"k".to_vec(),
        };
        let q = delegation_sas(&k, &r);
        assert!(q.contains("&skoid=o&sktid=t&skt=s&ske=e&sks=b&skv=2021-12-02&spr=https&sig="), "{q}");
        assert_eq!(blob_path("c", "dir/a b.txt"), "/c/dir/a%20b.txt");
    }
}

#[cfg(test)]
mod busy_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;

    /// Answers `refusals` requests with 429 and the others with `ok`; counts them all.
    async fn busy(refusals: usize, header: &'static str, ok: &'static str) -> (String, Arc<AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (address, asked) = (format!("http://{}", listener.local_addr().unwrap()), Arc::new(AtomicUsize::new(0)));
        let count = asked.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let _ = socket.read(&mut [0u8; 8192]).await;
                let answer = if count.fetch_add(1, SeqCst) < refusals {
                    format!("HTTP/1.1 429 Too Many Requests\r\n{header}content-length: 0\r\nconnection: close\r\n\r\n")
                } else {
                    format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{ok}", ok.len())
                };
                let _ = socket.write_all(answer.as_bytes()).await;
            }
        });
        (address, asked)
    }

    async fn get(address: &str) -> Result<Response> {
        let s = Storage::new(reqwest::Client::new(), "acc", address, address, StorageAuth::Key(b"k".to_vec()));
        s.send(Method::GET, address, "/c/a", &[], &[], Bytes::new(), "get").await
    }

    #[tokio::test]
    async fn a_busy_account_is_asked_again() {
        let (address, asked) = busy(3, "", "x").await;
        assert_eq!(&get(&address).await.unwrap().body[..], b"x");
        assert_eq!(asked.load(SeqCst), 4);
    }

    #[tokio::test]
    async fn but_not_without_end_nor_when_it_wants_a_long_pause() {
        let (address, asked) = busy(usize::MAX, "", "").await;
        assert_eq!(get(&address).await.unwrap().status, 429);
        assert_eq!(asked.load(SeqCst), 6);
        let (address, asked) = busy(usize::MAX, "retry-after: 60\r\n", "").await;
        assert_eq!(get(&address).await.unwrap().status, 429);
        assert_eq!(asked.load(SeqCst), 1);
    }
}
