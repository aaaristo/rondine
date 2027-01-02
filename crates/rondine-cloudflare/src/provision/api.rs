//! A thin client for the Cloudflare REST API (v4), authenticated with an API token, or a login to `cf` or Wrangler.

use rondine::blob::{Blob, BlobInfo, BlobList, BlobRange, BlobStore, ByteRange, PresignMethod, PresignedRequest};
use super::build::Tools;
use super::cf::Temporary;
use super::spec::TargetSpec;
use rondine::upload::{UploadAt, UploadPart};
use rondine::{Error, Result};
use serde_json::Value;
use std::sync::{Arc, Mutex};

/// Production API base.
pub const API_BASE: &str = "https://api.cloudflare.com/client/v4";

/// A token plus the base URL.
#[derive(Clone)]
pub struct Api {
    http: reqwest::Client,
    base: String,
    token: Arc<Mutex<String>>,
    /// For a login, whose tokens last an hour: gets a fresh one.
    renew: Option<Renew>,
    /// The temporary token of a `cf` login; deleted with the last clone of this client.
    temporary: Option<Arc<Temporary>>,
}

type Renew = Arc<dyn Fn() -> Result<String> + Send + Sync>;

impl std::fmt::Debug for Api {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Api").field("base", &self.base).finish_non_exhaustive()
    }
}

/// One file of a multipart script upload.
#[derive(Debug, Clone)]
pub struct Part {
    pub name: String,
    pub content_type: String,
    pub bytes: Vec<u8>,
}

/// Cloudflare's error code when R2 was never turned on for the account. It comes as a 403, but
/// no token permission fixes it.
const R2_NOT_ENABLED: u64 = 10042;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SignIn {
    Token,
    Cf,
    Wrangler,
}

/// What to do about a 401 or 403.
fn refusal_hint(body: &Value, signed_in: SignIn) -> &'static str {
    let r2_off = body["errors"].as_array().is_some_and(|a| a.iter().any(|e| e["code"].as_u64() == Some(R2_NOT_ENABLED)));
    if r2_off {
        "the app declares a bucket, so turn on R2 for this account: https://dash.cloudflare.com/?to=/:account/r2"
    } else {
        match signed_in {
            SignIn::Token => "check the API token's permissions",
            SignIn::Cf => "your Cloudflare role may lack this permission",
            SignIn::Wrangler => {
                "the Wrangler login may lack this permission; sign in with `rondine login <env>`, which uses cf, or create an API token that has it and set CLOUDFLARE_API_TOKEN"
            }
        }
    }
}

impl Api {
    pub fn new(token: impl Into<String>) -> Self {
        Self::with_base(token, API_BASE)
    }

    /// For a proxy or a test server.
    pub fn with_base(token: impl Into<String>, base: &str) -> Self {
        Api { http: reqwest::Client::new(), base: base.trim_end_matches('/').to_owned(), token: Arc::new(Mutex::new(token.into())), renew: None, temporary: None }
    }

    /// The token from `CLOUDFLARE_API_TOKEN`.
    pub fn from_env() -> Result<Self> {
        let token = std::env::var("CLOUDFLARE_API_TOKEN")
            .ok()
            .filter(|t| !t.is_empty())
            .ok_or_else(|| Error::invalid("CLOUDFLARE_API_TOKEN is not set; create an API token and run `rondine login`"))?;
        Ok(Self::new(token))
    }

    /// The token from `CLOUDFLARE_API_TOKEN`, or else the user's login to `cf`, or else to Wrangler.
    pub fn developer(tools: &Tools, target: &TargetSpec) -> Result<Self> {
        if std::env::var("CLOUDFLARE_API_TOKEN").is_ok_and(|t| !t.is_empty()) {
            return Self::from_env();
        }
        Self::login(tools, target.account()?)
    }

    /// Like [`Api::developer`], for something that isn't a target. A login to `cf` needs the account.
    pub fn developer_for(tools: &Tools, account: Option<&str>) -> Result<Self> {
        if std::env::var("CLOUDFLARE_API_TOKEN").is_ok_and(|t| !t.is_empty()) {
            return Self::from_env();
        }
        match account {
            Some(account) => Self::login(tools, account),
            None => {
                let token = tools.wrangler_token().map_err(|e| Error::invalid(format!(
                    "a login with cf needs to know the account: add `.cloudflare_account(\"…\")` to the target, or set CLOUDFLARE_API_TOKEN ({})", e.message()
                )))?;
                let tools = tools.clone();
                Ok(Self::new(token).renewed_by(move || tools.wrangler_token()))
            }
        }
    }

    fn login(tools: &Tools, account: &str) -> Result<Self> {
        let mut refused = None;
        if tools.cf().exists() {
            match Temporary::shared(tools, account) {
                Ok(t) => return Self::temporary(t),
                Err(e) if tools.cf_signed_in(account) => refused = Some(e),
                Err(_) => {} // not signed in
            }
        }
        let token = match (tools.wrangler_token(), refused) {
            (Ok(token), None) => token,
            (Ok(token), Some(e)) => {
                eprintln!("note: using the Wrangler login, because cf could not create a temporary API token ({})", e.message());
                token
            }
            (Err(_), Some(e)) => {
                return Err(Error::invalid(format!(
                    "cf could not create a temporary API token ({}); run `wrangler login` or set CLOUDFLARE_API_TOKEN",
                    e.message()
                )))
            }
            (Err(e), None) => return Err(e),
        };
        let tools = tools.clone();
        Ok(Self::new(token).renewed_by(move || tools.wrangler_token()))
    }

    fn temporary(t: Arc<Temporary>) -> Result<Self> {
        let source = t.clone();
        let mut api = Self::new(t.token()?).renewed_by(move || source.token());
        api.temporary = Some(t);
        Ok(api)
    }

    /// For the rules that lead emails to a Worker, which need one more permission than the rest.
    pub(super) fn for_emails(&self) -> Result<Self> {
        match &self.temporary {
            Some(t) => Self::temporary(t.for_emails()?),
            None => Ok(self.clone()),
        }
    }

    fn renewed_by(mut self, renew: impl Fn() -> Result<String> + Send + Sync + 'static) -> Self {
        self.renew = Some(Arc::new(renew));
        self
    }

    fn signed_in(&self) -> SignIn {
        match (&self.temporary, &self.renew) {
            (Some(_), _) => SignIn::Cf,
            (None, Some(_)) => SignIn::Wrangler,
            (None, None) => SignIn::Token,
        }
    }

    fn token(&self) -> String {
        self.token.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Sends with the token. Waits a little if it is too new, and renews it once if it has expired.
    async fn authorized(&self, req: reqwest::RequestBuilder) -> std::result::Result<reqwest::Response, reqwest::Error> {
        if let Some(t) = &self.temporary {
            for wait in [1, 2, 4] {
                let Some(first) = req.try_clone() else { break };
                if !t.settling() {
                    break;
                }
                let res = first.bearer_auth(self.token()).send().await?;
                if !matches!(res.status().as_u16(), 401 | 403) {
                    return Ok(res);
                }
                tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
            }
        }
        let again = req.try_clone();
        let res = req.bearer_auth(self.token()).send().await?;
        let (Some(renew), Some(again)) = (&self.renew, again) else { return Ok(res) };
        if res.status() != reqwest::StatusCode::UNAUTHORIZED {
            return Ok(res);
        }
        let Ok(new) = renew() else { return Ok(res) };
        *self.token.lock().unwrap_or_else(|p| p.into_inner()) = new.clone();
        again.bearer_auth(new).send().await
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    async fn send(&self, what: &str, req: reqwest::RequestBuilder) -> Result<Option<Value>> {
        let res = self.authorized(req).await.map_err(|e| Error::unavailable(format!("Cloudflare API {what}: {e}")))?;
        let status = res.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let text = res.text().await.map_err(|e| Error::unavailable(format!("Cloudflare API {what}: {e}")))?;
        let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if !status.is_success() || body["success"] == Value::Bool(false) {
            let errors: Vec<String> = body["errors"]
                .as_array()
                .map(|a| a.iter().map(|e| format!("{} ({})", e["message"].as_str().unwrap_or("?"), e["code"])).collect())
                .unwrap_or_default();
            let detail = if errors.is_empty() { text.chars().take(300).collect() } else { errors.join("; ") };
            let msg = format!("Cloudflare API {what}: {status}: {detail}");
            return Err(match status.as_u16() {
                400 | 422 => Error::invalid(msg),
                401 | 403 => Error::invalid(format!("{msg} ({})", refusal_hint(&body, self.signed_in()))),
                409 => Error::conflict(msg),
                _ => Error::unavailable(msg),
            });
        }
        Ok(Some(body))
    }

    /// `result` of a GET, `None` on 404.
    pub async fn get(&self, path: &str) -> Result<Option<Value>> {
        Ok(self.send(&format!("GET {path}"), self.http.get(self.url(path))).await?.map(|b| b["result"].clone()))
    }

    /// The whole answer of the GraphQL Analytics API; its errors come with status 200.
    pub async fn graphql(&self, query: &str, variables: &Value) -> Result<Value> {
        let body = serde_json::json!({ "query": query, "variables": variables });
        let req = self.http.post(self.url("/graphql")).header("content-type", "application/json").body(body.to_string());
        self.send("POST /graphql", req).await?.ok_or_else(|| Error::unavailable("Cloudflare API: no GraphQL endpoint"))
    }

    /// Every `result` item of a paginated list endpoint (`page`/`per_page`).
    pub async fn list(&self, path: &str) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        let sep = if path.contains('?') { '&' } else { '?' };
        for page in 1.. {
            let body = self.send(&format!("GET {path}"), self.http.get(self.url(&format!("{path}{sep}page={page}&per_page=100")))).await?;
            let Some(body) = body else { break };
            let items = body["result"].as_array().cloned().unwrap_or_default();
            let n = items.len();
            out.extend(items);
            let total_pages = body["result_info"]["total_pages"].as_u64().unwrap_or(1);
            if n == 0 || page as u64 >= total_pages {
                break;
            }
        }
        Ok(out)
    }

    /// Every `result` item of a list endpoint that pages with a cursor.
    pub async fn list_by_cursor(&self, path: &str, limit: usize) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        let mut cursor = String::new();
        loop {
            let mut at = format!("{path}?limit={limit}");
            if !cursor.is_empty() {
                at.push_str(&format!("&cursor={}", crate::presign::encode_path(&cursor)));
            }
            let Some(body) = self.send(&format!("GET {path}"), self.http.get(self.url(&at))).await? else { break };
            let items = body["result"].as_array().cloned().unwrap_or_default();
            let next = body["result_info"]["cursor"].as_str().unwrap_or_default().to_owned();
            if items.is_empty() || next.is_empty() || next == cursor {
                out.extend(items);
                break;
            }
            out.extend(items);
            cursor = next;
        }
        Ok(out)
    }

    /// Asks the deployed Worker, not Cloudflare's API: no API token is sent.
    pub(crate) async fn ask_worker(&self, url: &str, key: (&str, &str), body: &impl serde::Serialize) -> Result<(u16, String)> {
        let failed = |e: reqwest::Error| Error::unavailable(format!("the app at {url}: {}", e.without_url()));
        let timeout = std::time::Duration::from_secs(120);
        let res = self.http.post(url).header(key.0, key.1).json(body).timeout(timeout).send().await.map_err(failed)?;
        Ok((res.status().as_u16(), res.text().await.map_err(failed)?))
    }

    pub async fn post(&self, path: &str, body: &Value) -> Result<Value> {
        self.send(&format!("POST {path}"), self.http.post(self.url(path)).json(body))
            .await?
            .map(|b| b["result"].clone())
            .ok_or_else(|| Error::not_found(format!("Cloudflare API POST {path}: not found")))
    }

    pub async fn put(&self, path: &str, body: &Value) -> Result<Value> {
        self.send(&format!("PUT {path}"), self.http.put(self.url(path)).json(body))
            .await?
            .map(|b| b["result"].clone())
            .ok_or_else(|| Error::not_found(format!("Cloudflare API PUT {path}: not found")))
    }

    /// The body of a GET that answers with a file, `None` on 404.
    async fn get_bytes(&self, path: &str) -> Result<Option<bytes::Bytes>> {
        let failed = |e: reqwest::Error| Error::unavailable(format!("Cloudflare API GET {path}: {e}"));
        let res = self.authorized(self.http.get(self.url(path))).await.map_err(failed)?;
        match res.status().as_u16() {
            404 => Ok(None),
            200 => res.bytes().await.map(Some).map_err(failed),
            status => Err(Error::unavailable(format!("Cloudflare API GET {path}: {status}"))),
        }
    }

    async fn put_bytes(&self, path: &str, bytes: bytes::Bytes, content_type: &str) -> Result<()> {
        let req = self.http.put(self.url(path)).header("content-type", content_type).body(bytes);
        let sent = self.send(&format!("PUT {path}"), req).await?;
        sent.map(|_| ()).ok_or_else(|| Error::not_found(format!("Cloudflare API PUT {path}: not found")))
    }

    /// DELETE; a missing resource is not an error (idempotent).
    pub async fn delete(&self, path: &str) -> Result<()> {
        self.send(&format!("DELETE {path}"), self.http.delete(self.url(path))).await.map(|_| ())
    }

    /// DELETE of what `body` names.
    pub async fn delete_with(&self, path: &str, body: &Value) -> Result<()> {
        self.send(&format!("DELETE {path}"), self.http.delete(self.url(path)).json(body)).await.map(|_| ())
    }

    /// A multipart PUT (Worker script uploads): a `metadata` JSON part plus file parts.
    pub async fn put_multipart(&self, path: &str, metadata: &Value, parts: &[Part]) -> Result<Value> {
        if let Some(renew) = &self.renew {
            // this body can't be sent twice, so make sure the token is fresh
            *self.token.lock().unwrap_or_else(|p| p.into_inner()) = renew()?;
        }
        let mut form = reqwest::multipart::Form::new().part(
            "metadata",
            reqwest::multipart::Part::text(metadata.to_string())
                .mime_str("application/json")
                .map_err(|e| Error::internal(e.to_string()))?,
        );
        for p in parts {
            let part = reqwest::multipart::Part::bytes(p.bytes.clone())
                .file_name(p.name.clone())
                .mime_str(&p.content_type)
                .map_err(|e| Error::internal(e.to_string()))?;
            form = form.part(p.name.clone(), part);
        }
        self.send(&format!("PUT {path}"), self.http.put(self.url(path)).multipart(form))
            .await?
            .map(|b| b["result"].clone())
            .ok_or_else(|| Error::not_found(format!("Cloudflare API PUT {path}: not found")))
    }
}

/// One R2 bucket through the REST API: what uploading static files needs, no more.
pub(crate) struct R2Rest<'a> {
    pub api: &'a Api,
    pub account: &'a str,
    pub bucket: String,
}

impl R2Rest<'_> {
    fn objects(&self) -> String {
        format!("/accounts/{}/r2/buckets/{}/objects", self.account, self.bucket)
    }

    fn object(&self, key: &str) -> String {
        format!("{}/{}", self.objects(), crate::presign::encode_path(key).replace('/', "%2F"))
    }
}

fn unsupported<T>() -> Result<T> {
    Err(Error::internal("not available while deploying"))
}

#[async_trait::async_trait]
impl BlobStore for R2Rest<'_> {
    async fn put(&self, _: &str, key: &str, bytes: bytes::Bytes, content_type: Option<String>) -> Result<BlobInfo> {
        let size = bytes.len() as u64;
        self.api.put_bytes(&self.object(key), bytes, content_type.as_deref().unwrap_or("application/octet-stream")).await?;
        Ok(BlobInfo { key: key.to_owned(), size, etag: String::new(), content_type })
    }
    async fn get(&self, _: &str, key: &str) -> Result<Option<Blob>> {
        Ok(self.api.get_bytes(&self.object(key)).await?.map(|bytes| Blob { bytes, content_type: None, etag: String::new() }))
    }
    async fn head(&self, bucket: &str, key: &str) -> Result<Option<BlobInfo>> {
        Ok(self.list(bucket, key, None, 1000).await?.items.into_iter().find(|i| i.key == key))
    }
    async fn list(&self, _: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<BlobList> {
        let mut path = format!("{}?per_page={limit}&prefix={}", self.objects(), crate::presign::encode_path(prefix));
        if let Some(c) = cursor {
            path.push_str(&format!("&cursor={}", crate::presign::encode_path(&c)));
        }
        let what = format!("GET {}", self.objects());
        let body = self.api.send(&what, self.api.http.get(self.api.url(&path))).await?.unwrap_or(Value::Null);
        let items = body["result"].as_array().into_iter().flatten().filter_map(|o| {
            Some(BlobInfo { key: o["key"].as_str()?.to_owned(), size: o["size"].as_u64().unwrap_or(0), etag: String::new(), content_type: None })
        });
        let cursor = body["result_info"]["cursor"].as_str().filter(|c| !c.is_empty()).map(str::to_owned);
        Ok(BlobList { items: items.collect(), cursor })
    }
    async fn get_range(&self, _: &str, _: &str, _: ByteRange) -> Result<Option<BlobRange>> {
        unsupported()
    }
    async fn delete(&self, _: &str, _: &str) -> Result<()> {
        unsupported()
    }
    async fn presign(&self, _: &str, _: &str, _: PresignMethod, _: std::time::Duration) -> Result<PresignedRequest> {
        unsupported()
    }
    async fn create_upload(&self, _: &str, _: &str, _: Option<String>) -> Result<String> {
        unsupported()
    }
    async fn put_part(&self, _: UploadAt<'_>, _: u32, _: bytes::Bytes) -> Result<()> {
        unsupported()
    }
    async fn presign_part(&self, _: UploadAt<'_>, _: u32, _: std::time::Duration) -> Result<PresignedRequest> {
        unsupported()
    }
    async fn parts(&self, _: UploadAt<'_>) -> Result<Vec<UploadPart>> {
        unsupported()
    }
    async fn complete_upload(&self, _: UploadAt<'_>, _: &[UploadPart]) -> Result<()> {
        unsupported()
    }
    async fn abort_upload(&self, _: UploadAt<'_>) -> Result<()> {
        unsupported()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_403_because_r2_is_off_does_not_blame_the_token() {
        let off = json!({ "success": false, "errors": [{ "code": 10042, "message": "Please enable R2 through the Cloudflare Dashboard." }] });
        assert!(refusal_hint(&off, SignIn::Wrangler).contains("turn on R2"));
        let denied = json!({ "success": false, "errors": [{ "code": 10000, "message": "Authentication error" }] });
        assert!(refusal_hint(&denied, SignIn::Token).contains("token's permissions"));
        assert!(refusal_hint(&denied, SignIn::Wrangler).contains("CLOUDFLARE_API_TOKEN"));
        assert!(refusal_hint(&Value::Null, SignIn::Token).contains("token's permissions"));
    }

    /// Answers 401 unless the token is `new`; counts the requests.
    fn server() -> (String, Arc<Mutex<Vec<String>>>) {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let log = seen.clone();
        std::thread::spawn(move || {
            for s in listener.incoming() {
                let mut s = s.unwrap();
                let head: Vec<String> = BufReader::new(s.try_clone().unwrap()).lines().map_while(std::result::Result::ok).take_while(|l| !l.is_empty()).collect();
                let token = head.iter().find_map(|l| l.strip_prefix("authorization: Bearer ")).unwrap_or("none").to_owned();
                let (status, body) = if token == "new" { ("200 OK", r#"{"success":true,"result":7}"#) } else { ("401 Unauthorized", r#"{"success":false}"#) };
                log.lock().unwrap().push(token);
                write!(s, "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        (base, seen)
    }

    #[tokio::test]
    async fn an_expired_wrangler_login_is_renewed_once() {
        let (base, seen) = server();
        let api = Api::with_base("old", &base).renewed_by(|| Ok("new".into()));
        assert_eq!(api.get("/x").await.unwrap(), Some(json!(7)));
        assert_eq!(api.get("/x").await.unwrap(), Some(json!(7)));
        assert_eq!(*seen.lock().unwrap(), ["old", "new", "new"]);

        // a login that stays refused is an error, not a loop, and API tokens are never renewed
        let (base, seen) = server();
        assert!(Api::with_base("old", &base).renewed_by(|| Ok("bad".into())).get("/x").await.is_err());
        assert!(Api::with_base("old", &base).get("/x").await.is_err());
        assert_eq!(*seen.lock().unwrap(), ["old", "bad", "old"]);
    }
}
