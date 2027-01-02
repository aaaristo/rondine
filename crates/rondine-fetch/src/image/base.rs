//! Public images that others made, to put a program on top of: finding them in their registry, and copying their layers
//! to another one. Everything is checked against the digest that the app names.

use super::{origin, sha256_hex, Target};
use crate::client;
use rondine::jobs::base_name;
use rondine::pauses::Pauses;
use rondine::{Error, Result};
use serde_json::Value;
use std::time::Duration;

/// Manifests and settings are small.
const MAX_JSON: usize = 8 * 1024 * 1024;
/// For one layer, which can have hundreds of megabytes.
const COPY: Duration = Duration::from_secs(3600);
pub(super) const ACCEPT: &str = "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, \
    application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Layer {
    pub media_type: String,
    pub digest: String,
    pub size: u64,
}

/// An image for one kind of processor.
#[derive(Debug, Clone)]
pub struct BaseImage {
    /// As the app names it.
    pub reference: String,
    source: Source,
    pub(super) layers: Vec<Layer>,
    pub(super) config: Value,
}

/// What a registry says about an image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    /// `docker.io/library/debian@sha256:...`: what to write as `base`.
    pub pinned: String,
    /// When the image was made, such as `2026-12-17T05:52:15Z`, if it says so.
    pub created: Option<String>,
}

/// An image in its registry, with permission to read it.
#[derive(Debug, Clone)]
struct Source {
    host: String,
    /// `https://<host>/v2/<name>`
    base: String,
    auth: Option<String>,
}

fn is_digest(d: &str) -> bool {
    d.strip_prefix("sha256:").is_some_and(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
}

/// The value of `key` in a `WWW-Authenticate` header.
fn param<'a>(header: &'a str, key: &str) -> Option<&'a str> {
    let (_, rest) = header.split_once(&format!("{key}=\""))?;
    rest.split('"').next()
}

impl Source {
    fn new(reference: &str) -> Result<Self> {
        let full = base_name(reference);
        let (host, name) = full.split_once('/').ok_or_else(|| Error::invalid(format!("`{reference}` is no container image")))?;
        // Docker Hub's registry has another address than its name says
        let host = if host == "docker.io" { "registry-1.docker.io" } else { host };
        Ok(Source { host: host.to_owned(), base: format!("{}/v2/{name}", origin(host)), auth: None })
    }

    fn fail(&self, what: &str, e: impl std::fmt::Display) -> Error {
        Error::unavailable(format!("container registry {}: {what}: {e}", self.host))
    }

    /// Public images need a token too, which everybody gets.
    async fn sign_in(&mut self, wanted: &str) -> Result<()> {
        let realm = param(wanted, "realm").filter(|r| r.starts_with("https://") || self.base.starts_with("http://"));
        let realm = realm.ok_or_else(|| Error::invalid(format!("the registry {} wants a password; a base image has to be public", self.host)))?;
        let query: Vec<_> = ["service", "scope"].into_iter().filter_map(|k| Some(format!("{k}={}", param(wanted, k)?.replace(' ', "%20")))).collect();
        let res = client(true).get(format!("{realm}?{}", query.join("&"))).timeout(Duration::from_secs(30)).send().await.map_err(|e| self.fail("sign in", e))?;
        if !res.status().is_success() {
            return Err(self.fail("sign in", res.status()));
        }
        let answer: Value = serde_json::from_slice(&res.bytes().await.map_err(|e| self.fail("sign in", e))?).unwrap_or_default();
        let token = answer["token"].as_str().or(answer["access_token"].as_str()).ok_or_else(|| self.fail("sign in", "no token"))?;
        self.auth = Some(format!("Bearer {token}"));
        Ok(())
    }

    /// Asks again if the registry is busy, and signs in if it wants that.
    async fn get(&mut self, path: &str) -> Result<reqwest::Response> {
        let (mut pauses, mut signed_in) = (Pauses::new(Duration::from_millis(500), Duration::from_secs(8), 6), false);
        loop {
            let mut req = client(true).get(format!("{}/{path}", self.base)).header("accept", ACCEPT);
            if let Some(a) = &self.auth {
                req = req.header("authorization", a);
            }
            let failed = match req.send().await {
                Err(e) => self.fail("read", e),
                Ok(r) if r.status().is_success() => return Ok(r),
                Ok(r) => match r.status().as_u16() {
                    401 if !signed_in => {
                        let wanted = r.headers().get("www-authenticate").and_then(|v| v.to_str().ok()).unwrap_or_default().to_owned();
                        self.sign_in(&wanted).await?;
                        signed_in = true;
                        continue;
                    }
                    401 | 403 | 404 => return Err(Error::invalid(format!("there is no public image at {}/{path}", self.base))),
                    429 if self.host.ends_with("docker.io") => return Err(self.fail("read", "Docker Hub allows only so many downloads in 6 hours; try again later")),
                    s if s == 429 || s >= 500 => self.fail("read", s),
                    s => return Err(self.fail("read", s)),
                },
            };
            // to spread requests, nothing more
            let random = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
            match pauses.next(random, None) {
                Some(d) => tokio::time::sleep(d).await,
                None => return Err(failed),
            }
        }
    }

    async fn json(&mut self, kind: &str, id: &str) -> Result<(Value, String)> {
        let (body, digest) = self.bytes(kind, id).await?;
        Ok((serde_json::from_slice(&body)?, digest))
    }

    /// A small file, checked against its digest.
    async fn bytes(&mut self, kind: &str, id: &str) -> Result<(Vec<u8>, String)> {
        let mut res = self.get(&format!("{kind}/{id}")).await?;
        let mut body = Vec::new();
        while let Some(c) = res.chunk().await.map_err(|e| self.fail("read", e))? {
            body.extend_from_slice(&c);
            if body.len() > MAX_JSON {
                return Err(self.fail("read", format!("{kind} {id} is too large")));
            }
        }
        let digest = format!("sha256:{}", sha256_hex(&body));
        if is_digest(id) && digest != id {
            return Err(self.fail("read", format!("{kind} {id} has another content than its digest says")));
        }
        Ok((body, digest))
    }

    /// The manifest for one kind of processor; `None`: for any.
    async fn manifest(&mut self, id: &str, architecture: Option<&str>) -> Result<(Value, String)> {
        let (found, digest) = self.json("manifests", id).await?;
        let Some(all) = found["manifests"].as_array() else { return Ok((found, digest)) };
        let platform = |m: &Value, k: &str| m["platform"][k].as_str().unwrap_or_default().to_owned();
        let linux: Vec<_> = all.iter().filter(|m| platform(m, "os") == "linux").collect();
        let Some(one) = linux.iter().find(|m| architecture.is_none_or(|a| platform(m, "architecture") == a)).and_then(|m| m["digest"].as_str()) else {
            let there: Vec<_> = linux.iter().map(|m| platform(m, "architecture")).collect();
            return Err(Error::invalid(format!("the image has no version for {}, only for {}", architecture.unwrap_or("Linux"), there.join(", "))));
        };
        if !is_digest(one) {
            return Err(self.fail("read", "a manifest without a digest"));
        }
        Ok((self.json("manifests", one).await?.0, digest))
    }

    /// Copies what is missing of these, without keeping it in memory or on disk. `what` is for errors.
    async fn copy_all(&self, all: &[Layer], to: &Target<'_>, what: &str) -> Result<()> {
        for l in all {
            let (mut attempt, mut first) = (1, None);
            while !to.has(&l.digest).await? {
                match self.copy(l, to).await {
                    Ok(()) => break,
                    Err(e) if attempt >= 3 => {
                        // the first error often says more than what follows from it
                        let first = first.filter(|f| f != e.message()).map(|f| format!("{f}; then ")).unwrap_or_default();
                        return Err(Error::new(e.kind(), format!("copy the {what}: {first}{}", e.message())));
                    }
                    Err(e) => {
                        first.get_or_insert_with(|| e.message().to_owned());
                        attempt += 1;
                    }
                }
            }
        }
        Ok(())
    }

    async fn copy(&self, l: &Layer, to: &Target<'_>) -> Result<()> {
        // with a token of its own: the last one may have expired during the layer before
        let res = Source { auth: None, ..self.clone() }.get(&format!("blobs/{}", l.digest)).await?;
        let body = futures::stream::try_unfold(res, |mut res| async move { Ok::<_, reqwest::Error>(res.chunk().await?.map(|c| (c, res))) });
        // the registry compares the content with the digest
        to.put(&l.digest, l.size, body, COPY).await
    }
}

fn layers(manifest: &Value) -> Result<Vec<Layer>> {
    let all = manifest["layers"].as_array().filter(|l| !l.is_empty()).ok_or_else(|| Error::invalid("the image has no layers, or a format from before 2016"))?;
    let read = |l: &Value| {
        let media_type = match l["mediaType"].as_str().unwrap_or_default() {
            // the same content under another name; manifests must not mix the two families
            "application/vnd.docker.image.rootfs.diff.tar.gzip" => super::LAYER_TYPE,
            t if t.starts_with("application/vnd.oci.image.layer.v1.tar") => t,
            t => return Err(Error::invalid(format!("the image has a layer of the type `{t}`, which can't be copied"))),
        };
        match (l["digest"].as_str().filter(|d| is_digest(d)), l["size"].as_u64()) {
            (Some(d), Some(size)) => Ok(Layer { media_type: media_type.to_owned(), digest: d.to_owned(), size }),
            _ => Err(Error::invalid("a layer of the image has no digest or no size")),
        }
    };
    all.iter().map(read).collect()
}

impl BaseImage {
    /// Finds an image that is named by its digest. `architecture` is `amd64` or `arm64`.
    pub async fn find(reference: &str, architecture: &str) -> Result<Self> {
        let id = reference.split_once('@').map(|(_, d)| d).filter(|d| is_digest(d));
        let id = id.ok_or_else(|| Error::invalid(format!("the base image `{reference}` needs a digest, such as `{}@sha256:...`", base_name(reference))))?;
        let mut source = Source::new(reference)?;
        let named = |e: Error| Error::new(e.kind(), format!("base image {reference}: {}", e.message()));
        let (manifest, _) = source.manifest(id, Some(architecture)).await.map_err(named)?;
        let config = manifest["config"]["digest"].as_str().filter(|d| is_digest(d)).ok_or_else(|| named(Error::invalid("the image has no settings")))?;
        let (config, _) = source.json("blobs", config).await.map_err(named)?;
        let made_for = config["architecture"].as_str().unwrap_or_default();
        if made_for != architecture || config["os"] != "linux" {
            return Err(named(Error::invalid(format!("the digest belongs to a version for {made_for}, and this cloud needs one for linux/{architecture}; use the digest of the tag, which stands for all versions"))));
        }
        Ok(BaseImage { reference: reference.to_owned(), layers: layers(&manifest).map_err(named)?, config, source })
    }

    /// The size of its layers, compressed.
    pub fn bytes(&self) -> u64 {
        self.layers.iter().map(|l| l.size).sum()
    }

    /// Copies the layers that are missing.
    pub(super) async fn copy_to(&self, to: &Target<'_>) -> Result<()> {
        self.source.copy_all(&self.layers, to, &format!("base image {}", self.reference)).await
    }
}

/// Copies an image as it is, for one kind of processor, to `path` under `tag`. `reference` has a tag or a digest, and `auth` is the
/// `Authorization` header for `path`.
pub async fn copy(reference: &str, architecture: &str, path: &str, auth: &str, tag: &str) -> Result<()> {
    let (mut source, to) = (Source::new(reference)?, Target::new(path, auth)?);
    let (mut body, _) = source.bytes("manifests", &id_of(reference)).await?;
    let mut manifest: Value = serde_json::from_slice(&body)?;
    if let Some(all) = manifest["manifests"].as_array() {
        let one = all.iter().find(|m| m["platform"]["os"] == "linux" && m["platform"]["architecture"] == architecture).and_then(|m| m["digest"].as_str()).filter(|d| is_digest(d));
        let one = one.ok_or_else(|| Error::invalid(format!("the image {reference} has no version for {architecture}")))?;
        body = source.bytes("manifests", one).await?.0;
        manifest = serde_json::from_slice(&body)?;
    }
    let part = |v: &Value| match (v["digest"].as_str().filter(|d| is_digest(d)), v["size"].as_u64()) {
        (Some(d), Some(size)) => Ok(Layer { media_type: String::new(), digest: d.to_owned(), size }),
        _ => Err(Error::invalid(format!("a part of the image {reference} has no digest or no size"))),
    };
    let parts = manifest["layers"].as_array().into_iter().flatten().chain([&manifest["config"]]).map(part).collect::<Result<Vec<_>>>()?;
    source.copy_all(&parts, &to, &format!("image {reference}")).await?;
    to.name(tag, manifest["mediaType"].as_str().unwrap_or(super::MANIFEST_TYPE), body).await
}

/// The digest of an image, or its tag.
fn id_of(reference: &str) -> String {
    let tag = || reference.rsplit_once(':').map(|(_, t)| t).filter(|t| !t.contains('/')).unwrap_or("latest");
    reference.split_once('@').map_or_else(tag, |(_, d)| d).to_owned()
}

/// Looks an image up by tag or digest.
pub async fn look_up(reference: &str) -> Result<Found> {
    let mut source = Source::new(reference)?;
    let name = base_name(reference);
    let (manifest, digest) = source.manifest(&id_of(reference), None).await?;
    let created = match manifest["config"]["digest"].as_str() {
        Some(c) if is_digest(c) => source.json("blobs", c).await?.0["created"].as_str().map(str::to_owned),
        _ => None,
    };
    Ok(Found { pinned: format!("{name}@{digest}"), created })
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;
    use std::collections::{HashMap, HashSet};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    /// A registry that wants a token to read, and a password to write.
    #[derive(Default)]
    struct Registry {
        blobs: HashMap<String, Vec<u8>>,
        manifests: HashMap<String, Vec<u8>>,
        asked: Vec<String>,
        /// Requests that end in the middle of the answer or with an error, once each.
        broken: HashSet<String>,
        /// The most bytes in one request, if there is a limit.
        limit: Option<usize>,
        /// An upload in pieces.
        pieces: Vec<u8>,
    }

    fn id(b: &[u8]) -> String {
        format!("sha256:{}", sha256_hex(b))
    }

    async fn serve(mut s: TcpStream, me: String, r: Arc<Mutex<Registry>>) -> Option<()> {
        let (mut buf, mut chunk) = (Vec::new(), vec![0; 65536]);
        let end = loop {
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
            let n = s.read(&mut chunk).await.ok().filter(|n| *n > 0)?;
            buf.extend_from_slice(&chunk[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
        let header = |k: &str| head.lines().find_map(|l| l.strip_prefix(&format!("{k}: ")).map(str::to_owned));
        let length = header("content-length").and_then(|l| l.parse().ok()).unwrap_or(0);
        assert!(header("transfer-encoding").is_none(), "registries want to know the length");
        let mut body = buf.split_off(end);
        while body.len() < length {
            let n = s.read(&mut chunk).await.ok().filter(|n| *n > 0)?;
            body.extend_from_slice(&chunk[..n]);
        }
        let line = head.lines().next()?.to_owned();
        let (method, path) = line.split_once(' ').map(|(m, p)| (m.to_owned(), p.split(' ').next().unwrap_or_default().to_owned()))?;
        let auth = header("authorization").unwrap_or_default();
        let last = path.rsplit('/').next()?.to_owned();
        let (status, extra, answer, cut) = {
            let mut r = r.lock().unwrap();
            r.asked.push(format!("{method} {path}"));
            let broken = r.broken.remove(&format!("{method} {last}"));
            match method.as_str() {
                "get" if path.starts_with("/token?") => {
                    assert_eq!(path, "/token?service=reg&scope=repository:me/base:pull");
                    (200, String::new(), br#"{"token":"t0"}"#.to_vec(), false)
                }
                "get" if auth != "bearer t0" => (401, format!("www-authenticate: Bearer realm=\"http://{me}/token\",service=\"reg\",scope=\"repository:me/base:pull\"\r\n"), vec![], false),
                "get" => match r.manifests.get(&last).or(r.blobs.get(&last)) {
                    Some(b) => (200, String::new(), b.clone(), broken),
                    None => (404, String::new(), vec![], false),
                },
                "head" => (if r.blobs.contains_key(&format!("to {last}")) { 200 } else { 404 }, String::new(), vec![], false),
                _ if auth != "basic pw" => (401, String::new(), vec![], false),
                "post" if broken => (500, String::new(), vec![], false),
                _ if r.limit.is_some_and(|l| body.len() > l) => (413, String::new(), vec![], false),
                "post" => {
                    r.pieces.clear();
                    let limit = r.limit.map(|l| format!("oci-chunk-max-length: {l}\r\n")).unwrap_or_default();
                    (202, format!("location: /v2/up/1?state=x\r\n{limit}"), vec![], false)
                }
                "patch" if broken => (500, String::new(), vec![], false),
                "patch" => {
                    let from = r.pieces.len();
                    assert_eq!(header("content-range"), Some(format!("{from}-{}", from + body.len() - 1)));
                    r.pieces.extend_from_slice(&body);
                    (202, "location: /v2/up/1?state=x\r\n".into(), vec![], false)
                }
                _ if path.starts_with("/v2/up/1?state=x&digest=") => {
                    let digest = path.rsplit('=').next()?.replace("%3a", ":");
                    let body = if body.is_empty() { std::mem::take(&mut r.pieces) } else { body };
                    if id(&body) == digest {
                        r.blobs.insert(format!("to {digest}"), body);
                        (201, String::new(), vec![], false)
                    } else {
                        (400, String::new(), vec![], false)
                    }
                }
                _ => {
                    r.manifests.insert(format!("to {last}"), body);
                    (201, String::new(), vec![], false)
                }
            }
        };
        let send = if cut { answer.len() / 2 } else { answer.len() };
        let head = format!("HTTP/1.1 {status} x\r\nconnection: close\r\ncontent-length: {}\r\n{extra}\r\n", answer.len());
        s.write_all(head.as_bytes()).await.ok()?;
        s.write_all(&answer[..send]).await.ok()?;
        s.shutdown().await.ok()
    }

    async fn registry() -> (String, Arc<Mutex<Registry>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let me = listener.local_addr().unwrap().to_string();
        let r = Arc::new(Mutex::new(Registry::default()));
        let (host, all) = (me.clone(), r.clone());
        tokio::spawn(async move {
            while let Ok((s, _)) = listener.accept().await {
                tokio::spawn(serve(s, host.clone(), all.clone()));
            }
        });
        (me, r)
    }

    /// Two versions of an image with two layers. Returns the digests of the index and of the version for amd64.
    fn publish(r: &Mutex<Registry>, layers: [&[u8]; 2]) -> (String, String) {
        let mut r = r.lock().unwrap();
        let mut all = Vec::new();
        for a in ["amd64", "arm64"] {
            let config = json!({
                "architecture": a, "os": "linux", "created": "2026-12-01T00:00:00Z",
                "config": { "Env": ["PATH=/chrome:/bin"], "Entrypoint": ["/run.sh"], "Cmd": ["x"], "WorkingDir": "/work" },
                "rootfs": { "type": "layers", "diff_ids": ["sha256:1", "sha256:2"] },
                "history": [{ "created_by": "somebody" }],
            })
            .to_string()
            .into_bytes();
            let layer = |b: &[u8]| json!({ "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip", "digest": id(b), "size": b.len() });
            let manifest = json!({ "schemaVersion": 2, "config": { "digest": id(&config), "size": config.len() }, "layers": layers.map(layer) }).to_string().into_bytes();
            all.push(json!({ "digest": id(&manifest), "size": manifest.len(), "platform": { "os": "linux", "architecture": a } }));
            r.blobs.insert(id(&config), config);
            r.manifests.insert(id(&manifest), manifest);
        }
        for l in layers {
            r.blobs.insert(id(l), l.to_vec());
        }
        let one = all[0]["digest"].as_str().unwrap().to_owned();
        let index = json!({ "schemaVersion": 2, "manifests": all }).to_string().into_bytes();
        r.manifests.insert("stable".into(), index.clone());
        r.manifests.insert(id(&index), index.clone());
        (id(&index), one)
    }

    #[tokio::test]
    async fn a_program_on_a_base_image() {
        let (host, r) = registry().await;
        let big = vec![7u8; 3_000_000];
        let (index, one) = publish(&r, [b"first", &big]);
        // a layer breaks off in the middle, and the first upload is refused
        r.lock().unwrap().broken = [format!("get {}", id(&big)), "post ".into()].into();

        let found = look_up(&format!("{host}/me/base:stable")).await.unwrap();
        assert_eq!(found, Found { pinned: format!("{host}/me/base@{index}"), created: Some("2026-12-01T00:00:00Z".into()) });

        let image = build_for_job(b"program", "arm64", Some(&found.pinned)).await.unwrap();
        assert_eq!(image.base.as_ref().unwrap().bytes(), 3_000_005);
        let pushed = push(&format!("{host}/mine/app"), "Basic pw", &image, "v1").await.unwrap();
        assert_eq!(pushed, format!("{host}/mine/app@{}", image.digest));

        let there = |k: &str| r.lock().unwrap().blobs.get(&format!("to {k}")).cloned().unwrap_or_default();
        let manifest: Value = serde_json::from_slice(&r.lock().unwrap().manifests["to v1"]).unwrap();
        let layers = manifest["layers"].as_array().unwrap();
        assert!(layers.len() == 3 && layers.iter().all(|l| l["mediaType"] == LAYER_TYPE));
        for l in layers {
            assert_eq!(there(l["digest"].as_str().unwrap()).len() as u64, l["size"].as_u64().unwrap());
        }
        let config: Value = serde_json::from_slice(&there(manifest["config"]["digest"].as_str().unwrap())).unwrap();
        assert_eq!((&config["architecture"], &config["created"]), (&json!("arm64"), &json!("2026-12-01T00:00:00Z")));
        assert_eq!(config["config"], json!({ "Env": ["PATH=/chrome:/bin"], "Entrypoint": [ENTRYPOINT_ON_BASE], "WorkingDir": "/work" }));
        assert_eq!((config["rootfs"]["diff_ids"].as_array().unwrap().len(), config["history"].as_array().unwrap().len()), (3, 2));

        // the second time only the program travels
        r.lock().unwrap().asked.clear();
        let next = build_for_job(b"program 2", "arm64", Some(&found.pinned)).await.unwrap();
        push(&format!("{host}/mine/app"), "Basic pw", &next, "v2").await.unwrap();
        let asked = r.lock().unwrap().asked.clone();
        assert_eq!(asked.iter().filter(|a| a.starts_with("post")).count(), 2, "{asked:?}");
        assert!(!asked.iter().any(|a| a.starts_with("get") && a.contains(&id(&big))), "{asked:?}");

        // a registry that takes at most 1 MB at once, and fails once in the middle
        r.lock().unwrap().limit = Some(1_000_000);
        r.lock().unwrap().blobs.retain(|k, _| !k.starts_with("to "));
        r.lock().unwrap().broken = ["patch 1?state=x".into()].into();
        r.lock().unwrap().asked.clear();
        push(&format!("{host}/mine/app"), "Basic pw", &next, "v3").await.unwrap();
        assert_eq!(there(&id(&big)), big);
        let asked = r.lock().unwrap().asked.clone();
        assert_eq!(asked.iter().filter(|a| a.starts_with("patch")).count(), 4, "{asked:?}");

        // an image as it is, with the digest that it had
        r.lock().unwrap().limit = None;
        for from in [format!("{host}/me/base:stable"), format!("{host}/me/base@{index}"), format!("{host}/me/base@{one}")] {
            r.lock().unwrap().blobs.retain(|k, _| !k.starts_with("to "));
            copy(&from, "amd64", &format!("{host}/mine/copy"), "Basic pw", "c").await.unwrap();
            assert_eq!(id(&r.lock().unwrap().manifests["to c"]), one);
            assert_eq!((there(&id(&big)), there(&id(b"first")).len()), (big.clone(), 5));
            assert_eq!(r.lock().unwrap().blobs.keys().filter(|k| k.starts_with("to ")).count(), 3);
        }
        let e = copy(&format!("{host}/me/base:stable"), "riscv64", &format!("{host}/mine/copy"), "Basic pw", "c").await.unwrap_err();
        assert!(e.message().contains("no version for riscv64"), "{e}");

        // the digest of one version doesn't fit every cloud
        let only = format!("{host}/me/base@{one}");
        assert!(build_for_job(b"p", "amd64", Some(&only)).await.is_ok());
        assert!(build_for_job(b"p", "arm64", Some(&only)).await.unwrap_err().message().contains("a version for amd64"));
        assert!(build_for_job(b"p", "riscv64", Some(&found.pinned)).await.unwrap_err().message().contains("only for amd64, arm64"));
        let e = build_for_job(b"p", "amd64", Some(&format!("{host}/me/base:stable"))).await.unwrap_err();
        assert!(e.message().contains("needs a digest"), "{e}");
        // somebody changed the content
        r.lock().unwrap().manifests.insert(index.clone(), b"{}".to_vec());
        assert!(build_for_job(b"p", "amd64", Some(&found.pinned)).await.unwrap_err().message().contains("another content"));
        let e = look_up(&format!("{host}/me/base:none")).await.unwrap_err();
        assert!(e.message().contains("no public image at"), "{e}");
    }
}
