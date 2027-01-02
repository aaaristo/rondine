//! Container images with one static program in them (`scratch`: no shell, no libc, no CA bundle, since TLS
//! roots are compiled in), built in memory in the OCI format and pushed with the registry HTTP API. No Docker
//! daemon is needed for this.

mod base;

pub use base::{look_up, BaseImage, Found};

use crate::client;
use flate2::write::GzEncoder;
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use rondine::http::Bytes;
use rondine::{Error, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::future::Future;
use std::io::Write;
use std::time::{Duration, Instant};

fn sha256_hex(b: &[u8]) -> String {
    Sha256::digest(b).iter().map(|b| format!("{b:02x}")).collect()
}

pub const MANIFEST_TYPE: &str = "application/vnd.oci.image.manifest.v1+json";
pub const CONFIG_TYPE: &str = "application/vnd.oci.image.config.v1+json";
pub const LAYER_TYPE: &str = "application/vnd.oci.image.layer.v1.tar+gzip";
/// Where the binary lives in the image.
pub const ENTRYPOINT: &str = "/app";
/// Where it lives in an image with a base, which may have an `/app` of its own.
pub const ENTRYPOINT_ON_BASE: &str = "/.rondine/app";
/// The unprivileged user the service runs as (distroless `nonroot`).
pub const USER: &str = "65532:65532";

/// A built image, ready to push.
#[derive(Debug, Clone)]
pub struct ContainerImage {
    pub layer: Vec<u8>,
    pub config: Vec<u8>,
    pub manifest: Vec<u8>,
    /// `sha256:...` of the manifest: the image's identity.
    pub digest: String,
    /// Where the layers below `layer` come from.
    pub base: Option<BaseImage>,
}

fn octal(field: &mut [u8], value: u64) {
    let s = format!("{value:0width$o}\0", width = field.len() - 1);
    field.copy_from_slice(s.as_bytes());
}

/// One ustar header block.
fn tar_header(name: &str, mode: u32, size: u64, typeflag: u8) -> [u8; 512] {
    let mut h = [0u8; 512];
    h[..name.len()].copy_from_slice(name.as_bytes());
    octal(&mut h[100..108], mode as u64);
    octal(&mut h[108..116], 0); // uid
    octal(&mut h[116..124], 0); // gid
    octal(&mut h[124..136], size);
    octal(&mut h[136..148], 0); // mtime: fixed, so builds are reproducible
    h[148..156].copy_from_slice(b"        "); // checksum placeholder
    h[156] = typeflag;
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    let sum: u32 = h.iter().map(|&b| b as u32).sum();
    let s = format!("{sum:06o}\0 ");
    h[148..156].copy_from_slice(s.as_bytes());
    h
}

/// The uncompressed layer: `/app` (0755) and a world-writable `/tmp`.
pub fn layer_tar(binary: &[u8]) -> Vec<u8> {
    let mut t = Vec::with_capacity(binary.len() + 3 * 512 + 1024);
    t.extend_from_slice(&tar_header("tmp/", 0o1777, 0, b'5'));
    t.extend_from_slice(&tar_header(ENTRYPOINT.trim_start_matches('/'), 0o755, binary.len() as u64, b'0'));
    t.extend_from_slice(binary);
    t.resize(t.len().div_ceil(512) * 512, 0);
    t.extend_from_slice(&[0u8; 1024]); // end of archive
    t
}

/// The layer that adds the program to a base: `/.rondine/app`, and nothing else.
fn layer_tar_on_base(binary: &[u8]) -> Vec<u8> {
    let mut t = Vec::with_capacity(binary.len() + 3 * 512 + 1024);
    t.extend_from_slice(&tar_header(".rondine/", 0o755, 0, b'5'));
    t.extend_from_slice(&tar_header(ENTRYPOINT_ON_BASE.trim_start_matches('/'), 0o755, binary.len() as u64, b'0'));
    t.extend_from_slice(binary);
    t.resize(t.len().div_ceil(512) * 512, 0);
    t.extend_from_slice(&[0u8; 1024]);
    t
}

fn gzip(tar: &[u8]) -> Result<Vec<u8>> {
    let mut gz = GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(tar).map_err(|e| Error::internal(format!("gzip: {e}")))?;
    gz.finish().map_err(|e| Error::internal(format!("gzip: {e}")))
}

/// Builds the image for a job: on its base, or as [`build`] does without one.
pub async fn build_for_job(binary: &[u8], architecture: &str, base: Option<&str>) -> Result<ContainerImage> {
    match base {
        None => build(binary, architecture),
        Some(b) => build_on(binary, BaseImage::find(b, architecture).await?),
    }
}

/// Adds the program to a base image and makes it the one that starts. User, environment and folder stay the base's.
pub fn build_on(binary: &[u8], base: BaseImage) -> Result<ContainerImage> {
    let tar = layer_tar_on_base(binary);
    let layer = gzip(&tar)?;
    let mut config = base.config.clone();
    let bad = || Error::invalid(format!("the settings of the image {} are incomplete", base.reference));
    if !config["config"].is_object() {
        config["config"] = json!({});
    }
    let own = config["config"].as_object_mut().ok_or_else(bad)?;
    own.insert("Entrypoint".into(), json!([ENTRYPOINT_ON_BASE]));
    // belongs to the program that would have started
    own.remove("Cmd");
    own.remove("Healthcheck");
    let ids = config["rootfs"]["diff_ids"].as_array_mut().filter(|ids| ids.len() == base.layers.len()).ok_or_else(bad)?;
    ids.push(format!("sha256:{}", sha256_hex(&tar)).into());
    // it has to match the layers, and some images leave it out
    if let Some(h) = config["history"].as_array_mut() {
        h.push(json!({ "created_by": "rondine", "comment": "static binary" }));
    }
    let config = serde_json::to_vec(&config)?;
    let mut layers: Vec<Value> = base.layers.iter().map(|l| json!({ "mediaType": l.media_type, "digest": l.digest, "size": l.size })).collect();
    layers.push(json!({ "mediaType": LAYER_TYPE, "digest": format!("sha256:{}", sha256_hex(&layer)), "size": layer.len() }));
    let manifest = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": MANIFEST_TYPE,
        "config": { "mediaType": CONFIG_TYPE, "digest": format!("sha256:{}", sha256_hex(&config)), "size": config.len() },
        "layers": layers,
    }))?;
    let digest = format!("sha256:{}", sha256_hex(&manifest));
    Ok(ContainerImage { layer, config, manifest, digest, base: Some(base) })
}

/// Builds the image for a static Linux executable. `architecture` is `amd64` or `arm64`.
pub fn build(binary: &[u8], architecture: &str) -> Result<ContainerImage> {
    let tar = layer_tar(binary);
    let diff_id = format!("sha256:{}", sha256_hex(&tar));
    let layer = gzip(&tar)?;
    let config = serde_json::to_vec(&json!({
        "architecture": architecture,
        "os": "linux",
        "config": { "Entrypoint": [ENTRYPOINT], "User": USER, "Env": ["PATH=/"], "WorkingDir": "/" },
        "rootfs": { "type": "layers", "diff_ids": [diff_id] },
        "history": [{ "created_by": "rondine", "comment": "static binary" }],
    }))?;
    let manifest = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": MANIFEST_TYPE,
        "config": { "mediaType": CONFIG_TYPE, "digest": format!("sha256:{}", sha256_hex(&config)), "size": config.len() },
        "layers": [{ "mediaType": LAYER_TYPE, "digest": format!("sha256:{}", sha256_hex(&layer)), "size": layer.len() }],
    }))?;
    let digest = format!("sha256:{}", sha256_hex(&manifest));
    Ok(ContainerImage { layer, config, manifest, digest, base: None })
}

/// Registries on this computer, as in tests, have no certificate.
fn origin(host: &str) -> String {
    let local = ["localhost", "127.0.0.1"].contains(&host.split(':').next().unwrap_or_default());
    format!("{}://{host}", if local { "http" } else { "https" })
}

/// How to sign in to a registry that images are pushed to. Signing in can be repeated: a large base image takes
/// longer on a slow line than one sign-in is valid.
pub struct Access<'a> {
    sign_in: Box<dyn Fn() -> BoxFuture<'a, Result<String>> + Send + Sync + 'a>,
    piece: Option<usize>,
}

impl<'a> Access<'a> {
    /// `sign_in` returns the `Authorization` header.
    pub fn new<F: Future<Output = Result<String>> + Send + 'a>(sign_in: impl Fn() -> F + Send + Sync + 'a) -> Self {
        Access { sign_in: Box::new(move || Box::pin(sign_in())), piece: None }
    }

    /// Uploads in pieces of so many bytes, also if the registry doesn't ask for it: a connection that breaks then
    /// costs one piece. Only for registries that take pieces; Artifact Registry doesn't.
    pub fn in_pieces(mut self, bytes: usize) -> Self {
        self.piece = Some(bytes);
        self
    }
}

/// A sign-in is used for so long. The shortest that a registry gives out is valid for an hour.
const SIGNED_IN: Duration = Duration::from_secs(600);

/// A registry that images are pushed to.
struct Target<'a, 'b> {
    host: &'a str,
    /// `https://<host>/v2/<name>`
    base: String,
    access: &'a Access<'b>,
    signed_in: tokio::sync::Mutex<Option<(String, Instant)>>,
}

impl Target<'_, '_> {
    fn fail(&self, what: &str, e: impl std::fmt::Display) -> Error {
        Error::unavailable(format!("container registry {}: {what}: {e}", self.host))
    }

    /// The `Authorization` header, from a new sign-in if the last one isn't fresh.
    async fn auth(&self) -> Result<String> {
        let mut signed_in = self.signed_in.lock().await;
        if let Some((auth, at)) = signed_in.as_ref() {
            if at.elapsed() < SIGNED_IN {
                return Ok(auth.clone());
            }
        }
        let auth = (self.access.sign_in)().await?;
        *signed_in = Some((auth.clone(), Instant::now()));
        Ok(auth)
    }

    /// After a failure: the next request signs in again.
    async fn sign_out(&self) {
        *self.signed_in.lock().await = None;
    }

    async fn has(&self, digest: &str) -> Result<bool> {
        let head = client(true).head(format!("{}/blobs/{digest}", self.base)).header("authorization", self.auth().await?).send().await.map_err(|e| self.fail("HEAD blob", e))?;
        Ok(head.status().is_success())
    }

    /// Sends one request of an upload. Returns where the next one goes.
    async fn send(&self, what: &str, req: reqwest::RequestBuilder, to: &str) -> Result<reqwest::Response> {
        // some registries store elsewhere, with a signed link
        let ours = to.starts_with(&format!("{}/", origin(self.host)));
        let req = if ours { req.header("authorization", self.auth().await?) } else { req };
        let res = req.send().await.map_err(|e| self.fail(what, e))?;
        if !res.status().is_success() {
            return Err(self.fail(what, format!("{} {}", res.status(), res.text().await.unwrap_or_default())));
        }
        Ok(res)
    }

    fn location(&self, res: &reqwest::Response) -> Option<String> {
        let to = res.headers().get("location")?.to_str().ok()?;
        Some(if to.starts_with("http") { to.to_owned() } else { format!("{}{to}", origin(self.host)) })
    }

    /// Uploads a blob: in one request, or in pieces if the registry says how large they may be, or is known to
    /// take them.
    async fn put(&self, digest: &str, size: u64, body: impl Stream<Item = reqwest::Result<Bytes>> + Send + 'static, limit: Duration) -> Result<()> {
        let http = client(true);
        let begin = format!("{}/blobs/uploads/", self.base);
        let start = self.send("start upload", http.post(&begin).header("content-length", "0"), &begin).await?;
        let mut to = self.location(&start).ok_or_else(|| self.fail("start upload", "no Location header"))?;
        let says = |name: &str| start.headers().get(name).and_then(|v| v.to_str().ok()?.parse::<usize>().ok()).filter(|n| *n > 0);
        let piece = says("oci-chunk-max-length").map(|max| PIECE.max(says("oci-chunk-min-length").unwrap_or(0)).min(max)).or(self.access.piece);

        let (mut rest, mut length) = (reqwest::Body::from(Bytes::new()), 0);
        match piece.filter(|p| (*p as u64) < size) {
            None => (rest, length) = (reqwest::Body::wrap_stream(body), size),
            Some(piece) => {
                let (mut body, mut buffer, mut sent) = (std::pin::pin!(body), Vec::new(), 0);
                loop {
                    let next = body.next().await.transpose().map_err(|e| self.fail("read the layer", e))?;
                    let ended = next.is_none();
                    buffer.extend_from_slice(&next.unwrap_or_default());
                    while buffer.len() >= piece || (ended && !buffer.is_empty()) {
                        let later = buffer.split_off(piece.min(buffer.len()));
                        let part = Bytes::from(std::mem::replace(&mut buffer, later));
                        to = self.put_piece(http, &to, sent, part.clone()).await?;
                        sent += part.len();
                    }
                    if ended {
                        break;
                    }
                }
            }
        }
        let sep = if to.contains('?') { '&' } else { '?' };
        let end = http
            .put(format!("{to}{sep}digest={}", digest.replace(':', "%3A")))
            .header("content-type", "application/octet-stream")
            .header("content-length", length)
            .body(rest)
            .timeout(limit);
        self.send("upload", end, &to).await.map(drop)
    }

    /// One piece, again if it doesn't arrive. Returns where the next one goes.
    async fn put_piece(&self, http: &reqwest::Client, to: &str, from: usize, piece: Bytes) -> Result<String> {
        let mut attempt = 1;
        loop {
            let req = http
                .patch(to)
                .header("content-type", "application/octet-stream")
                .header("content-length", piece.len())
                .header("content-range", format!("{from}-{}", from + piece.len() - 1))
                .body(piece.clone())
                .timeout(SMALL);
            match self.send("upload a piece", req, to).await {
                Ok(res) => return self.location(&res).ok_or_else(|| self.fail("upload a piece", "no Location header")),
                Err(e) if attempt >= 5 => return Err(e),
                Err(_) => self.sign_out().await,
            }
            tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
            attempt += 1;
        }
    }
}

/// How much is sent at once, if the registry wants pieces.
const PIECE: usize = 16 * 1024 * 1024;
/// For several megabytes, maybe on a slow line.
const SMALL: Duration = Duration::from_secs(900);

/// Pushes the image (blobs, then the manifest under `tag`) to `path`, which is `<registry>/<name>`. Returns the pinned reference `<path>@sha256:...`. Blobs already present are skipped;
/// those of a base image go from registry to registry.
pub async fn push(path: &str, access: &Access<'_>, image: &ContainerImage, tag: &str) -> Result<String> {
    let (host, name) = path.split_once('/').ok_or_else(|| Error::invalid(format!("bad image path {path}")))?;
    let to = Target { host, base: format!("{}/v2/{name}", origin(host)), access, signed_in: Default::default() };
    if let Some(base) = &image.base {
        base.copy_to(&to).await?;
    }
    for blob in [&image.layer, &image.config] {
        let digest = format!("sha256:{}", sha256_hex(blob));
        if !to.has(&digest).await? {
            let body = Bytes::from(blob.clone());
            to.put(&digest, body.len() as u64, futures::stream::iter([Ok(body)]), SMALL).await?;
        }
    }
    let res = client(true)
        .put(format!("{}/manifests/{tag}", to.base))
        .header("authorization", to.auth().await?)
        .header("content-type", MANIFEST_TYPE)
        .body(image.manifest.clone())
        .send()
        .await
        .map_err(|e| to.fail("manifest", e))?;
    if !res.status().is_success() {
        return Err(to.fail("manifest", format!("{} {}", res.status(), res.text().await.unwrap_or_default())));
    }
    Ok(format!("{path}@{}", image.digest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn builds_a_valid_image() {
        let bin = b"\x7fELF fake binary".repeat(100);
        let img = build(&bin, "arm64").unwrap();
        // the layer is a gzipped tar with /tmp and /app
        let mut tar = Vec::new();
        flate2::read::GzDecoder::new(&img.layer[..]).read_to_end(&mut tar).unwrap();
        assert_eq!(tar, layer_tar(&bin));
        assert_eq!(tar.len() % 512, 0);
        assert_eq!(&tar[..4], b"tmp/");
        assert_eq!(&tar[512..515], b"app");
        assert_eq!(&tar[512 + 257..512 + 262], b"ustar");
        assert_eq!(&tar[512 + 100..512 + 107], b"0000755");
        // header checksum
        let h = &tar[512..1024];
        let mut copy = h.to_vec();
        copy[148..156].copy_from_slice(b"        ");
        let sum: u32 = copy.iter().map(|&b| b as u32).sum();
        assert_eq!(std::str::from_utf8(&h[148..154]).unwrap(), format!("{sum:06o}"));
        assert_eq!(&tar[1024..1024 + bin.len()], &bin[..]);

        let m: Value = serde_json::from_slice(&img.manifest).unwrap();
        assert_eq!(m["config"]["digest"], format!("sha256:{}", sha256_hex(&img.config)));
        assert_eq!(m["layers"][0]["digest"], format!("sha256:{}", sha256_hex(&img.layer)));
        assert_eq!(m["layers"][0]["size"], img.layer.len());
        let c: Value = serde_json::from_slice(&img.config).unwrap();
        assert_eq!(c["architecture"], "arm64");
        assert_eq!(c["config"]["Entrypoint"][0], "/app");
        assert_eq!(c["rootfs"]["diff_ids"][0], format!("sha256:{}", sha256_hex(&tar)));
        assert_eq!(img.digest, format!("sha256:{}", sha256_hex(&img.manifest)));
        assert_eq!(build(&bin, "arm64").unwrap().digest, img.digest, "reproducible");
    }
}
