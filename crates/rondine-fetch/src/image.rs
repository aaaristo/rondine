//! Container images with one static program in them (`scratch`: no shell, no libc, no CA bundle, since TLS
//! roots are compiled in), built in memory in the OCI format and pushed with the registry HTTP API. No Docker
//! daemon is needed for this.

use crate::client;
use flate2::write::GzEncoder;
use rondine::{Error, Result};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::io::Write;

fn sha256_hex(b: &[u8]) -> String {
    Sha256::digest(b).iter().map(|b| format!("{b:02x}")).collect()
}

pub const MANIFEST_TYPE: &str = "application/vnd.oci.image.manifest.v1+json";
pub const CONFIG_TYPE: &str = "application/vnd.oci.image.config.v1+json";
pub const LAYER_TYPE: &str = "application/vnd.oci.image.layer.v1.tar+gzip";
/// Where the binary lives in the image.
pub const ENTRYPOINT: &str = "/app";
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

/// Builds the image for a static Linux executable. `architecture` is `amd64` or `arm64`.
pub fn build(binary: &[u8], architecture: &str) -> Result<ContainerImage> {
    let tar = layer_tar(binary);
    let diff_id = format!("sha256:{}", sha256_hex(&tar));
    let mut gz = GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&tar).map_err(|e| Error::internal(format!("gzip: {e}")))?;
    let layer = gz.finish().map_err(|e| Error::internal(format!("gzip: {e}")))?;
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
    Ok(ContainerImage { layer, config, manifest, digest })
}

/// Pushes the image (blobs, then the manifest under `tag`) to `path`, which is `<registry>/<name>`. `auth` is
/// the `Authorization` header. Returns the pinned reference `<path>@sha256:...`. Blobs already present are skipped.
pub async fn push(path: &str, auth: &str, image: &ContainerImage, tag: &str) -> Result<String> {
    let (host, name) = path.split_once('/').ok_or_else(|| Error::invalid(format!("bad image path {path}")))?;
    let base = format!("https://{host}/v2/{name}");
    let http = client(true);
    let fail = |what: &str, e: String| Error::unavailable(format!("container registry {host}: {what}: {e}"));

    for blob in [&image.layer, &image.config] {
        let digest = format!("sha256:{}", sha256_hex(blob));
        let head = http.head(format!("{base}/blobs/{digest}")).header("authorization", auth).send().await.map_err(|e| fail("HEAD blob", e.to_string()))?;
        if head.status().is_success() {
            continue;
        }
        let start = http
            .post(format!("{base}/blobs/uploads/"))
            .header("authorization", auth)
            .header("content-length", "0")
            .send()
            .await
            .map_err(|e| fail("start upload", e.to_string()))?;
        if !start.status().is_success() {
            return Err(fail("start upload", start.status().to_string()));
        }
        let location = start
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| fail("start upload", "no Location header".into()))?
            .to_owned();
        let location = if location.starts_with("http") { location } else { format!("https://{host}{location}") };
        let sep = if location.contains('?') { '&' } else { '?' };
        let mut put = http.put(format!("{location}{sep}digest={}", digest.replace(':', "%3A")));
        // some registries store elsewhere, with a signed link
        if location.starts_with(&format!("https://{host}/")) {
            put = put.header("authorization", auth);
        }
        let put = put
            .header("content-type", "application/octet-stream")
            .body(blob.clone())
            .timeout(std::time::Duration::from_secs(900)) // several megabytes, maybe on a slow line
            .send()
            .await
            .map_err(|e| fail("upload", e.to_string()))?;
        if !put.status().is_success() {
            return Err(fail("upload", format!("{} {}", put.status(), put.text().await.unwrap_or_default())));
        }
    }
    let res = http
        .put(format!("{base}/manifests/{tag}"))
        .header("authorization", auth)
        .header("content-type", MANIFEST_TYPE)
        .body(image.manifest.clone())
        .send()
        .await
        .map_err(|e| fail("manifest", e.to_string()))?;
    if !res.status().is_success() {
        return Err(fail("manifest", format!("{} {}", res.status(), res.text().await.unwrap_or_default())));
    }
    Ok(format!("{path}@{}", image.digest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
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
