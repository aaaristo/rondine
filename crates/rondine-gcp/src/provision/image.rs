//! The Cloud Run container image: a static `x86_64-unknown-linux-musl` binary in a
//! single-layer image with nothing else in it (`scratch`: no shell, no libc, no CA bundle,
//! since TLS roots are compiled in), built in memory as an OCI image and pushed to
//! Artifact Registry with the registry HTTP API. No Docker daemon is needed for the image
//! itself, only for compiling (see [`musl_build_command`]).

use crate::rest::{sha256_hex, Rest};
use base64::Engine;
use rondine::{Error, Result};
use flate2::write::GzEncoder;
use serde_json::json;
#[cfg(test)]
use serde_json::Value;
use std::io::Write;
use std::path::Path;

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

/// Builds the image for a static linux/amd64 executable.
pub fn build(binary: &[u8]) -> Result<ContainerImage> {
    let tar = layer_tar(binary);
    let diff_id = format!("sha256:{}", sha256_hex(&tar));
    let mut gz = GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&tar).map_err(|e| Error::internal(format!("gzip: {e}")))?;
    let layer = gz.finish().map_err(|e| Error::internal(format!("gzip: {e}")))?;
    let config = serde_json::to_vec(&json!({
        "architecture": "amd64",
        "os": "linux",
        "config": { "Entrypoint": [ENTRYPOINT], "User": USER, "Env": ["PATH=/"], "WorkingDir": "/" },
        "rootfs": { "type": "layers", "diff_ids": [diff_id] },
        "history": [{ "created_by": "rondine-gcp", "comment": "static binary" }],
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

/// `us-central1-docker.pkg.dev/<project>/<repository>/app`
pub fn repository_path(region: &str, project: &str, repository: &str) -> String {
    format!("{region}-docker.pkg.dev/{project}/{repository}/app")
}

/// Pushes the image (blobs, then the manifest under `tag`) to an Artifact Registry
/// repository path from [`repository_path`]. Returns the pinned reference
/// `<path>@sha256:...` that Cloud Run deploys. Blobs already present are skipped.
pub async fn push(rest: &Rest, path: &str, image: &ContainerImage, tag: &str) -> Result<String> {
    let (host, name) = path.split_once('/').ok_or_else(|| Error::invalid(format!("bad image path {path}")))?;
    let base = format!("https://{host}/v2/{name}");
    let http = rest.http().clone();
    // Artifact Registry takes an OAuth token as the password of user `oauth2accesstoken`
    let bearer = rest
        .bearer()
        .await
        .map_err(|e| e.into_error("Artifact Registry"))?
        .ok_or_else(|| Error::unavailable("no access token for Artifact Registry"))?;
    let basic = format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(format!("oauth2accesstoken:{bearer}")));
    let fail = |what: &str, e: String| Error::unavailable(format!("Artifact Registry {what}: {e}"));

    for blob in [&image.layer, &image.config] {
        let digest = format!("sha256:{}", sha256_hex(blob));
        let head = http.head(format!("{base}/blobs/{digest}")).header("authorization", &basic).send().await.map_err(|e| fail("HEAD blob", e.to_string()))?;
        if head.status().is_success() {
            continue;
        }
        let start = http
            .post(format!("{base}/blobs/uploads/"))
            .header("authorization", &basic)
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
        let put = http
            .put(format!("{location}{sep}digest={}", crate::rest::enc(&digest)))
            .header("authorization", &basic)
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
        .header("authorization", &basic)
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

/// The files of a generated wrapper crate: `Cargo.toml` and `src/main.rs`.
/// `rondine_gcp_dependency` is the dependency spec (`{ path = "..." }` or `"0.0.1"`).
pub fn wrapper_crate(app_package: &str, app_path: &Path, rondine_gcp_dependency: &str) -> Vec<(&'static str, String)> {
    vec![
        (
            "Cargo.toml",
            format!(
                "# generated by the rondine CLI; do not edit\n\
                 [package]\nname = \"rondine-gcp-wrapper\"\nversion = \"0.0.0\"\nedition = \"2021\"\npublish = false\n\n\
                 [dependencies]\napp = {{ package = {app_package:?}, path = {:?} }}\nrondine-gcp = {rondine_gcp_dependency}\n\n\
                 [profile.release]\nstrip = true\nlto = \"thin\"\n\n\
                 [workspace]\n",
                app_path.display().to_string()
            ),
        ),
        ("src/main.rs", "// generated by the rondine CLI; do not edit\nfn main() {\n    rondine_gcp::run(app::app())\n}\n".to_owned()),
    ]
}

/// `docker run` arguments that compile a wrapper crate into a static linux/amd64 musl
/// binary at `<target_dir>/x86_64-unknown-linux-musl/release/rondine-gcp-wrapper`.
/// `mounts` are host directories mounted at the same path (the project, the target dir,
/// path dependencies). The Docker socket is never mounted.
pub fn musl_build_command(wrapper_dir: &Path, target_dir: &Path, mounts: &[&Path]) -> Vec<String> {
    let mut args: Vec<String> = ["run", "--rm", "--platform", "linux/amd64"].iter().map(|s| s.to_string()).collect();
    for m in mounts {
        args.push("-v".into());
        args.push(format!("{}:{}", m.display(), m.display()));
    }
    args.extend(
        [
            "-v",
            "rondine-cargo-registry:/usr/local/cargo/registry",
            "-e",
            &format!("CARGO_TARGET_DIR={}", target_dir.display()),
            "-w",
            &wrapper_dir.display().to_string(),
            "rust:1-alpine",
            "sh",
            "-c",
            "apk add --no-cache musl-dev >/dev/null && cargo build --release --target x86_64-unknown-linux-musl",
        ]
        .iter()
        .map(|s| s.to_string()),
    );
    args
}

/// The compiled binary's path under the target dir used by [`musl_build_command`].
pub fn musl_binary(target_dir: &Path) -> std::path::PathBuf {
    target_dir.join("x86_64-unknown-linux-musl").join("release").join("rondine-gcp-wrapper")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn builds_a_valid_image() {
        let bin = b"\x7fELF fake binary".repeat(100);
        let img = build(&bin).unwrap();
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
        assert_eq!(c["architecture"], "amd64");
        assert_eq!(c["config"]["Entrypoint"][0], "/app");
        assert_eq!(c["rootfs"]["diff_ids"][0], format!("sha256:{}", sha256_hex(&tar)));
        assert_eq!(img.digest, format!("sha256:{}", sha256_hex(&img.manifest)));
        assert_eq!(build(&bin).unwrap().digest, img.digest, "reproducible");
    }

    #[test]
    fn build_helpers() {
        assert_eq!(repository_path("us-central1", "acme", "orders-prod-gcp-us"), "us-central1-docker.pkg.dev/acme/orders-prod-gcp-us/app");
        let files = wrapper_crate("orders", Path::new("/src/orders"), "{ path = \"/rn/crates/rondine-gcp\" }");
        assert!(files[0].1.contains("rondine-gcp = { path = \"/rn/crates/rondine-gcp\" }"));
        assert!(files[1].1.contains("rondine_gcp::run(app::app())"));
        let cmd = musl_build_command(Path::new("/p/.rondine/build/gcp"), Path::new("/p/target"), &[Path::new("/p")]);
        assert!(cmd.contains(&"linux/amd64".to_owned()) && cmd.iter().any(|a| a.contains("x86_64-unknown-linux-musl")));
        assert!(!cmd.iter().any(|a| a.contains("docker.sock")));
        assert!(musl_binary(Path::new("/t")).ends_with("x86_64-unknown-linux-musl/release/rondine-gcp-wrapper"));
    }
}
