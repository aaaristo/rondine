//! Brings an image to where the cluster gets it: a registry, or the nodes of a cluster on this computer.

use super::objects::Names;
use super::{step, text, Change, Clients, Log, Step, TargetSpec};
use crate::provision::Result;
use base64::{engine::general_purpose::STANDARD, Engine};
use rondine_fetch::image::{push, ContainerImage, CONFIG_TYPE, LAYER_TYPE, MANIFEST_TYPE};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

/// For images that no registry has: Knative doesn't ask one for them.
const NOWHERE: &str = "kind.local";

/// The name of the image in the cluster.
pub(super) fn reference(t: &TargetSpec, digest: &str) -> Result<String> {
    place(t.registry.as_deref(), &t.context, &Names::new(t).base, digest).ok_or_else(|| format!("target `{}` needs a registry that the cluster can pull images from: `.registry(\"ghcr.io/acme\")`", t.target))
}

/// The same for the image of jobs with this base.
pub(super) fn reference_on(t: &TargetSpec, base: &str, digest: &str) -> Result<String> {
    let registry = t.registry.as_deref().ok_or_else(|| format!("jobs of `{}` have the base image {base}, which only a registry can put below the program. Add `.registry(..)` to the target `{}`", t.app, t.target))?;
    // under a name of its own, because people look there for the app
    Ok(format!("{}/{}-{}@{digest}", registry.trim_end_matches('/'), Names::new(t).base, rondine::jobs::base_key(base)))
}

/// The same for any image. `None`: without a registry, it can only go to a cluster made with kind.
pub(in crate::provision) fn place(registry: Option<&str>, context: &str, name: &str, digest: &str) -> Option<String> {
    match registry {
        Some(r) => Some(format!("{}/{name}@{digest}", r.trim_end_matches('/'))),
        None => kind(context).map(|_| format!("{NOWHERE}/{name}:{}", &digest.trim_start_matches("sha256:")[..40])),
    }
}

/// The code of an image, for people.
pub(super) fn code(reference: &str) -> String {
    reference.rsplit(':').next().unwrap_or_default().chars().take(12).collect()
}

/// The name of a cluster that was made with kind.
fn kind(context: &str) -> Option<&str> {
    context.strip_prefix("kind-")
}

/// A program for another processor only runs where the node can emulate it, as with Docker Desktop.
pub(super) async fn note(c: &Clients) -> Result<Option<Step>> {
    let nodes = c.api.list("v1", "Node", None, "").await?;
    let other = nodes.iter().filter_map(|n| n["status"]["nodeInfo"]["architecture"].as_str()).find(|a| *a != "amd64");
    Ok(other.map(|a| step("image", "processor", "", Change::Attention(format!("the program is built for amd64, and a node has {a}; there it only runs if the node can emulate it")))))
}

pub(super) async fn ship(t: &TargetSpec, to: &str, image: &ContainerImage, log: Log<'_>) -> Result<()> {
    deliver(t.registry.as_deref(), &t.context, to, image).await?;
    log(format!("image {to}"));
    Ok(())
}

/// Brings an image to its [`place`].
pub(in crate::provision) async fn deliver(registry: Option<&str>, context: &str, to: &str, image: &ContainerImage) -> Result<()> {
    match registry {
        Some(registry) => {
            let path = to.split('@').next().unwrap_or_default();
            let host = registry.split('/').next().unwrap_or_default();
            let auth = sign_in(path, login(host).await?).await?;
            // not `latest`, which somebody could pull by accident
            push(path, &auth, image, &format!("rondine-{}", code(&image.digest))).await.map(drop).map_err(text)
        }
        None => load(kind(context).unwrap_or_default(), to, image).await,
    }
}

async fn run(program: &str, args: &[&str], input: &[u8]) -> Result<Vec<u8>> {
    let failed = |e: std::io::Error| format!("cannot run `{program}`: {e}");
    let mut child = Command::new(program).args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().map_err(failed)?;
    let stdin = child.stdin.take();
    let feed = async {
        if let Some(mut i) = stdin {
            // one that ends early says why itself
            let _ = i.write_all(input).await;
        }
    };
    let ((), out) = tokio::join!(feed, child.wait_with_output());
    let out = out.map_err(failed)?;
    if !out.status.success() {
        let why = [&out.stderr, &out.stdout].map(|t| String::from_utf8_lossy(t).trim().to_owned());
        return Err(format!("`{program} {}`: {}", args.join(" "), why.iter().find(|w| !w.is_empty()).map_or("failed", String::as_str)));
    }
    Ok(out.stdout)
}

/// Puts the image into every node of a cluster made with kind.
async fn load(cluster: &str, name: &str, image: &ContainerImage) -> Result<()> {
    let nodes = run("docker", &["ps", "--filter", &format!("label=io.x-k8s.kind.cluster={cluster}"), "--format", "{{.Names}}"], b"").await?;
    let nodes = String::from_utf8_lossy(&nodes).into_owned();
    if nodes.trim().is_empty() {
        return Err(format!("Docker on this computer has no kind cluster `{cluster}`; without one, the target needs `.registry(..)`"));
    }
    let archive = archive(name, image);
    for node in nodes.lines() {
        let have = run("docker", &["exec", node, "ctr", "-n", "k8s.io", "images", "ls", "-q", &format!("name=={name}")], b"").await?;
        if have.is_empty() {
            run("docker", &["exec", "-i", node, "ctr", "-n", "k8s.io", "images", "import", "-"], &archive).await?;
        }
    }
    Ok(())
}

/// The image as a file: a folder in [OCI's layout](https://github.com/opencontainers/image-spec/blob/main/image-layout.md), in a tar.
fn archive(name: &str, image: &ContainerImage) -> Vec<u8> {
    let manifest: Value = serde_json::from_slice(&image.manifest).unwrap_or_default();
    let blob = |digest: &str| format!("blobs/sha256/{}", digest.trim_start_matches("sha256:"));
    let of = |v: &Value| blob(v["digest"].as_str().unwrap_or_default());
    debug_assert!(manifest["config"]["mediaType"] == CONFIG_TYPE && manifest["layers"][0]["mediaType"] == LAYER_TYPE);
    let index = json!({ "schemaVersion": 2, "manifests": [{ "mediaType": MANIFEST_TYPE, "digest": image.digest, "size": image.manifest.len(), "annotations": { "io.containerd.image.name": name } }] });
    let mut out = Vec::new();
    for (path, data) in [
        ("oci-layout".to_owned(), br#"{"imageLayoutVersion":"1.0.0"}"#.to_vec()),
        ("index.json".to_owned(), index.to_string().into_bytes()),
        (blob(&image.digest), image.manifest.clone()),
        (of(&manifest["config"]), image.config.clone()),
        (of(&manifest["layers"][0]), image.layer.clone()),
    ] {
        let mut h = [0u8; 512];
        let mut put = |at: usize, text: &str| h[at..at + text.len()].copy_from_slice(text.as_bytes());
        put(0, &path);
        put(100, "0000644");
        put(108, "0000000");
        put(116, "0000000");
        put(124, &format!("{:011o}", data.len()));
        put(136, "00000000000");
        put(148, "        ");
        put(156, "0");
        put(257, "ustar");
        put(263, "00");
        let sum: u32 = h.iter().map(|b| u32::from(*b)).sum();
        h[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
        out.extend_from_slice(&h);
        out.extend_from_slice(&data);
        out.resize(out.len().div_ceil(512) * 512, 0);
    }
    out.resize(out.len() + 1024, 0);
    out
}

/// What `docker login` stored for a registry: a name and a password.
pub(in crate::provision) async fn login(host: &str) -> Result<Option<(String, String)>> {
    let folder = std::env::var_os("DOCKER_CONFIG").map(PathBuf::from).or_else(|| Some(PathBuf::from(std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))?).join(".docker")));
    let config = folder.and_then(|f| std::fs::read(f.join("config.json")).ok()).and_then(|b| serde_json::from_slice::<Value>(&b).ok()).unwrap_or_default();
    // Docker Hub has an old name there
    let key = if host == "docker.io" { "https://index.docker.io/v1/" } else { host };
    if let Some(helper) = config["credHelpers"][key].as_str().or(config["credsStore"].as_str()) {
        // one without an entry fails, and then the registry says whether it needs one
        if let Ok(out) = run(&format!("docker-credential-{helper}"), &["get"], key.as_bytes()).await {
            let v: Value = serde_json::from_slice(&out).map_err(|e| format!("docker-credential-{helper}: {e}"))?;
            if let (Some(user), Some(secret)) = (v["Username"].as_str(), v["Secret"].as_str()) {
                return Ok(Some((user.to_owned(), secret.to_owned())));
            }
        }
    }
    Ok(config["auths"][key]["auth"].as_str().and_then(|a| decoded(a)))
}

fn decoded(auth: &str) -> Option<(String, String)> {
    let text = String::from_utf8(STANDARD.decode(auth).ok()?).ok()?;
    text.split_once(':').map(|(u, p)| (u.to_owned(), p.to_owned()))
}

/// A value of a `WWW-Authenticate` header.
fn param<'a>(header: &'a str, key: &str) -> Option<&'a str> {
    header.split_once(&format!("{key}=\""))?.1.split('"').next()
}

/// The `Authorization` header for pushing to `path`. Most registries give out a token for it.
pub(in crate::provision) async fn sign_in(path: &str, login: Option<(String, String)>) -> Result<String> {
    let (host, name) = path.split_once('/').ok_or_else(|| format!("`{path}` is no place for images; a registry has a name such as `ghcr.io/acme`"))?;
    let here = ["localhost", "127.0.0.1"].contains(&host.split(':').next().unwrap_or_default());
    let failed = |e: reqwest::Error| format!("container registry {host}: {}", e.without_url());
    let (http, limit) = (rondine_fetch::http(), std::time::Duration::from_secs(30));
    let ask = http.get(format!("{}://{host}/v2/", if here { "http" } else { "https" })).timeout(limit).send().await.map_err(failed)?;
    let wanted = ask.headers().get("www-authenticate").and_then(|v| v.to_str().ok()).unwrap_or_default().to_owned();
    let basic = login.as_ref().map(|(u, p)| format!("Basic {}", STANDARD.encode(format!("{u}:{p}"))));
    let missing = || format!("the registry {host} wants a password; sign in with `docker login {host}`");
    if ask.status().as_u16() != 401 {
        return Ok(basic.unwrap_or_default());
    }
    if !wanted.to_lowercase().starts_with("bearer") {
        return basic.ok_or_else(missing);
    }
    let realm = param(&wanted, "realm").filter(|r| r.starts_with("https://") || here).ok_or_else(|| format!("the registry {host} doesn't say where to sign in"))?;
    let scope = format!("repository:{name}:pull,push");
    let mut query = vec![format!("scope={scope}")];
    query.extend(param(&wanted, "service").map(|s| format!("service={}", s.replace(' ', "%20"))));
    let mut req = http.get(format!("{realm}{}{}", if realm.contains('?') { '&' } else { '?' }, query.join("&")));
    if let Some(b) = &basic {
        req = req.header("authorization", b);
    }
    let res = req.timeout(limit).send().await.map_err(failed)?;
    if matches!(res.status().as_u16(), 401 | 403) {
        return Err(if basic.is_some() { format!("the registry {host} refuses the password for {name}; sign in again with `docker login {host}`") } else { missing() });
    }
    let answer: Value = serde_json::from_slice(&res.bytes().await.map_err(failed)?).unwrap_or_default();
    let token = answer["token"].as_str().or(answer["access_token"].as_str()).ok_or_else(|| format!("the registry {host} gave no token"))?;
    Ok(format!("Bearer {token}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(context: &str, registry: Option<&str>) -> TargetSpec {
        TargetSpec { app: "shop".into(), env: "prod".into(), target: "ik".into(), context: context.into(), registry: registry.map(str::to_owned), ..Default::default() }
    }

    #[test]
    fn where_images_go() {
        let digest = format!("sha256:{}", "ab".repeat(32));
        assert_eq!(reference(&target("x", Some("ghcr.io/acme/")), &digest).unwrap(), format!("ghcr.io/acme/shop-prod-ik@{digest}"));
        let here = reference(&target("kind-rondine", None), &digest).unwrap();
        assert_eq!(here, format!("kind.local/shop-prod-ik:{}", "ab".repeat(20)));
        assert!(reference(&target("x", None), &digest).unwrap_err().contains(".registry("));
        assert_eq!((code(&here), code(&digest)), ("abababababab".into(), "abababababab".into()));
    }

    #[test]
    fn what_docker_and_registries_say() {
        assert_eq!(decoded(&STANDARD.encode("me:a:b")), Some(("me".into(), "a:b".into())));
        let h = r#"Bearer realm="https://ghcr.io/token",service="ghcr.io",scope="x""#;
        assert_eq!((param(h, "realm"), param(h, "service"), param(h, "nope")), (Some("https://ghcr.io/token"), Some("ghcr.io"), None));
    }

    /// A registry that wants a token, as [its protocol](https://distribution.github.io/distribution/spec/auth/token/) describes it.
    #[tokio::test]
    async fn a_token_to_push_with() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let own = host.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let mut b = vec![0; 8192];
                let n = s.read(&mut b).await.unwrap();
                let asked = String::from_utf8_lossy(&b[..n]).to_lowercase();
                // `me:right`
                let allowed = asked.contains("authorization: basic bwu6cmlnahq=");
                let (status, header, body) = match asked.lines().next().unwrap_or_default() {
                    "get /v2/ http/1.1" => ("401 Unauthorized", format!("www-authenticate: Bearer realm=\"http://{own}/token\",service=\"a registry\"\r\n"), ""),
                    "get /token?scope=repository:acme/shop:pull,push&service=a%20registry http/1.1" if allowed => ("200 OK", String::new(), r#"{"token":"abc"}"#),
                    _ => ("403 Forbidden", String::new(), ""),
                };
                let _ = s.write_all(format!("HTTP/1.1 {status}\r\n{header}content-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            }
        });
        let path = format!("{host}/acme/shop");
        let me = |password: &str| Some(("me".to_owned(), password.to_owned()));
        assert_eq!(sign_in(&path, me("right")).await.unwrap(), "Bearer abc");
        assert!(sign_in(&path, me("wrong")).await.unwrap_err().contains("refuses the password"));
        assert!(sign_in(&path, None).await.unwrap_err().contains(&format!("docker login {host}")));
    }
}
