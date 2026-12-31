//! What jobs need: the app's program as a container image in Cloudflare's registry, and a container application
//! that ties it to the Durable Objects of class [`JOB_CLASS`], each of which runs one container.

use super::script::{had_jobs, Deployment};
use super::spec::{JobSpec, ManifestSpec, Names};
use super::target::{step, Artifact, Change, Clients, Step};
use crate::bindings::{job_image, JOB_CLASS};
use base64::Engine;
use rondine::jobs::base_key;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::time::Duration;

const REGISTRY: &str = "registry.cloudflare.com";
/// How long Cloudflare may take to prepare an image. The first one of an account takes minutes.
const PREPARE: Duration = Duration::from_secs(20 * 60);

async fn application(c: &Clients, account: &str, name: &str) -> Result<Option<Value>> {
    let found = c.api.get(&format!("/accounts/{account}/containers/applications?name={name}")).await?.unwrap_or(Value::Null);
    Ok(found.as_array().and_then(|a| a.iter().find(|x| x["name"] == name)).cloned())
}

/// The ID of the application, with which its log lines are marked.
pub(super) async fn application_id(c: &Clients, account: &str, n: &Names) -> Result<Option<String>> {
    Ok(application(c, account, &n.jobs()).await?.and_then(|a| a["id"].as_str().map(dashed)))
}

/// The API leaves out the dashes of a UUID, the log lines have them.
fn dashed(id: &str) -> String {
    if id.len() != 32 || !id.is_ascii() {
        return id.to_owned();
    }
    [&id[..8], &id[8..12], &id[12..16], &id[16..20], &id[20..]].join("-")
}

/// `tag`: the migration tag of the deployed script. An app that never had jobs isn't asked about, because a
/// sign-in without the permission for containers is enough for it.
pub(super) async fn plan(c: &Clients, account: &str, n: &Names, m: &ManifestSpec, tag: Option<&str>, new_code: bool, steps: &mut Vec<Step>) -> Result<()> {
    if m.jobs.is_empty() && !had_jobs(tag) {
        return Ok(());
    }
    let name = n.jobs();
    let change = match (!m.jobs.is_empty(), application(c, account, &name).await?.is_some()) {
        (false, false) => return Ok(()),
        (false, true) => Change::Delete,
        (true, false) => Change::Create,
        (true, true) if new_code => Change::Update("new code".into()),
        (true, true) => Change::Keep,
    };
    steps.push(step("container", "jobs", &name, change));
    Ok(())
}

/// The value of the `Authorization` header for the registry, valid for so many minutes, at most 720.
async fn registry_auth(c: &Clients, account: &str, minutes: u32) -> Result<String> {
    let body = json!({ "expiration_minutes": minutes, "permissions": ["pull", "push"] });
    let made = c.api.post(&format!("/accounts/{account}/containers/registries/{REGISTRY}/credentials"), &body).await?;
    match (made["username"].as_str(), made["password"].as_str()) {
        (Some(user), Some(password)) => Ok(format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}")))),
        // never show the answer: it may hold the password
        _ => Err(Error::unavailable("Cloudflare gave no credentials for its registry")),
    }
}

/// Uploads the program as an image for every base, waits until containers can start from them, and returns the names
/// that the class uses, with pinned references.
pub(super) async fn publish(c: &Clients, account: &str, n: &Names, m: &ManifestSpec, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<Vec<(String, String)>> {
    let program = artifact.program.as_ref().ok_or_else(|| Error::invalid("this release has no program for the app's jobs; build a new one"))?;
    let mut all = Vec::new();
    for base in JobSpec::bases(&m.jobs) {
        let key = base.map(base_key);
        let image = rondine_fetch::image::build_for_job(program, "amd64", base).await?;
        if let Some(b) = &image.base {
            log(format!("image {} ({} MB, copied the first time)", b.reference, b.bytes().div_ceil(1_000_000)));
        }
        let tag = tag(&artifact.hash, key.as_deref());
        // copying a large image can take long on a slow line
        let auth = registry_auth(c, account, if image.base.is_some() { 240 } else { 60 }).await?;
        let reference = rondine_fetch::image::push(&format!("{REGISTRY}/{account}/{}", n.jobs()), &auth, &image, &tag).await?;
        log(format!("container image {}:{tag}", n.jobs()));
        all.push((job_image(key.as_deref()), reference));
    }
    prepare(c, account, all.iter().map(|(_, reference)| reference.as_str()).collect(), log).await?;
    Ok(all)
}

/// The tag of an image: the hash of the program, and the key of the base if it has one.
fn tag(code: &str, base: Option<&str>) -> String {
    base.map_or_else(|| code.to_owned(), |key| format!("{code}-{key}"))
}

/// Waits until Cloudflare has prepared all these images, which it does at the same time.
async fn prepare(c: &Clients, account: &str, mut waiting: Vec<&str>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let begun = std::time::Instant::now();
    let mut told = false;
    loop {
        let mut pending = Vec::new();
        for reference in waiting {
            let answer = c.api.post(&format!("/accounts/{account}/containers/image-preparations"), &json!({ "image": reference })).await?;
            match answer["status"].as_str() {
                Some("ready") => {}
                Some("pending") => pending.push(reference),
                other => {
                    let why = answer["reason"].as_str().or(other).unwrap_or("no answer");
                    return Err(Error::unavailable(format!("Cloudflare cannot prepare the container image: {why}")));
                }
            }
        }
        if pending.is_empty() {
            return Ok(());
        }
        if begun.elapsed() > PREPARE {
            return Err(Error::unavailable("Cloudflare is still preparing the container image; run `rondine up` again later"));
        }
        waiting = pending;
        if !told {
            log("Cloudflare prepares the container image; the first time this takes some minutes".into());
            told = true;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// The entry of the upload that gives the class its images.
pub(super) fn attach(metadata: &mut Value, n: &Names, images: &[(String, String)]) {
    let images: serde_json::Map<String, Value> = images.iter().map(|(name, reference)| (name.clone(), json!(reference))).collect();
    metadata["containers"] = json!([{ "name": n.jobs(), "class_name": JOB_CLASS, "images": images }]);
}

/// Ties the uploaded class to a container application.
pub(super) async fn ensure_application(c: &Clients, account: &str, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let (name, script) = (n.jobs(), n.script());
    let namespaces = c.api.list(&format!("/accounts/{account}/workers/durable_objects/namespaces")).await?;
    let namespace = namespaces.iter().find(|x| x["script"] == *script && x["class"] == JOB_CLASS).and_then(|x| x["id"].as_str());
    let namespace = namespace.ok_or_else(|| Error::unavailable(format!("Worker `{script}` has no class `{JOB_CLASS}` yet; run `rondine up` again")))?;
    if let Some(a) = application(c, account, &name).await? {
        if a["durable_objects"]["namespace_id"] == namespace {
            return Ok(());
        }
        return Err(Error::conflict(format!("the container application `{name}` belongs to something else; refusing to touch it")));
    }
    let body = json!({
        "name": name,
        "scheduling_policy": "durable_object",
        "durable_objects": { "namespace_id": namespace },
        "observability": { "logs": { "enabled": true } },
    });
    c.api.post(&format!("/accounts/{account}/containers/applications"), &body).await?;
    log(format!("container application {name}"));
    Ok(())
}

/// Deletes the application, and with it every running container.
pub(super) async fn delete_application(c: &Clients, account: &str, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let name = n.jobs();
    if let Some(id) = application(c, account, &name).await?.as_ref().and_then(|a| a["id"].as_str()) {
        c.api.delete(&format!("/accounts/{account}/containers/applications/{id}")).await?;
        log(format!("container application {name}"));
    }
    Ok(())
}

/// Whether an image belongs to one of these deployments; see [`tag`].
fn is_kept(tag: &str, keep: &[&str]) -> bool {
    keep.iter().any(|code| tag.strip_prefix(code).is_some_and(|rest| rest.is_empty() || rest.starts_with('-')))
}

/// Deletes the images except those of the deployments in `keep`. The one before must stay for a while: a
/// container may be about to start from it.
pub(super) async fn delete_images(c: &Clients, account: &str, n: &Names, keep: &[&str]) -> Result<()> {
    let auth = registry_auth(c, account, 15).await?;
    let base = format!("https://{REGISTRY}/v2/{account}/{}", n.jobs());
    let http = reqwest::Client::new();
    let ask = |method: reqwest::Method, url: String| {
        let req = http.request(method, url).header("authorization", &auth).header("accept", rondine_fetch::image::MANIFEST_TYPE);
        async move {
            let failed = |e: reqwest::Error| Error::unavailable(format!("Cloudflare's registry: {e}"));
            let res = req.timeout(Duration::from_secs(30)).send().await.map_err(failed)?;
            match res.status().as_u16() {
                404 => Ok(Value::Null),
                200..=299 => Ok(serde_json::from_slice(&res.bytes().await.map_err(failed)?).unwrap_or(Value::Null)),
                status => Err(Error::unavailable(format!("Cloudflare's registry: status {status}"))),
            }
        }
    };
    let list = ask(reqwest::Method::GET, format!("{base}/tags/list")).await?;
    let old: Vec<&str> = list["tags"].as_array().into_iter().flatten().filter_map(Value::as_str).filter(|t| !is_kept(t, keep)).collect();
    for tag in &old {
        ask(reqwest::Method::DELETE, format!("{base}/manifests/{tag}")).await?;
    }
    if !old.is_empty() {
        // frees the space, which counts towards the account's limit
        ask(reqwest::Method::PUT, format!("https://{REGISTRY}/v2/gc/layers")).await?;
    }
    Ok(())
}

/// After a deployment: removes what it no longer uses.
pub(super) async fn tidy(c: &Clients, account: &str, n: &Names, now: &str, before: Option<&Deployment>, log: &(dyn Fn(String) + Sync)) {
    let keep: Vec<&str> = [now].into_iter().chain(before.map(|d| d.code.as_str())).collect();
    if let Err(e) = delete_images(c, account, n, &keep).await {
        log(format!("attention: old container images were not deleted: {}", e.message()));
    }
}

#[cfg(test)]
mod tests {
    use super::super::spec::sample_target;
    use super::*;

    #[test]
    fn ids_as_in_the_logs() {
        assert_eq!(dashed("0123456789abcdef0123456789abcdef"), "01234567-89ab-cdef-0123-456789abcdef");
        assert_eq!(dashed("01234567-89ab-cdef-0123-456789abcdef"), "01234567-89ab-cdef-0123-456789abcdef");
    }

    #[test]
    fn the_class_gets_its_image() {
        let mut m = json!({ "main_module": "index.js" });
        attach(&mut m, &Names::new(&sample_target()), &[("job".into(), "registry.cloudflare.com/a/b@sha256:c".into())]);
        assert!(is_kept(&tag("ab12", None), &["x", "ab12"]) && is_kept(&tag("ab12", Some("0a1b2")), &["ab12"]) && !is_kept("ab123", &["ab12"]));
        assert_eq!(
            m["containers"],
            json!([{ "name": "orders-prod-edge-jobs", "class_name": "RondineJob", "images": { "job": "registry.cloudflare.com/a/b@sha256:c" } }])
        );
    }
}
