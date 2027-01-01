//! Data of the app that it no longer declares: a table, bucket, queue or secret that was removed from the code.

use super::spec::{Database, ManifestSpec, TargetSpec};
use super::tables::database;
use super::target::{identity, Clients, Target};
use super::{api_err, check_owner, label_value, labels_of, list_all};
use crate::rest::enc;
use rondine::Result;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leftover {
    /// `topic`, `subscription`, `bucket`, `secret` or `collection`.
    pub kind: &'static str,
    pub physical: String,
}

#[derive(Debug, Clone, Default)]
pub struct Leftovers {
    /// By name and labels this app's, in this environment and target. `down --delete-data` deletes them.
    pub ours: Vec<Leftover>,
    /// Looks like the app's, but isn't certain: collections have no labels. Nothing deletes them.
    pub unsure: Vec<Leftover>,
}

impl Leftovers {
    pub(super) fn of(&self, kind: &str) -> Vec<String> {
        self.ours.iter().filter(|l| l.kind == kind).map(|l| l.physical.clone()).collect()
    }

    /// Two targets that only differ in their suffix have the same labels, so the name has to fit too.
    fn add(&mut self, kind: &'static str, physical: &str, labels: &HashMap<String, String>, t: &TargetSpec, fits: impl Fn(&str) -> bool) {
        if check_owner(kind, physical, labels, t).is_err() {
            return; // another app, or not Rondine's
        }
        let list = if labels.get("rondine-resource").is_some_and(|r| fits(r)) { &mut self.ours } else { &mut self.unsure };
        list.push(Leftover { kind, physical: physical.to_owned() });
    }
}

/// What `down --delete-data` deletes beside what the app declares.
pub async fn leftovers(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<Leftovers> {
    let x = identity(c, t).await?;
    find(c, &x, m, true).await
}

/// Nothing if the API is off in the project.
async fn list(c: &Clients, url: &str, key: &str, what: &str) -> Result<Vec<Value>> {
    match list_all(&c.rest, url, key).await {
        Err(e) if e.is_api_disabled() => Ok(Vec::new()),
        r => r.map_err(api_err(what)),
    }
}

/// `strict`: an error if something can't be listed. Only deleting needs the right to do so, `up` doesn't.
pub(super) async fn find(c: &Clients, x: &Target<'_>, m: &ManifestSpec, strict: bool) -> Result<Leftovers> {
    let mut out = Leftovers::default();
    for kind in ["topic", "subscription", "bucket", "secret", "collection"] {
        let found = match kind {
            "topic" | "subscription" => pubsub(c, x, m, kind, &mut out).await,
            "bucket" => buckets(c, x, m, &mut out).await,
            "secret" => secrets(c, x, m, &mut out).await,
            _ => collections(c, x, m, &mut out).await,
        };
        match found {
            Err(e) if strict => return Err(e),
            _ => {}
        }
    }
    Ok(out)
}

/// A subscription has the name of its topic.
async fn pubsub(c: &Clients, x: &Target<'_>, m: &ManifestSpec, kind: &'static str, out: &mut Leftovers) -> Result<()> {
    let root = format!("projects/{}/{kind}s/", x.project);
    let names = |queue: &str| [x.n.topic(queue), x.n.dead_letter_topic(queue)].map(|n| root.clone() + &n);
    let declared: BTreeSet<String> = m.queues.iter().flat_map(|q| names(&q.name)).collect();
    let url = format!("{}/v1/projects/{}/{kind}s", c.apis.pubsub, x.project);
    for v in list(c, &url, if kind == "topic" { "topics" } else { "subscriptions" }, "list Pub/Sub").await? {
        let name = v["name"].as_str().unwrap_or_default();
        if name.starts_with(&format!("{root}{}-", x.n.base)) && !declared.contains(name) {
            out.add(kind, name, &labels_of(&v), x.t, |r| names(r).contains(&name.to_owned()) || names(r.strip_suffix("-dlq").unwrap_or(r)).contains(&name.to_owned()));
        }
    }
    Ok(())
}

async fn buckets(c: &Clients, x: &Target<'_>, m: &ManifestSpec, out: &mut Leftovers) -> Result<()> {
    let declared: BTreeSet<String> = m.buckets.iter().map(|b| x.bucket(&b.name)).collect();
    // long names are cut at their end
    let prefix: String = format!("{}-", x.n.base).chars().take(40).collect();
    let url = format!("{}/storage/v1/b?project={}&prefix={}", c.apis.storage, enc(&x.project), enc(&prefix));
    for v in list(c, &url, "items", "list buckets").await? {
        let name = v["name"].as_str().unwrap_or_default();
        if name.starts_with(&prefix) && !declared.contains(name) {
            out.add("bucket", name, &labels_of(&v), x.t, |r| x.bucket(r) == name);
        }
    }
    Ok(())
}

async fn secrets(c: &Clients, x: &Target<'_>, m: &ManifestSpec, out: &mut Leftovers) -> Result<()> {
    let t = x.t;
    // one that the target takes from somewhere else now may still have its old one here
    let declared: BTreeSet<String> = m.secrets.iter().filter(|s| !t.secret_refs.contains_key(&s.name)).map(|s| x.n.secret(&s.name)).collect();
    // a secret that a target refers to isn't left over
    let referenced: BTreeSet<String> = t.secret_refs.keys().filter_map(|name| Some(x.secret(name).0.rsplit('/').next()?.to_owned())).collect();
    let prefix = format!("{}-", x.n.base);
    let url = format!("{}/v1/projects/{}/secrets", c.apis.secretmanager, x.project);
    for v in list(c, &url, "secrets", "list secrets").await? {
        let id = v["name"].as_str().and_then(|n| n.rsplit('/').next()).unwrap_or_default();
        let Some(name) = id.strip_prefix(&prefix) else { continue };
        if !declared.contains(id) && !referenced.contains(id) {
            // the label is the name in lower case
            out.add("secret", id, &labels_of(&v), t, |r| label_value(name) == r);
        }
    }
    Ok(())
}

async fn collections(c: &Clients, x: &Target<'_>, m: &ManifestSpec, out: &mut Leftovers) -> Result<()> {
    // an own database is deleted as a whole
    if x.t.database == Database::Own || database(c, x).await?.is_none() {
        return Ok(());
    }
    let prefix = format!("{}-", x.n.base);
    let declared: BTreeSet<String> = m.tables.iter().map(|tb| x.n.collection(&tb.name)).collect();
    let url = format!("{}/v1/{}/documents:listCollectionIds", c.apis.firestore, x.database());
    let mut token = String::new();
    loop {
        let page = c.rest.post(&url, &json!({ "pageSize": 300, "pageToken": token })).await.map_err(api_err("list collections"))?;
        for id in page["collectionIds"].as_array().into_iter().flatten().filter_map(Value::as_str) {
            // `--` starts Rondine's own collections, which `down` deletes
            if id.starts_with(&prefix) && !id.starts_with(&format!("{prefix}-")) && !declared.contains(id) {
                out.unsure.push(Leftover { kind: "collection", physical: id.to_owned() });
            }
        }
        token = page["nextPageToken"].as_str().unwrap_or_default().to_owned();
        if token.is_empty() {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::spec::test_target;
    use super::super::target::tests::target;
    use super::super::Labels;
    use super::*;
    use std::sync::Arc;

    fn of(t: &TargetSpec, name: &str, resource: &str) -> Value {
        json!({ "name": name, "labels": Labels::of(t).json(resource) })
    }

    #[tokio::test]
    async fn only_what_is_certainly_ours_is_deleted() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        let other = TargetSpec { app: "other".into(), ..t.clone() };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root = format!("http://{}", listener.local_addr().unwrap());
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        for api in [&mut c.apis.pubsub, &mut c.apis.storage, &mut c.apis.secretmanager, &mut c.apis.firestore] {
            *api = root.clone();
        }
        let topics = json!({ "topics": [
            of(&t, &x.topic("old"), "old"),
            of(&t, &x.dead_letter_topic("old"), "old-dlq"),
            of(&t, &x.topic("audit"), "audit"),
            // the same target with the suffix `b` has the same labels
            of(&t, &x.topic("b-old"), "old"),
            of(&other, &x.topic("theirs"), "theirs"),
        ] });
        let subscriptions = json!({ "subscriptions": [of(&t, &x.dead_letter_subscription("old"), "old-dlq")] });
        let buckets = json!({ "items": [of(&t, &x.bucket("scans"), "scans"), of(&t, &x.bucket("invoices"), "invoices")] });
        let secret = |n: &str| format!("projects/1/secrets/{}", x.n.secret(n));
        let secrets = json!({ "secrets": [of(&t, &secret("OLD_KEY"), "old_key"), of(&t, &secret("STRIPE_KEY"), "stripe_key"), of(&t, &secret("b-OLD_KEY"), "old_key")] });
        let collections = json!({ "collectionIds": ["another", x.n.collection("orders"), x.n.collection("carts"), x.n.outbox()] });
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap_or_default().to_owned();
                let body = match () {
                    _ if line.contains("/topics") => &topics,
                    _ if line.contains("/subscriptions") => &subscriptions,
                    _ if line.contains("/storage/") => &buckets,
                    _ if line.contains("/secrets") => &secrets,
                    _ => &collections,
                }
                .to_string();
                let _ = socket.write_all(format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            }
        });
        let l = find(&c, &x, &super::super::target::tests::manifest(), true).await.unwrap();
        assert_eq!(l.of("topic"), [x.topic("old"), x.dead_letter_topic("old")]);
        assert_eq!(l.of("subscription"), [x.dead_letter_subscription("old")]);
        assert_eq!(l.of("bucket"), [x.bucket("scans")]);
        assert_eq!(l.of("secret"), [x.n.secret("OLD_KEY")]);
        let unsure: Vec<_> = l.unsure.iter().map(|l| l.physical.clone()).collect();
        assert_eq!(unsure, [x.topic("b-old"), x.n.secret("b-OLD_KEY"), x.n.collection("carts")]);
    }
}
