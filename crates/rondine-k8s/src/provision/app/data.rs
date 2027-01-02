//! The app's database and its buckets.

use super::objects::{in_cluster, Names, Objects};
use super::{print, step, text, Change, Clients, Live, Log, ManifestSpec, Step, TargetSpec};
use crate::platform::own;
use crate::provision::api::{Forward, Ref};
use crate::provision::{files, postgres, Result, FILES_SECRET, NAMESPACE};
use rondine_s3::{buckets, S3BlobStore, Storage};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Creates the user and its database, or changes them.
pub(super) async fn database(c: &Clients, all: &[Value], log: Log<'_>) -> Result<()> {
    for o in all {
        c.api.apply(o).await?;
        let r = Ref::of(o);
        if r.kind == "Secret" {
            continue;
        }
        // one after the other: for a database without its owner, the operator would only look again after half a minute
        c.api.wait(&format!("{} {}", r.kind, r.name), 300, print, || async {
            let live = c.api.get(&r).await?.unwrap_or_default();
            let (status, generation) = (&live["status"], &live["metadata"]["generation"]);
            let done = status["applied"] == true && status["observedGeneration"] == *generation;
            Ok((!done).then(|| status["message"].as_str().unwrap_or("not there yet").to_owned()))
        })
        .await?;
    }
    log("database".into());
    Ok(())
}

/// Asks the app's database, and returns a line for each row, with `|` between the values.
pub(super) async fn sql(c: &Clients, cluster: &Ref, database: &str, sql: &str) -> Result<String> {
    let cluster = c.api.get(cluster).await?.unwrap_or_default();
    let primary = cluster["status"]["currentPrimary"].as_str().ok_or("PostgreSQL has no primary now")?;
    c.api.exec(NAMESPACE, primary, &format!("psql -U postgres -d '{database}' -At -F '|' -c \"{sql}\"")).await
}

/// The PostgreSQL in the cluster that has the app's documents, if it is one of Rondine's.
pub(super) fn postgres_of(n: &Names, live: &Live) -> Option<Ref> {
    match live.postgres() {
        Some("dedicated") => Some(postgres::named(&n.postgres().0)),
        Some("shared") => Some(postgres::cluster()),
        _ => None,
    }
}

/// What the app's secret says about a storage for it alone.
pub(super) fn own_storage(own: &BTreeMap<String, String>) -> Option<BTreeMap<String, String>> {
    let all: BTreeMap<String, String> = own.iter().filter_map(|(k, v)| Some((k.strip_prefix("storage-")?.to_owned(), v.clone()))).collect();
    (!all.is_empty()).then_some(all)
}

/// The storage with Rondine's own key, from this computer.
struct Access {
    storage: Storage,
    _way: Option<Forward>,
}

/// `own`: the storage of the app alone.
async fn access(c: &Clients, own: Option<BTreeMap<String, String>>) -> Result<Option<(Access, bool)>> {
    let secret = match own {
        Some(s) => Some(s),
        None => c.secret(NAMESPACE, FILES_SECRET).await?,
    };
    let Some(secret) = secret else { return Ok(None) };
    let of = |k: &str| secret.get(k).cloned().unwrap_or_default();
    let inside = in_cluster(&secret);
    let (endpoint, way) = if inside {
        let pods = c.api.list("v1", "Pod", Some(NAMESPACE), &format!("app={}", FILES_SECRET)).await?;
        let pod = pods.iter().find(|p| files::ready(p)).and_then(|p| p["metadata"]["name"].as_str()).ok_or("no pod of the storage for files is ready")?;
        let way = c.api.forward(NAMESPACE, pod, files::PORT).await?;
        (format!("http://{}", way.address), Some(way))
    } else {
        (of("endpoint"), None)
    };
    Ok(Some((Access { storage: Storage::new(endpoint, of("region"), of("access-key"), of("secret-key")), _way: way }, inside)))
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, w: &Objects, live: &Live) -> Result<Vec<Step>> {
    let mut steps = Vec::new();
    let all = live.buckets();
    let orphans: Vec<Step> = all.iter().filter(|(logical, _)| !m.buckets.iter().any(|b| b.name == **logical)).map(|(logical, physical)| step("bucket", logical, physical, Change::Orphan)).collect();
    if w.buckets.is_empty() {
        return Ok(orphans);
    }
    let (access, inside) = access(c, own_storage(&w.own)).await?.ok_or("the cluster has no storage for files")?;
    let client = access.storage.client();
    let origins = buckets::wanted_cors(&t.allowed_origins).map_err(text)?;
    for (logical, physical) in &w.buckets {
        let change = if !buckets::exists(&client, physical).await.map_err(text)? {
            Change::Create
        } else if buckets::cors(&client, physical).await.map_err(text)? != origins {
            Change::Update("allowed origins".into())
        } else {
            Change::Keep
        };
        steps.push(step("bucket", logical, physical, change));
    }
    steps.extend(orphans);
    if !inside && t.options.storage.is_none() {
        steps.push(step("bucket", "access", "", Change::Attention("all apps of the cluster share one key to this storage, so the code of each can reach the files of the others".into())));
    }
    Ok(steps)
}

/// Creates the buckets and the app's own user for them, and uploads the static files.
pub(super) async fn buckets(c: &Clients, t: &TargetSpec, m: &ManifestSpec, w: &Objects, log: Log<'_>) -> Result<()> {
    if w.buckets.is_empty() {
        return Ok(());
    }
    let (access, inside) = access(c, own_storage(&w.own)).await?.ok_or("the cluster has no storage for files")?;
    let client = access.storage.client();
    for (logical, physical) in &w.buckets {
        if !buckets::claim(&client, physical).await.map_err(text)? {
            return Err(format!("somebody else at this storage has a bucket `{physical}`"));
        }
        buckets::ensure_cors(&client, physical, &t.allowed_origins).await.map_err(text)?;
        buckets::ensure_uploads_expire(&client, physical, false).await.map_err(text)?;
        log(format!("bucket {logical}"));
    }
    if inside {
        let user = Names::new(t).base;
        user_of(c, &user, w).await?;
        log("the app's own key to them".into());
    }
    if let Some(a) = t.assets.as_ref().filter(|_| m.buckets.iter().any(|b| b.name == rondine::assets::BUCKET)) {
        let names: HashMap<String, String> = w.buckets.clone().into_iter().collect();
        let new = a.publish(&S3BlobStore::new(client, Arc::new(names))).await.map_err(text)?;
        log(format!("static files ({} files, {new} new)", a.index.len()));
    }
    Ok(())
}

async fn has_user(c: &Clients, user: &str) -> Result<bool> {
    Ok(files::shell(&c.api, "s3.user.list").await?.contains(&format!("\"name\":\"{user}\"")))
}

/// A user of the storage in the cluster who can reach these buckets and nothing else.
async fn user_of(c: &Clients, user: &str, w: &Objects) -> Result<()> {
    let places: Vec<String> = w.buckets.values().flat_map(|b| [format!("arn:aws:s3:::{b}"), format!("arn:aws:s3:::{b}/*")]).collect();
    let policy = json!({ "Version": "2012-10-17", "Statement": [{ "Effect": "Allow", "Action": ["s3:*"], "Resource": places }] });
    let (access, secret) = (&w.own[own::FILES_ACCESS_KEY], &w.own[own::FILES_SECRET_KEY]);
    let there = has_user(c, user).await?;
    let make = if there { String::new() } else { format!("s3.user.create -name {user} -access_key {access} -secret_key {secret}\n") };
    files::shell_with(&c.api, &policy.to_string(), &format!("s3.policy -put -name={user} -file={{file}}\n{make}s3.policy.attach -policy {user} -user {user}")).await.map(drop)
}

/// Deletes the database with its user, every bucket that the app ever had, and the app's user of the storage.
pub(super) async fn delete(c: &Clients, n: &Names, live: &Live, log: Log<'_>) -> Result<()> {
    let all: BTreeMap<String, String> = live.buckets();
    if !all.is_empty() {
        let (access, inside) = access(c, live.storage()).await?.ok_or("the app has files, but the cluster doesn't say where its storage is")?;
        let client = access.storage.client();
        for physical in all.values() {
            if buckets::exists(&client, physical).await.map_err(text)? {
                buckets::delete(&client, physical).await.map_err(text)?;
                log(format!("bucket {physical}"));
            }
        }
        if inside && has_user(c, &n.base).await? {
            files::shell(&c.api, &format!("s3.policy.detach -policy {0} -user {0}\ns3.user.delete -name {0}\ns3.policy -delete -name={0}", n.base)).await?;
        }
    }
    let cluster = postgres_of(n, live);
    if live.postgres().is_some() && cluster.is_none() {
        log("its documents stay in the database that Rondine didn't create".into());
    }
    if live.postgres() == Some("dedicated") {
        let (name, pool) = n.postgres();
        // first PgBouncer, whose connections would keep the database
        let all = [("postgresql.cnpg.io/v1", "Pooler", &pool), ("postgresql.cnpg.io/v1", "Database", &n.base), ("postgresql.cnpg.io/v1", "DatabaseRole", &n.base), ("policy/v1", "PodDisruptionBudget", &format!("{pool}-pdb")), ("postgresql.cnpg.io/v1", "Cluster", &name)];
        for (api, kind, name) in all {
            let r = Ref::new(api, kind, Some(NAMESPACE), name);
            c.api.delete(&r).await?;
            c.api.wait(&format!("the end of {kind} {name}"), 300, print, || async { Ok(c.api.get(&r).await?.map(|_| "still there".to_owned())) }).await?;
        }
        let disks = format!("cnpg.io/cluster={name}");
        c.api.wait("the end of its disks", 300, print, || async { Ok((!c.api.list("v1", "PersistentVolumeClaim", Some(NAMESPACE), &disks).await?.is_empty()).then(|| "still there".to_owned())) }).await?;
        log(format!("PostgreSQL {name}"));
    }
    // the database before its owner
    for kind in ["Database", "DatabaseRole"] {
        let r = Ref::new("postgresql.cnpg.io/v1", kind, Some(NAMESPACE), &n.base);
        if c.api.get(&r).await?.is_none() {
            continue;
        }
        if kind == "Database" {
            // PgBouncer keeps some that nobody uses any more, and PostgreSQL deletes no database that has one
            sql(c, &postgres::cluster(), "postgres", &format!("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{}'", n.base)).await?;
        }
        c.api.delete(&r).await?;
        c.api.wait(&format!("the end of {kind} {}", r.name), 300, print, || async {
            Ok(c.api.get(&r).await?.map(|o| o["status"]["message"].as_str().unwrap_or("still there").to_owned()))
        })
        .await?;
        log(format!("{kind} {}", n.base));
    }
    c.api.delete(&Ref::new("v1", "Secret", Some(NAMESPACE), &n.base)).await
}
