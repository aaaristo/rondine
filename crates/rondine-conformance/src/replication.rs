//! Writes from other regions, and the versions that decide between writes.

use super::fixtures::{seen, Item};
use super::{e2s, ensure, Harness, Outcome, R};
use rondine::prelude::*;
use std::sync::Arc;

pub(super) async fn replication_apply(h: Arc<dyn Harness>) -> R {
    use rondine::entity::{Hlc, IndexKey};
    use rondine::store::ReplicatedWrite;
    let ctx = h.ctx();
    let docs = ctx.platform().docs();
    let t = ctx.table::<Item>();
    let item = Item::new("g", "r1", "green", 4);
    let remote_ms = ctx.now().as_millis() + 60_000;
    let write = |note: &str, millis: i64, deleted: bool| {
        let mut v = item.clone();
        v.note = note.into();
        ReplicatedWrite {
            table: "rn-items".into(),
            pk: "g".into(),
            sk: "r1".into(),
            body: if deleted { None } else { Some(serde_json::to_value(&v).expect("serializes")) },
            meta: Meta {
                etag: format!("remote-{millis}"),
                version: Hlc { millis, counter: 0 },
                origin: "elsewhere".into(),
                updated_at: Timestamp::from_millis(millis),
                deleted,
                trace: None,
            },
            indexes: vec![IndexKey { index: "by_color".into(), pk: "green".into(), sk: 4i64.key_part() }],
            expires_at: None,
        }
    };

    ensure!(docs.apply_replicated(write("remote", remote_ms, false)).await.map_err(e2s)?, "a new replicated write was not applied");
    let got = t.get(&item.key()).await.map_err(e2s)?.ok_or("replicated item not found")?;
    ensure!(got.note == "remote" && got.meta().origin == "elsewhere", "replicated item is {:?} from {}", got.note, got.meta().origin);
    let by_color = t.query(Item::by_color(&"green".to_owned())).await.map_err(e2s)?;
    ensure!(by_color.items.len() == 1, "replicated index entry missing");

    ensure!(!docs.apply_replicated(write("older", remote_ms - 1, false)).await.map_err(e2s)?, "an older replicated write was applied");
    ensure!(t.get(&item.key()).await.map_err(e2s)?.map(|d| d.note.clone()) == Some("remote".into()), "an older write replaced a newer one");

    // writes from other regions do not reach handlers registered for local writes only
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "change", "upsert/g/r1/remote").await.map_err(e2s)?.is_none(), "a local-only handler saw a remote write");

    // the local clock moved past the remote version, so a local write now wins
    let mut local = item.clone();
    local.note = "local".into();
    let meta = t.put(&local).await.map_err(e2s)?;
    ensure!(meta.version > Hlc { millis: remote_ms, counter: 0 }, "local write {:?} is older than the remote version it followed", meta.version);

    ensure!(docs.apply_replicated(write("", remote_ms + 120_000, true)).await.map_err(e2s)?, "a newer replicated delete was not applied");
    ensure!(t.get(&item.key()).await.map_err(e2s)?.is_none(), "item visible after a replicated delete");
    Ok(Outcome::Passed)
}

/// Versions never go backwards: after concurrent writes the stored version is the newest one
/// handed out (and its body is that write's), and a local write after a replicated version from
/// a region whose clock is ahead still gets a newer version. Otherwise last-writer-wins
/// replication would settle differently in different regions.
pub(super) async fn docs_versions_monotonic(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let base = Item::new("g", "v1", "red", 1);
    let writes = (0..20).map(|i| {
        let (t, mut item) = (t.clone(), base.clone());
        item.note = format!("w{i}");
        async move { t.put(&item).await.map(|m| (m, item.note)) }
    });
    let results = futures::future::join_all(writes).await;
    let mut done = Vec::new();
    for r in results {
        done.push(r.map_err(e2s)?);
    }
    let (newest, note) = done.iter().max_by_key(|(m, _)| (m.version, m.origin.clone())).cloned().ok_or("no writes")?;
    let stored = t.get(&base.key()).await.map_err(e2s)?.ok_or("missing after concurrent puts")?;
    ensure!(
        stored.meta().version == newest.version,
        "stored version {:?} is not the newest written {:?}: a write went backwards",
        stored.meta().version,
        newest.version
    );
    ensure!(stored.note == note, "stored body is `{}`, the newest write was `{note}`", stored.note);

    // a replicated version from a region whose clock is ten minutes ahead
    use rondine::entity::Hlc;
    use rondine::store::ReplicatedWrite;
    let mut remote = Item::new("g", "v2", "red", 2);
    remote.note = "remote".into();
    let mut meta = stored.meta().clone();
    meta.version = Hlc { millis: ctx.now().as_millis() + 600_000, counter: 0 };
    meta.origin = "zz-remote".into();
    meta.etag = "remote-etag".into();
    let w = ReplicatedWrite {
        table: Item::TABLE.into(),
        pk: remote.group.clone(),
        sk: remote.id.clone(),
        body: Some(serde_json::to_value(&remote).map_err(|e| e.to_string())?),
        meta: meta.clone(),
        indexes: rondine::entity::Entity::index_keys(&remote),
        expires_at: None,
    };
    ensure!(ctx.platform().docs().apply_replicated(w).await.map_err(e2s)?, "replicated write not applied");
    remote.note = "local".into();
    let local = t.put(&remote).await.map_err(e2s)?;
    ensure!(local.version > meta.version, "a local write after a newer replicated version got {:?} <= {:?}", local.version, meta.version);
    let read = t.get(&remote.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(read.note == "local" && read.meta().version == local.version, "the local write did not win: {:?}", *read);
    Ok(Outcome::Passed)
}
