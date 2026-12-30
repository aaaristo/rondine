//! The change feed, and the trace it carries.

use super::fixtures::{seen, Item};
use super::{e2s, ensure, Harness, Outcome, R};
use rondine::prelude::*;
use std::sync::Arc;

pub(super) async fn change_feed(h: Arc<dyn Harness>) -> R {
    // contract: the latest version of every changed document arrives (deletes included);
    // intermediate versions may be skipped
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let mut a = Item::new("g", "a", "red", 1);
    a.note = "v1".into();
    t.insert(&a).await.map_err(e2s)?;
    a.note = "v2".into();
    t.put(&a).await.map_err(e2s)?;
    let mut b = Item::new("g", "b", "red", 1);
    b.note = "only".into();
    t.insert(&b).await.map_err(e2s)?;
    let c = Item::new("g", "c", "red", 1);
    t.insert(&c).await.map_err(e2s)?;
    t.delete(&c.key()).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    for id in ["upsert/g/a/v2", "upsert/g/b/only", "delete/g/c"] {
        ensure!(seen(&ctx, "change", id).await.map_err(e2s)?.is_some(), "change `{id}` was not delivered");
    }
    // a change made in a later batch is delivered too
    a.note = "v3".into();
    t.put(&a).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "change", "upsert/g/a/v3").await.map_err(e2s)?.is_some(), "a later change was not delivered");
    Ok(Outcome::Passed)
}

pub(super) async fn change_trace(h: Arc<dyn Harness>) -> R {
    // a change handler continues the trace of the write, however the write was made
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let (put, patched, deleted) = (Item::new("g", "put", "red", 1), Item::new("g", "patched", "red", 1), Item::new("g", "deleted", "red", 1));
    t.batch(Item::partition(&"g".to_owned())).insert(&put).insert(&patched).insert(&deleted).commit().await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    let trace = ctx.trace().id();
    let count = |id: &'static str| {
        let (ctx, trace) = (ctx.clone(), trace.clone());
        async move { seen(&ctx, "change-trace", &format!("g/{id}/{trace}")).await.map(|n| n.unwrap_or(0)).map_err(e2s) }
    };
    for id in ["put", "patched", "deleted"] {
        ensure!(count(id).await? > 0, "the change of `{id}` in a batch lost its trace");
    }
    let before = (count("put").await?, count("patched").await?, count("deleted").await?);
    t.put(&put).await.map_err(e2s)?;
    t.patch(&patched.key()).set(field!(Item::note), &"new".to_owned()).await.map_err(e2s)?;
    t.delete(&deleted.key()).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    ensure!(count("put").await? > before.0, "a put lost its trace");
    ensure!(count("patched").await? > before.1, "a patch lost its trace");
    ensure!(count("deleted").await? > before.2, "a delete lost its trace");
    Ok(Outcome::Passed)
}
