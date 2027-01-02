//! Documents: reads, writes, conditions, queries, batches, patches, expiry and limits.

use super::fixtures::{seen, Bank, Item};
use super::{e2s, ensure, kind, Harness, Outcome, R};
use rondine::prelude::*;
use rondine::ErrorKind;
use std::sync::Arc;

pub(super) async fn docs_crud(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let a = Item::new("g", "a", "red", 1);
    t.insert(&a).await.map_err(e2s)?;
    let got = t.get(&a.key()).await.map_err(e2s)?.ok_or("inserted item not found")?;
    ensure!(*got == a, "read back {:?}, wrote {:?}", *got, a);
    kind(t.insert(&a).await, ErrorKind::Conflict)?;
    let mut b = a.clone();
    b.note = "changed".into();
    t.put(&b).await.map_err(e2s)?;
    ensure!(t.get(&a.key()).await.map_err(e2s)?.map(Doc::into_inner) == Some(b), "put did not replace the item");
    t.delete(&a.key()).await.map_err(e2s)?;
    ensure!(t.get(&a.key()).await.map_err(e2s)?.is_none(), "deleted item is still visible");
    t.delete(&a.key()).await.map_err(e2s)?; // idempotent
    t.insert(&a).await.map_err(e2s)?; // insert after delete works
    Ok(Outcome::Passed)
}

pub(super) async fn docs_conditional_writes(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let a = Item::new("g", "a", "red", 1);
    t.insert(&a).await.map_err(e2s)?;
    let mut first = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    let stale = first.clone();
    first.note = "v2".into();
    let meta = t.replace(&first).await.map_err(e2s)?;
    ensure!(meta.etag != stale.meta().etag, "etag did not change on write");
    kind(t.replace(&stale).await, ErrorKind::PreconditionFailed)?;
    Ok(Outcome::Passed)
}

pub(super) async fn docs_update(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let a = Item::new("g", "a", "red", 1);
    t.insert(&a).await.map_err(e2s)?;
    let d = t.update(&a.key(), |i| i.rank = 7).await.map_err(e2s)?;
    ensure!(d.rank == 7, "update result has rank {}", d.rank);
    ensure!(t.get(&a.key()).await.map_err(e2s)?.map(|d| d.rank) == Some(7), "update not stored");
    kind(t.update(&Item::key(&"g".into(), &"missing".into()), |_| ()).await, ErrorKind::NotFound)?;
    kind(t.update(&a.key(), |i| i.id = "other".into()).await, ErrorKind::Invalid)?;
    kind(t.update(&a.key(), |_| Err::<(), _>(Error::conflict("domain rule"))).await, ErrorKind::Conflict)?;
    Ok(Outcome::Passed)
}

pub(super) async fn docs_query_partition(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    for id in ["a", "b", "c", "d", "e", "x1", "x2"] {
        t.insert(&Item::new("g", id, "red", 1)).await.map_err(e2s)?;
    }
    t.insert(&Item::new("other", "a", "red", 1)).await.map_err(e2s)?;
    let ids = |p: &Page<Doc<Item>>| p.items.iter().map(|d| d.id.clone()).collect::<Vec<_>>();
    let g = || Item::partition(&"g".to_owned());

    let p1 = t.query(g()).limit(3).await.map_err(e2s)?;
    ensure!(ids(&p1) == ["a", "b", "c"], "first page was {:?}", ids(&p1));
    ensure!(p1.cursor.is_some(), "first page has no cursor");
    let p2 = t.query(g()).limit(3).cursor(p1.cursor).await.map_err(e2s)?;
    ensure!(ids(&p2) == ["d", "e", "x1"], "second page was {:?}", ids(&p2));
    let p3 = t.query(g()).limit(3).cursor(p2.cursor).await.map_err(e2s)?;
    ensure!(ids(&p3) == ["x2"] && p3.cursor.is_none(), "last page was {:?} cursor {:?}", ids(&p3), p3.cursor);

    let desc = t.query(g()).desc().limit(2).await.map_err(e2s)?;
    ensure!(ids(&desc) == ["x2", "x1"], "descending page was {:?}", ids(&desc));
    let gt = t.query(g()).sort_key(SortKey::gt("d")).await.map_err(e2s)?;
    ensure!(ids(&gt) == ["e", "x1", "x2"], "gt(d) gave {:?}", ids(&gt));
    let between = t.query(g()).sort_key(SortKey::between("b", "d")).await.map_err(e2s)?;
    ensure!(ids(&between) == ["b", "c", "d"], "between(b, d) gave {:?}", ids(&between));
    let prefix = t.query(g()).sort_key(SortKey::begins_with("x")).await.map_err(e2s)?;
    ensure!(ids(&prefix) == ["x1", "x2"], "begins_with(x) gave {:?}", ids(&prefix));

    let all: Vec<_> = t.query(g()).limit(2).stream().try_collect().await.map_err(e2s)?;
    ensure!(all.len() == 7, "stream returned {} items, expected 7", all.len());
    Ok(Outcome::Passed)
}

pub(super) async fn docs_query_index(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    t.insert(&Item::new("g1", "a", "red", 30)).await.map_err(e2s)?;
    t.insert(&Item::new("g2", "b", "red", -5)).await.map_err(e2s)?;
    t.insert(&Item::new("g1", "c", "blue", 10)).await.map_err(e2s)?;
    t.insert(&Item::new("g3", "d", "red", 10)).await.map_err(e2s)?;
    let red = || Item::by_color(&"red".to_owned());
    let ranks = |p: &Page<Doc<Item>>| p.items.iter().map(|d| d.rank).collect::<Vec<_>>();

    let all = t.query(red()).await.map_err(e2s)?;
    ensure!(ranks(&all) == [-5, 10, 30], "index order by rank was {:?}", ranks(&all));
    let p1 = t.query(red()).limit(2).await.map_err(e2s)?;
    let p2 = t.query(red()).limit(2).cursor(p1.cursor.clone()).await.map_err(e2s)?;
    ensure!(ranks(&p1) == [-5, 10] && ranks(&p2) == [30], "index pages were {:?} / {:?}", ranks(&p1), ranks(&p2));
    let ge = t.query(red()).sort_key(SortKey::ge(&10i64)).await.map_err(e2s)?;
    ensure!(ranks(&ge) == [10, 30], "index ge(10) gave {:?}", ranks(&ge));

    t.update(&Item::key(&"g1".into(), &"a".into()), |i| i.color = "blue".into()).await.map_err(e2s)?;
    t.delete(&Item::key(&"g2".into(), &"b".into())).await.map_err(e2s)?;
    let after = t.query(red()).await.map_err(e2s)?;
    ensure!(ranks(&after) == [10], "index after update and delete was {:?}", ranks(&after));
    Ok(Outcome::Passed)
}

pub(super) async fn docs_batch(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let g = "g".to_owned();
    t.insert(&Item::new("g", "old", "red", 1)).await.map_err(e2s)?;
    t.batch(Item::partition(&g))
        .put(&Item::new("g", "a", "red", 1))
        .put(&Item::new("g", "b", "red", 2))
        .delete(&Item::key(&g, &"old".into()))
        .commit()
        .await
        .map_err(e2s)?;
    let ids: Vec<String> = t.query(Item::partition(&g)).await.map_err(e2s)?.items.into_iter().map(|d| d.into_inner().id).collect();
    ensure!(ids == ["a", "b"], "after batch the partition holds {ids:?}");

    // atomic: the failing insert rolls back the put before it
    let r = t
        .batch(Item::partition(&g))
        .put(&Item::new("g", "c", "red", 3))
        .insert(&Item::new("g", "a", "red", 1))
        .commit()
        .await;
    kind(r, ErrorKind::Conflict)?;
    ensure!(t.get(&Item::key(&g, &"c".into())).await.map_err(e2s)?.is_none(), "a failed batch was partly applied");

    kind(t.batch(Item::partition(&g)).put(&Item::new("other", "x", "red", 1)).commit().await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}

/// As many operations and bytes as a batch can have, and one more.
pub(super) async fn docs_batch_limits(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let many = |g: &str, n: usize| {
        let g = g.to_owned();
        (0..n as i64).fold(t.batch(Item::partition(&g)), |b, i| b.put(&Item::new(&g, &format!("{i:03}"), &g, i)))
    };
    let max = rondine::limits::MAX_BATCH_OPS;
    kind(many("bl-more", max + 1).commit().await, ErrorKind::LimitExceeded)?;
    let metas = many("bl-many", max).commit().await.map_err(e2s)?;
    ensure!(metas.len() == max, "{} versions for {max} operations", metas.len());
    let stored = t.query(Item::partition(&"bl-many".into())).limit(max + 1).await.map_err(e2s)?.items.len();
    ensure!(stored == max, "{stored} of {max} documents were stored");
    // the index has them all when the batch is done, as after a single write
    let indexed = t.query(Item::by_color(&"bl-many".into())).limit(max + 1).await.map_err(e2s)?.items.len();
    ensure!(indexed == max, "the index has {indexed} of {max} documents");

    let g = "bl-big".to_owned();
    let big = |id: usize| Item { note: "x".repeat(395_000), ..Item::new(&g, &format!("{id}"), "bl-big", 1) };
    let bigs = |ids: std::ops::Range<usize>| ids.fold(t.batch(Item::partition(&g)), |b, i| b.put(&big(i)));
    kind(bigs(0..6).commit().await, ErrorKind::LimitExceeded)?;
    ensure!(t.query(Item::partition(&g)).await.map_err(e2s)?.items.is_empty(), "a batch that is too large was partly applied");
    bigs(0..5).commit().await.map_err(e2s)?;
    t.put(&big(5)).await.map_err(e2s)?;
    // small patches, but each document is written as a whole
    let patches = |n: usize| (0..n).fold(t.batch(Item::partition(&g)), |b, i| b.patch(&big(i).key(), |p| p.add(rondine::field!(Item::count), 1)));
    kind(patches(6).commit().await, ErrorKind::LimitExceeded)?;
    patches(5).commit().await.map_err(e2s)?;
    let counts: Vec<i64> = t.query(Item::partition(&g)).await.map_err(e2s)?.items.iter().map(|d| d.count).collect();
    ensure!(counts == [1, 1, 1, 1, 1, 0], "after the patches: {counts:?}");
    Ok(Outcome::Passed)
}

pub(super) async fn docs_batch_patch(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let g = "g".to_owned();
    let batch = || t.batch(Item::partition(&g));
    let (a, b) = (Item::new("g", "bp-a", "red", 1), Item::new("g", "bp-b", "red", 2));
    batch().insert(&a).insert(&b).commit().await.map_err(e2s)?;
    let read = t.get(&b.key()).await.map_err(e2s)?.ok_or("missing")?;

    // a patch, a patch of a new document, an insert and a delete of an unchanged document
    let new = Item::new("g", "bp-new", "red", 7);
    let metas = batch()
        .patch(&a.key(), |p| p.when(rondine::field!(Item::count).lt(&5)).add(rondine::field!(Item::count), 2).set(rondine::field!(Item::note), &"patched".to_owned()))
        .patch(&new.key(), |p| p.or_insert(&new).add(rondine::field!(Item::count), 3))
        .insert(&Item::new("g", "bp-c", "red", 3))
        .delete_unchanged(&read)
        .commit()
        .await
        .map_err(e2s)?;
    let now = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing after a patch in a batch")?;
    ensure!(now.count == 2 && now.note == "patched" && now.color == "red", "after the batch: {:?}", *now);
    ensure!(metas.len() == 4 && now.meta().etag == metas[0].etag, "the batch returned other versions: {metas:?}, stored {:?}", now.meta());
    ensure!(t.get(&new.key()).await.map_err(e2s)?.is_some_and(|d| d.count == 3), "or_insert in a batch");
    ensure!(t.get(&b.key()).await.map_err(e2s)?.is_none(), "delete_unchanged left the document");
    let red = t.query(Item::by_color(&"red".to_owned())).await.map_err(e2s)?;
    ensure!(red.items.iter().any(|d| d.id == "bp-a" && d.count == 2) && red.items.iter().any(|d| d.id == "bp-new"), "index after patches in a batch: {:?}", red.items);
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "change", "upsert/g/bp-a/patched").await.map_err(e2s)?.is_some(), "a patch in a batch did not reach the change feed");

    // each reason to fail, and nothing of the batch happens
    let c = Item::new("g", "bp-c", "red", 3);
    let old = t.get(&c.key()).await.map_err(e2s)?.ok_or("missing")?;
    t.patch(&c.key()).add(rondine::field!(Item::count), 1).await.map_err(e2s)?;
    let first = || batch().patch(&a.key(), |p| p.add(rondine::field!(Item::count), 100));
    kind(first().patch(&c.key(), |p| p.when(rondine::field!(Item::count).gt(&50)).add(rondine::field!(Item::count), 1)).commit().await, ErrorKind::PreconditionFailed)?;
    kind(first().patch(&b.key(), |p| p.add(rondine::field!(Item::count), 1)).commit().await, ErrorKind::NotFound)?;
    kind(first().delete_unchanged(&old).commit().await, ErrorKind::PreconditionFailed)?;
    kind(first().insert(&c).commit().await, ErrorKind::Conflict)?;
    kind(first().patch(&c.key(), |p| p).commit().await, ErrorKind::Invalid)?;
    kind(first().put(&a).commit().await, ErrorKind::Invalid)?; // the same document twice
    kind(t.delete_unchanged(&old).await, ErrorKind::PreconditionFailed)?;
    let now = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(now.count == 2, "a failed batch was partly applied: {:?}", *now);
    Ok(Outcome::Passed)
}

/// Transfers between two accounts at the same time: nothing is lost, and no account goes below zero.
pub(super) async fn docs_transfers(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let g = "transfers".to_owned();
    let (a, b) = (Item::new("transfers", "a", "red", 1), Item::new("transfers", "b", "red", 1));
    let field = || rondine::field!(Item::count);
    t.batch(Item::partition(&g)).insert(&a).insert(&b).commit().await.map_err(e2s)?;
    t.patch(&a.key()).set(field(), &10).await.map_err(e2s)?;
    t.patch(&b.key()).set(field(), &10).await.map_err(e2s)?;
    let transfer = |i: usize| {
        let (from, to) = if i % 4 == 0 { (b.key(), a.key()) } else { (a.key(), b.key()) };
        let batch = t.batch(Item::partition(&g)).patch(&from, |p| p.when(field().ge(&3)).add(field(), -3)).patch(&to, |p| p.add(field(), 3));
        async move { batch.commit().await }
    };
    let done = futures::future::join_all((0..16).map(transfer)).await;
    let mut moved = 0;
    for (i, r) in done.iter().enumerate() {
        match r {
            Ok(_) => moved += if i % 4 == 0 { 3 } else { -3 },
            Err(e) if e.kind() == ErrorKind::PreconditionFailed => {}
            Err(e) => return Err(format!("a transfer failed: {e}")),
        }
    }
    let count = |d: Option<rondine::entity::Doc<Item>>| d.map_or(-1, |d| d.count);
    let (a, b) = (count(t.get(&a.key()).await.map_err(e2s)?), count(t.get(&b.key()).await.map_err(e2s)?));
    ensure!(a >= 0 && b >= 0 && a + b == 20 && a == 10 + moved, "after the transfers: {a} and {b}, {moved} moved");
    Ok(Outcome::Passed)
}

/// Accounts, transfers and a counter share a table: one batch changes them together.
pub(super) async fn docs_kinds(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Bank>();
    let bank = "b1".to_owned();
    let account = |id: u32, balance| Bank::Account { bank: "b1".into(), id, owner: "ada".into(), balance };
    let start = t.batch(Bank::partition(&bank)).insert(&Bank::Info { bank: bank.clone(), transfers: 0 }).insert(&account(1, 100)).insert(&account(2, 0));
    start.commit().await.map_err(e2s)?;
    let transfer = |id: u32, amount: i64| {
        t.batch(Bank::partition(&bank))
            .patch(&Bank::account_key(&bank, &1), |p| p.when(rondine::field!(Bank::Account.balance).ge(&amount)).add(rondine::field!(Bank::Account.balance), -amount))
            .patch(&Bank::account_key(&bank, &2), |p| p.add(rondine::field!(Bank::Account.balance), amount))
            .patch(&Bank::info_key(&bank), |p| p.add(rondine::field!(Bank::Info.transfers), 1))
            .insert(&Bank::BankTransfer { bank: bank.clone(), id, from: 1, to: 2, amount })
            .commit()
    };
    transfer(1, 70).await.map_err(e2s)?;
    kind(transfer(2, 70).await, ErrorKind::PreconditionFailed)?;
    // the same number in two kinds, and every kind comes back as what it is
    let all = t.query(Bank::partition(&bank)).await.map_err(e2s)?;
    let all: Vec<Bank> = all.items.into_iter().map(|d| d.into_inner()).collect();
    let made = Bank::BankTransfer { bank: bank.clone(), id: 1, from: 1, to: 2, amount: 70 };
    ensure!(all == [account(1, 30), account(2, 70), made.clone(), Bank::Info { bank: bank.clone(), transfers: 1 }], "the partition: {all:?}");
    let only = t.query(Bank::partition(&bank)).sort_key(Bank::bank_transfer_keys()).await.map_err(e2s)?;
    ensure!(only.items.len() == 1 && *only.items[0] == made, "only transfers: {:?}", only.items);
    let owned = t.query(Bank::by_owner(&"ada".to_owned())).await.map_err(e2s)?;
    ensure!(owned.items.len() == 2, "the index has only accounts: {:?}", owned.items);
    kind(t.patch(&Bank::info_key(&bank)).add(rondine::field!(Bank::Account.balance), 1).await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}

pub(super) async fn docs_ttl(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let mut expired = Item::new("g", "expired", "red", 1);
    expired.expires_at = Some(ctx.now() - 1.seconds());
    t.put(&expired).await.map_err(e2s)?;
    ensure!(t.get(&expired.key()).await.map_err(e2s)?.is_none(), "an expired item is visible");
    let n = t.query(Item::partition(&"g".to_owned())).await.map_err(e2s)?.items.len();
    ensure!(n == 0, "a query returned {n} expired item(s)");

    let mut later = Item::new("g", "later", "red", 1);
    later.expires_at = Some(ctx.now() + 60.seconds());
    t.put(&later).await.map_err(e2s)?;
    ensure!(t.get(&later.key()).await.map_err(e2s)?.is_some(), "an item that expires later is not visible");
    if !h.advance(61.seconds()) {
        return Ok(Outcome::Skipped("adapter cannot move time"));
    }
    ensure!(t.get(&later.key()).await.map_err(e2s)?.is_none(), "item still visible after its TTL");
    Ok(Outcome::Passed)
}

pub(super) async fn docs_limits(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let mut big = Item::new("g", "big", "red", 1);
    big.note = "x".repeat(rondine::limits::MAX_DOC_BYTES);
    kind(t.put(&big).await, ErrorKind::LimitExceeded)?;
    kind(t.put(&Item::new("g", "bad\u{1}key", "red", 1)).await, ErrorKind::Invalid)?;
    kind(t.put(&Item::new("", "a", "red", 1)).await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}

/// Server-side updates: conditions, set, add, or_insert, and the change feed.
pub(super) async fn docs_patch(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let t = ctx.table::<Item>();
    let a = Item::new("g", "p1", "red", 1);
    kind(t.patch(&a.key()).add(rondine::field!(Item::count), 1).await, ErrorKind::NotFound)?;
    t.insert(&a).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    let before = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;

    let patched = t
        .patch(&a.key())
        .when(rondine::field!(Item::color).eq(&"red".to_owned()))
        .when(rondine::field!(Item::count).eq(&0))
        .set(rondine::field!(Item::note), &"patched".to_owned())
        .add(rondine::field!(Item::count), 5)
        .await
        .map_err(e2s)?;
    ensure!(patched.note == "patched" && patched.count == 5, "patch returned {:?}", *patched);
    ensure!(patched.meta().etag != before.meta().etag, "a patch must produce a new etag");
    ensure!(patched.meta().version > before.meta().version, "a patch must produce a newer version");
    let read = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing after patch")?;
    ensure!(read.note == "patched" && read.count == 5 && read.color == "red", "read back {:?}", *read);

    // a failed condition changes nothing
    let failed = t.patch(&a.key()).when(rondine::field!(Item::count).gt(&100)).add(rondine::field!(Item::count), 1).await;
    kind(failed, ErrorKind::PreconditionFailed)?;
    kind(t.patch(&a.key()).when(rondine::field!(Item::note).missing()).add(rondine::field!(Item::count), 1).await, ErrorKind::PreconditionFailed)?;
    let read = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(read.count == 5, "a failed patch changed the document: {:?}", *read);

    // negative adds, and the index entry still points at the document
    t.patch(&a.key()).add(rondine::field!(Item::count), -7).await.map_err(e2s)?;
    let page = t.query(Item::by_color(&"red".to_owned())).await.map_err(e2s)?;
    ensure!(page.items.iter().any(|d| d.id == "p1" && d.count == -2), "index query after patches: {:?}", page.items);

    // or_insert creates the document first
    let b = Item::new("g", "p2", "blue", 2);
    let created = t.patch(&b.key()).or_insert(&b).add(rondine::field!(Item::count), 3).await.map_err(e2s)?;
    ensure!(created.count == 3 && created.color == "blue", "or_insert gave {:?}", *created);

    // patches reach the change feed like any write
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "change", "upsert/g/p1/patched").await.map_err(e2s)?.is_some(), "a patch did not reach the change feed");

    // limits
    let mut too_many = t.patch(&a.key());
    for _ in 0..=rondine::limits::MAX_PATCH_OPS {
        too_many = too_many.add(rondine::field!(Item::count), 1);
    }
    kind(too_many.await, ErrorKind::LimitExceeded)?;
    Ok(Outcome::Passed)
}

/// Concurrent adds to one counter never lose an update.
pub(super) async fn docs_patch_concurrent(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let a = Item::new("g", "counter", "red", 1);
    t.insert(&a).await.map_err(e2s)?;
    let adds = (0..50).map(|_| {
        let t = t.clone();
        let key = a.key();
        async move { t.patch(&key).add(rondine::field!(Item::count), 1).await }
    });
    let results = futures::future::join_all(adds).await;
    let failed: Vec<String> = results.into_iter().filter_map(|r| r.err().map(|e| e.to_string())).collect();
    ensure!(failed.is_empty(), "{} of 50 concurrent adds failed, first: {}", failed.len(), failed[0]);
    let read = t.get(&a.key()).await.map_err(e2s)?.ok_or("missing")?;
    ensure!(read.count == 50, "50 concurrent adds gave {}", read.count);
    Ok(Outcome::Passed)
}

/// Several documents by key, in order, without tombstones.
pub(super) async fn docs_get_many(h: Arc<dyn Harness>) -> R {
    let t = h.ctx().table::<Item>();
    let (a, b, c) = (Item::new("g", "m1", "red", 1), Item::new("h", "m2", "red", 2), Item::new("g", "m3", "red", 3));
    for i in [&a, &b, &c] {
        t.insert(i).await.map_err(e2s)?;
    }
    t.delete(&c.key()).await.map_err(e2s)?;
    let keys = [b.key(), Item::key(&"g".to_owned(), &"nope".to_owned()), a.key(), c.key()];
    let got = t.get_many(&keys).await.map_err(e2s)?;
    let ids: Vec<Option<String>> = got.iter().map(|d| d.as_ref().map(|d| d.id.clone())).collect();
    ensure!(ids == [Some("m2".to_owned()), None, Some("m1".to_owned()), None], "get_many returned {ids:?}");
    ensure!(t.get_many(&[]).await.map_err(e2s)?.is_empty(), "get_many of nothing");
    let too_many: Vec<_> = (0..=rondine::limits::MAX_GET_MANY).map(|i| Item::key(&"g".to_owned(), &i.to_string())).collect();
    kind(t.get_many(&too_many).await, ErrorKind::LimitExceeded)?;
    Ok(Outcome::Passed)
}

/// A whole table in pages, as `rondine export` reads it: every document once, tombstones of deleted ones, no
/// expired ones, and a cursor that goes on after the table changed.
pub(super) async fn docs_scan(h: Arc<dyn Harness>) -> R {
    use rondine::store::{ScanRequest, StoredDoc};
    use std::collections::BTreeMap;
    let ctx = h.ctx();
    let docs = ctx.platform().docs();
    let t = ctx.table::<Item>();
    const PARTITIONS: usize = 40;
    const ITEMS: usize = 250;
    let item = |i: usize| Item::new(&format!("scan-{:02}", i % PARTITIONS), &format!("i{i:03}"), "blue", i as i64);

    let mut versions = BTreeMap::new();
    for chunk in (0..ITEMS).collect::<Vec<_>>().chunks(25) {
        let puts = chunk.iter().map(|i| {
            let (t, item) = (t.clone(), item(*i));
            async move { t.put(&item).await.map(|m| ((item.group, item.id), m)) }
        });
        for done in futures::future::join_all(puts).await {
            let (key, meta) = done.map_err(e2s)?;
            versions.insert(key, meta);
        }
    }
    // every seventh is deleted, and one has expired
    let deleted: Vec<usize> = (0..ITEMS).filter(|i| i % 7 == 3).collect();
    for i in &deleted {
        t.delete(&item(*i).key()).await.map_err(e2s)?;
    }
    let mut expired = Item::new("scan-00", "expired", "blue", 0);
    expired.expires_at = Some(ctx.now() - 1.seconds());
    t.put(&expired).await.map_err(e2s)?;

    // the documents of this check: other tests may have left theirs
    let own = |d: &StoredDoc| d.pk.starts_with("scan-");
    let page = |cursor: Option<String>, limit: usize, max_bytes: Option<usize>| {
        let docs = docs.clone();
        async move { docs.scan(ScanRequest { table: Item::TABLE.into(), cursor, limit, max_bytes }).await.map_err(e2s) }
    };
    // the last with a limit of bytes, which ends a page early where the store has no limit of its own
    for (limit, max_bytes) in [(7, None), (1000, None), (1000, Some(300))] {
        let (mut found, mut cursor, mut pages) = (Vec::new(), None, 0);
        loop {
            let p = page(cursor, limit, max_bytes).await?;
            ensure!(p.items.len() <= limit, "a page of {} items, the limit was {limit}", p.items.len());
            found.extend(p.items.into_iter().filter(own));
            pages += 1;
            ensure!(pages <= 20 * ITEMS, "the scan doesn't end");
            cursor = p.cursor;
            if cursor.is_none() {
                break;
            }
        }
        let mut live = BTreeMap::new();
        let mut tombstones = BTreeMap::new();
        for d in found {
            let key = (d.pk.clone(), d.sk.clone());
            ensure!(key.1 != "expired", "an expired document was returned");
            let twice = match d.body.is_some() && !d.meta.deleted {
                true => live.insert(key.clone(), d).is_some() || tombstones.contains_key(&key),
                false => tombstones.insert(key.clone(), d).is_some() || live.contains_key(&key),
            };
            ensure!(!twice, "{key:?} was returned twice with pages of {limit}");
        }
        ensure!(live.len() == ITEMS - deleted.len(), "{} live documents with pages of {limit}, not {}", live.len(), ITEMS - deleted.len());
        for (key, d) in &live {
            let written = versions.get(key).ok_or_else(|| format!("{key:?} was never written"))?;
            ensure!(d.meta.version == written.version && d.meta.origin == written.origin, "{key:?} has version {:?}, written was {:?}", d.meta.version, written.version);
            let body: Item = serde_json::from_value(d.body.clone().unwrap_or_default()).map_err(|e| format!("{key:?}: {e}"))?;
            ensure!((body.group.as_str(), body.id.as_str()) == (key.0.as_str(), key.1.as_str()) && body.color == "blue", "{key:?} has the body of {:?}", body.id);
        }
        for i in &deleted {
            let it = item(*i);
            let key = (it.group, it.id);
            let d = tombstones.get(&key).ok_or_else(|| format!("no tombstone for {key:?} with pages of {limit}"))?;
            ensure!(d.body.is_none() && d.meta.deleted, "the tombstone of {key:?} has a body");
            ensure!(d.meta.version > versions[&key].version, "the tombstone of {key:?} is not newer than the document");
        }
        ensure!(tombstones.len() == deleted.len(), "{} tombstones, not {}", tombstones.len(), deleted.len());
    }

    // stop in the middle, change the table, go on: what wasn't touched still arrives, once
    let mut seen: BTreeMap<(String, String), usize> = BTreeMap::new();
    let mut count = |items: Vec<StoredDoc>| items.into_iter().filter(own).for_each(|d| *seen.entry((d.pk, d.sk)).or_default() += 1);
    let (mut cursor, mut pages) = (None, 0);
    for _ in 0..5 {
        let p = page(cursor, 20, None).await?;
        count(p.items);
        cursor = Some(p.cursor.ok_or("the table ended after less than 100 of 250 documents")?);
    }
    let touched: Vec<usize> = (0..ITEMS).filter(|i| i % 7 != 3 && i % 5 == 0).collect();
    for (n, i) in touched.iter().enumerate() {
        match n % 2 {
            0 => t.delete(&item(*i).key()).await.map_err(e2s)?,
            _ => t.update(&item(*i).key(), |it| it.note = "changed".into()).await.map(|_| ()).map_err(e2s)?,
        }
    }
    t.put(&Item::new("scan-new", "new", "blue", 0)).await.map_err(e2s)?;
    loop {
        let p = page(cursor, 20, None).await?;
        count(p.items);
        pages += 1;
        ensure!(pages <= 20 * ITEMS, "the scan doesn't end");
        cursor = p.cursor;
        if cursor.is_none() {
            break;
        }
    }
    for i in (0..ITEMS).filter(|i| !touched.contains(i)) {
        let it = item(i);
        let n = seen.get(&(it.group.clone(), it.id.clone())).copied().unwrap_or(0);
        ensure!(n == 1, "{}/{} was returned {n} times by a scan during which other documents changed", it.group, it.id);
    }
    kind(docs.scan(ScanRequest { table: Item::TABLE.into(), cursor: Some("not a cursor".into()), limit: 10, max_bytes: None }).await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}
