//! The change feed: a transactional outbox in Firestore.
//!
//! Firestore change events (via Eventarc) are not ordered, so they are not the feed itself.
//! Instead every document write commits, in the same atomic commit, an entry in one outbox
//! collection (`RONDINE_OUTBOX`) holding the new image, the logical table (`t`), the
//! position within the commit (`n`) and the commit time (`ts`, a `REQUEST_TIME` server
//! transform, which is the commit timestamp). Firestore commit timestamps are externally
//! consistent, so for one partition, ordering by `(ts, n)` is the commit order, and a
//! strong query never misses an entry with a timestamp below what it already saw.
//!
//! Delivery: an Eventarc trigger on outbox document creation calls
//! `/_rondine/events/change`. The event is only a wake-up call: the handler reads the
//! entry to learn its table and partition, takes a short lease on that partition, and
//! delivers the partition's entries in order, deleting each one after its handlers
//! succeed. If a handler fails, the remaining entries stay and the delivery is retried
//! (at least once, ordered per partition). A partition leased by another instance makes
//! the event retry later. Entries expire after [`OUTBOX_TTL`] (the TTL policy on `xp`), so
//! a change whose handler fails for a week is dropped, like an expired stream record.

use crate::docs::{doc_from_fields, doc_id, FirestoreDocs, PK};
use crate::firestore::{
    and, delete_write, filter, get_int, get_str, int, order, set_write, string, timestamp, Fields, Firestore, FsDoc, Precondition,
};
use crate::rest::random_hex;
use rondine::change::RawChange;
use rondine::{App, Ctx, Error, Result, Timestamp};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

pub(crate) const TABLE: &str = "t";
pub(crate) const SEQ: &str = "n";
pub(crate) const COMMIT_TS: &str = "ts";
/// TTL field of outbox entries.
pub(crate) const EXPIRES: &str = "xp";
/// How long an undelivered change is kept.
pub const OUTBOX_TTL: Duration = Duration::from_secs(7 * 24 * 3600);
/// How long one delivery may hold a partition.
const LEASE: Duration = Duration::from_secs(6 * 60);
/// How long one event delivery keeps draining before handing over to a retry.
const BUDGET: Duration = Duration::from_secs(120);
const PAGE: usize = 50;

/// The lease collection that goes with an outbox collection.
pub fn lease_collection(outbox: &str) -> String {
    format!("{outbox}-leases")
}

/// The outbox entry write for a new document version.
pub(crate) fn entry_write(fs: &Firestore, outbox: &str, table: &str, doc: &Fields, seq: usize, now: Timestamp) -> Value {
    let mut fields = doc.clone();
    fields.insert(TABLE.into(), string(table));
    fields.insert(SEQ.into(), int(seq as i64));
    fields.insert(EXPIRES.into(), timestamp(now + OUTBOX_TTL));
    let mut w = set_write(&fs.name(outbox, &random_hex(16)), fields, Precondition::Missing);
    w["updateTransforms"] = json!([{ "fieldPath": COMMIT_TS, "setToServerValue": "REQUEST_TIME" }]);
    w
}

/// The result of draining one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Drained {
    /// Everything was delivered (this many changes).
    Done(usize),
    /// Another delivery holds the partition; try again later.
    Busy,
    /// The time budget ran out with entries left (this many were delivered).
    More(usize),
}

struct Lease {
    collection: String,
    id: String,
    update_time: String,
}

impl Lease {
    async fn acquire(fs: &Firestore, outbox: &str, table: &str, pk: &str, now: Timestamp) -> Result<Option<Lease>> {
        let collection = lease_collection(outbox);
        let id = doc_id(table, pk);
        let current = fs.get(&collection, &id).await.map_err(|e| e.into_error("Firestore lease"))?;
        if current.as_ref().is_some_and(|c| get_int(&c.fields, "until").is_some_and(|u| u > now.as_millis())) {
            return Ok(None);
        }
        let mut f = Fields::new();
        f.insert("holder".into(), string(&random_hex(8)));
        f.insert("until".into(), int((now + LEASE).as_millis()));
        f.insert(EXPIRES.into(), timestamp(now + OUTBOX_TTL));
        match fs.commit(vec![set_write(&fs.name(&collection, &id), f, Precondition::of(current.as_ref()))]).await {
            Ok(results) => Ok(Some(Lease {
                collection,
                id,
                update_time: results.first().and_then(|r| r["updateTime"].as_str()).unwrap_or_default().to_owned(),
            })),
            Err(e) if crate::firestore::is_contention(&e) => Ok(None),
            Err(e) => Err(e.into_error("Firestore lease")),
        }
    }

    async fn release(self, fs: &Firestore) {
        let pre = if self.update_time.is_empty() { Precondition::None } else { Precondition::UpdatedAt(self.update_time) };
        // if this fails the lease simply runs out
        let _ = fs.commit(vec![delete_write(&fs.name(&self.collection, &self.id), pre)]).await;
    }
}

/// The partition's entries in commit order.
async fn entries(fs: &Firestore, outbox: &str, table: &str, pk: &str, limit: usize) -> Result<Vec<FsDoc>> {
    let q = json!({
        "from": [{ "collectionId": outbox }],
        "where": and(vec![filter(TABLE, "EQUAL", string(table)), filter(PK, "EQUAL", string(pk))]),
        "orderBy": [order(COMMIT_TS, false), order(SEQ, false), order("__name__", false)],
        "limit": limit,
    });
    fs.run_query(q).await.map_err(|e| e.into_error("Firestore outbox"))
}

/// Pending entries across all partitions, oldest first (for the test pump and diagnostics).
#[cfg(feature = "pump")]
pub(crate) async fn pending(fs: &Firestore, outbox: &str, limit: usize) -> Result<Vec<FsDoc>> {
    let q = json!({
        "from": [{ "collectionId": outbox }],
        "orderBy": [order(COMMIT_TS, false)],
        "limit": limit,
    });
    fs.run_query(q).await.map_err(|e| e.into_error("Firestore outbox"))
}

/// The table and partition an outbox entry belongs to, if it still exists.
pub(crate) async fn entry_partition(fs: &Firestore, outbox: &str, id: &str) -> Result<Option<(String, String)>> {
    let doc = fs.get(outbox, id).await.map_err(|e| e.into_error("Firestore outbox"))?;
    Ok(doc.and_then(|d| Some((get_str(&d.fields, TABLE)?.to_owned(), get_str(&d.fields, PK)?.to_owned()))))
}

/// Delivers a partition's changes in order. See the module docs.
pub async fn drain_partition(app: &App, ctx: &Ctx, docs: &FirestoreDocs, table: &str, pk: &str) -> Result<Drained> {
    let fs = &docs.fs;
    let outbox = docs.bindings.outbox.clone().ok_or_else(|| Error::internal("no outbox is configured (RONDINE_OUTBOX)"))?;
    let Some(lease) = Lease::acquire(fs, &outbox, table, pk, crate::docs::now()).await? else {
        return Ok(Drained::Busy);
    };
    let started = Instant::now();
    let mut delivered = 0;
    let result = async {
        loop {
            let rows = entries(fs, &outbox, table, pk, PAGE).await?;
            if rows.is_empty() {
                return Ok(Drained::Done(delivered));
            }
            for row in rows {
                match doc_from_fields(&row.fields) {
                    Ok(doc) => app.handle_change(ctx, RawChange { table: table.to_owned(), doc }).await?,
                    Err(e) => eprintln!("rondine-gcp: dropping an outbox entry that is not a rondine document: {e}"),
                }
                fs.commit(vec![delete_write(&row.name, Precondition::None)])
                    .await
                    .map_err(|e| e.into_error("Firestore outbox"))?;
                delivered += 1;
                if started.elapsed() > BUDGET {
                    return Ok(Drained::More(delivered));
                }
            }
        }
    }
    .await;
    lease.release(fs).await;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rest::{NoAuth, Rest};
    use std::sync::Arc;

    #[test]
    fn entries_carry_the_commit_time() {
        let fs = Firestore::new(Rest::new(Arc::new(NoAuth)), "http://x", "projects/p/databases/(default)/documents".into());
        let mut doc = Fields::new();
        doc.insert(PK.into(), string("g"));
        let w = entry_write(&fs, "app-outbox", "rn-items", &doc, 3, Timestamp::from_millis(0));
        assert!(w["update"]["name"].as_str().unwrap().starts_with("projects/p/databases/(default)/documents/app-outbox/"));
        assert_eq!(w["update"]["fields"]["t"]["stringValue"], "rn-items");
        assert_eq!(w["update"]["fields"]["n"]["integerValue"], "3");
        assert_eq!(w["updateTransforms"][0]["setToServerValue"], "REQUEST_TIME");
        assert_eq!(w["currentDocument"]["exists"], false);
        assert_eq!(lease_collection("x--outbox"), "x--outbox-leases");
    }
}
