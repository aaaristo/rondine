//! The document store as the Worker sees it: every partition is one Durable Object (see
//! [`super::partition`]); index queries go to D1.

use super::d1;
use super::platform::now;
use super::send::{again, send};
use super::worker_err;
use crate::bindings::Bindings;
use crate::rollback::PAUSED;
use crate::wire::{
    encode_cursor, index_query, unexpected, IndexQuery, PartitionId, PartitionRequest, PartitionResponse, ScanAnswer, ScanStep, WireChange, WireCondition,
    WireDoc, WireOp, WirePatch, WireSort,
};
use async_trait::async_trait;
use rondine::entity::Meta;
use rondine::limits::{MAX_GET_MANY, MAX_QUERY_LIMIT};
use rondine::store::{DocStore, PatchOp, QueryPage, QueryRequest, ReplicatedWrite, ScanPage, ScanRequest, StoredDoc, WriteKind, WriteOp};
use rondine::{Error, Result};
use serde::Deserialize;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use worker::{Env, Method, Request, RequestInit};

/// How often a request is repeated for an object that has not noticed yet that a rollback is over.
const RESUME_TRIES: usize = 10;

/// Documents in partition Durable Objects. See the crate docs for the layout.
pub struct PartitionDocs {
    env: Env,
    bindings: Arc<Bindings>,
}

fn to_change(op: &WriteOp) -> WireChange {
    match &op.kind {
        WriteKind::Patch { patch, or_insert } => WireChange::Patch { patch: WirePatch::from(patch), or_insert: or_insert.as_ref().map(|_| to_wire(op)) },
        _ => WireChange::Write(to_wire(op)),
    }
}

fn to_wire(op: &WriteOp) -> WireOp {
    WireOp {
        sk: op.sk.clone(),
        put: match &op.kind {
            WriteKind::Put(v) => Some(v.clone()),
            WriteKind::Delete => None,
            WriteKind::Patch { or_insert, .. } => or_insert.clone(),
        },
        condition: WireCondition::from(&op.condition),
        indexes: op.indexes.clone(),
        expires_at: op.expires_at.map(|t| t.as_millis()),
        trace: op.trace.clone(),
    }
}

/// Cloudflare's own word for errors that may pass. An overloaded object is not among them: asking it more makes it
/// worse. See <https://developers.cloudflare.com/durable-objects/best-practices/error-handling/>.
fn is_retryable(e: &worker::Error) -> bool {
    let e = e.to_js_value();
    let flag = |name: &str| js_sys::Reflect::get(&e, &name.into()).ok().and_then(|v| v.as_bool()) == Some(true);
    flag("retryable") && !flag("overloaded")
}

impl PartitionDocs {
    pub fn new(env: Env, bindings: Arc<Bindings>) -> Self {
        PartitionDocs { env, bindings }
    }

    pub fn partition(&self, table: &str, pk: &str) -> PartitionId {
        PartitionId::new(&self.bindings.namespace, table, pk)
    }

    /// Sends one request to the partition object it names.
    pub async fn call(&self, req: PartitionRequest) -> Result<PartitionResponse> {
        for _ in 0..RESUME_TRIES {
            match self.call_once(req.clone()).await {
                Err(e) if e.message() == PAUSED => {
                    send(async {
                        worker::Delay::from(std::time::Duration::from_millis(400)).await;
                        Ok::<_, Error>(())
                    })
                    .await?;
                }
                r => return r,
            }
        }
        self.call_once(req).await
    }

    async fn call_once(&self, req: PartitionRequest) -> Result<PartitionResponse> {
        let (env, docs) = (self.env.clone(), self.bindings.docs.clone());
        send(async move {
            let ns = env.durable_object(&docs).map_err(worker_err("Durable Object namespace"))?;
            let (name, body) = (req.id().object_name(), serde_json::to_string(&req)?);
            // a write may have happened although its answer got lost
            let passing = |e: &worker::Error| req.only_reads() && is_retryable(e);
            // with a stub of its own each time: one that has failed stays broken
            let ask = || async {
                let mut init = RequestInit::new();
                init.with_method(Method::Post).with_body(Some(body.as_str().into()));
                ns.get_by_name(&name)?.fetch_with_request(Request::new_with_init("https://partition/", &init)?).await
            };
            let mut res = again(passing, ask).await.map_err(worker_err("partition object"))?;
            let text = res.text().await.map_err(worker_err("partition object"))?;
            if res.status_code() != 200 {
                return Err(Error::unavailable(format!("partition object answered {}: {text}", res.status_code())));
            }
            serde_json::from_str::<PartitionResponse>(&text)
                .map_err(|e| Error::internal(format!("partition object: bad response: {e}")))?
                .into_result()
        })
        .await
    }

    /// Number of undelivered changes in a partition's outbox.
    pub async fn pending_changes(&self, table: &str, pk: &str) -> Result<u64> {
        match self.call(PartitionRequest::Pending { id: self.partition(table, pk) }).await? {
            PartitionResponse::Count(n) => Ok(n),
            _ => Err(unexpected("pending")),
        }
    }

    /// One question of a scan, to a registry (by name) or to a partition (by id).
    async fn ask_scan(&self, object: ScanObject, step: ScanStep) -> Result<ScanAnswer> {
        let (env, docs) = (self.env.clone(), self.bindings.docs.clone());
        send(async move {
            let ns = env.durable_object(&docs).map_err(worker_err("Durable Object namespace"))?;
            let body = serde_json::to_string(&step)?;
            // it only reads, so it can be asked again
            let ask = || async {
                let stub = match &object {
                    ScanObject::Registry(n) => ns.get_by_name(&crate::rollback::registry_name(*n))?,
                    ScanObject::Partition(id) => ns.id_from_string(id)?.get_stub()?,
                };
                let mut init = RequestInit::new();
                init.with_method(Method::Post).with_body(Some(body.as_str().into()));
                stub.fetch_with_request(Request::new_with_init("https://partition/scan", &init)?).await
            };
            let mut res = again(is_retryable, ask).await.map_err(worker_err("partition object"))?;
            let text = res.text().await.map_err(worker_err("partition object"))?;
            match serde_json::from_str::<ScanAnswer>(&text) {
                Ok(ScanAnswer::Error(e)) => Err(Error::unavailable(e)),
                Ok(a) => Ok(a),
                // an object that still runs a version without scans
                Err(_) => Err(Error::unavailable("a partition object can't be scanned yet; try again in a moment")),
            }
        })
        .await
    }

    async fn query_index(&self, q: &QueryRequest, index: &str, limit: usize) -> Result<QueryPage> {
        #[derive(Deserialize)]
        struct Row {
            doc: String,
            isk: String,
            pk: String,
            sk: String,
        }
        let binding = self
            .bindings
            .index
            .clone()
            .ok_or_else(|| Error::internal(format!("table `{}` has an index but the script has no D1 binding", q.table)))?;
        let (tbl, sort) = (self.bindings.table(&q.table), q.sort.as_ref().map(WireSort::from));
        let stmt = index_query(&IndexQuery {
            tbl: &tbl,
            index,
            ipk: &q.pk,
            sort: sort.as_ref(),
            desc: q.descending,
            limit,
            cursor: q.cursor.as_deref(),
            now_ms: now().as_millis(),
        })?;
        let env = self.env.clone();
        let rows: Vec<Row> = send(async move {
            let db = env.d1(&binding).map_err(worker_err("D1 binding"))?;
            d1::ensure_schema(&db).await?;
            let query = d1::prepare(&db, &stmt)?;
            let res = again(|e| crate::refusals::d1(&e.to_string()), || query.all()).await.map_err(worker_err("D1 query"))?;
            res.results::<Row>().map_err(worker_err("D1 rows"))
        })
        .await?;
        let more = rows.len() > limit;
        let rows = &rows[..rows.len().min(limit)];
        let cursor = if more { rows.last().map(|r| encode_cursor(&[&r.isk, &r.pk, &r.sk])) } else { None };
        let items = rows
            .iter()
            .map(|r| serde_json::from_str::<WireDoc>(&r.doc).map(StoredDoc::from))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::internal(format!("index row is not a document: {e}")))?;
        Ok(QueryPage { items, cursor })
    }
}

enum ScanObject {
    Registry(usize),
    Partition(String),
}

/// The most partition objects one page of a scan asks: each is a request of its own.
const SCAN_OBJECTS: usize = 24;

#[async_trait]
impl DocStore for PartitionDocs {
    /// Runs in the partition object's SQLite transaction, with the outbox entry (see
    /// [`super::partition`]); the object is single-threaded, so concurrent adds never collide.
    async fn patch(&self, op: PatchOp) -> Result<StoredDoc> {
        let req = PartitionRequest::Patch {
            id: self.partition(&op.table, &op.pk),
            feeds: self.bindings.feeds_changes(&op.table),
            patch: WirePatch::from(&op),
        };
        match self.call(req).await? {
            PartitionResponse::Doc(Some(d)) => Ok(StoredDoc::from(d)),
            _ => Err(unexpected("patch")),
        }
    }

    /// Every partition enters itself in one of the registries before its first write (see [`crate::rollback`]).
    /// A scan goes through them, and asks each partition for its rows; those of other tables only say so. The
    /// cursor: the registry, the last partition that is finished, and the one that isn't with its last sort key.
    async fn scan(&self, req: ScanRequest) -> Result<ScanPage> {
        let limit = req.limit.clamp(1, MAX_QUERY_LIMIT);
        let (mut registry, mut done, mut at) = match &req.cursor {
            None => (0, String::new(), None),
            Some(c) => {
                let mut parts = crate::wire::decode_cursor(c, 4)?;
                let (sk, id) = (parts.pop().unwrap_or_default(), parts.pop().unwrap_or_default());
                let registry: usize = parts[0].parse().ok().filter(|n| *n < crate::rollback::REGISTRIES).ok_or_else(|| Error::invalid("malformed cursor"))?;
                (registry, parts.swap_remove(1), (!id.is_empty()).then_some((id, sk)))
            }
        };
        let (ns, table) = (self.bindings.namespace.clone(), req.table.clone());
        let mut items: Vec<StoredDoc> = Vec::new();
        let (mut asked, mut bytes) = (0, 0);
        let cursor = 'all: loop {
            let mut ids: Vec<String> = at.iter().map(|(id, _)| id.clone()).collect();
            if ids.is_empty() {
                ids = match self.ask_scan(ScanObject::Registry(registry), ScanStep::Known { after: done.clone() }).await? {
                    ScanAnswer::Known(ids) => ids,
                    _ => return Err(unexpected("scan")),
                };
                if ids.is_empty() {
                    registry += 1;
                    done.clear();
                    if registry == crate::rollback::REGISTRIES {
                        break None;
                    }
                    continue;
                }
            }
            for id in ids {
                let here = |done: &str, at: Option<&str>| Some(encode_cursor(&[&registry.to_string(), done, at.map_or("", |_| id.as_str()), at.unwrap_or("")]));
                let after = at.take().map(|(_, sk)| sk);
                if items.len() >= limit || asked >= SCAN_OBJECTS || req.max_bytes.is_some_and(|max| bytes >= max) {
                    break 'all here(&done, after.as_deref());
                }
                asked += 1;
                let max_bytes = req.max_bytes.map(|max| max.saturating_sub(bytes).max(1));
                let step = ScanStep::Rows { ns: ns.clone(), table: table.clone(), after, limit: limit - items.len(), max_bytes };
                match self.ask_scan(ScanObject::Partition(id.clone()), step).await? {
                    ScanAnswer::Rows { items: found, more, bytes: size } => {
                        bytes += size;
                        let last = found.last().map(|d| d.sk.clone());
                        items.extend(found.into_iter().map(StoredDoc::from));
                        if let (true, Some(last)) = (more, last) {
                            break 'all here(&done, Some(&last));
                        }
                    }
                    ScanAnswer::Other => {}
                    _ => return Err(unexpected("scan")),
                }
                done = id;
            }
        };
        Ok(ScanPage { items, cursor })
    }

    /// One partition-object call per distinct partition key, concurrently.
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        if keys.len() > MAX_GET_MANY {
            return Err(Error::limit_exceeded(format!("get_many of {} keys, the limit is {MAX_GET_MANY}", keys.len())));
        }
        // partition key -> (positions in `keys`, sort keys)
        let mut groups: BTreeMap<&str, (Vec<usize>, Vec<String>)> = BTreeMap::new();
        for (i, (pk, sk)) in keys.iter().enumerate() {
            let g = groups.entry(pk.as_str()).or_default();
            g.0.push(i);
            g.1.push(sk.clone());
        }
        let calls = groups.into_iter().map(|(pk, (positions, sks))| async move {
            let n = sks.len();
            match self.call(PartitionRequest::GetMany { id: self.partition(table, pk), sks }).await? {
                PartitionResponse::Docs(d) if d.len() == n => Ok((positions, d)),
                _ => Err(unexpected("get_many")),
            }
        });
        let mut out: Vec<Option<StoredDoc>> = vec![None; keys.len()];
        for (positions, docs) in futures::future::try_join_all(calls).await? {
            for (i, d) in positions.into_iter().zip(docs) {
                out[i] = d.map(StoredDoc::from);
            }
        }
        Ok(out)
    }

    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        match self.call(PartitionRequest::Get { id: self.partition(table, pk), sk: sk.to_owned() }).await? {
            PartitionResponse::Doc(d) => Ok(d.map(StoredDoc::from)),
            _ => Err(unexpected("get")),
        }
    }

    async fn write(&self, op: WriteOp) -> Result<Meta> {
        let req = PartitionRequest::Write {
            id: self.partition(&op.table, &op.pk),
            feeds: self.bindings.feeds_changes(&op.table),
            ops: vec![to_wire(&op)],
        };
        match self.call(req).await? {
            PartitionResponse::Metas(mut m) if m.len() == 1 => Ok(m.remove(0)),
            _ => Err(unexpected("write")),
        }
    }

    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        let Some(first) = ops.first() else { return Ok(Vec::new()) };
        if ops.iter().any(|o| o.table != first.table || o.pk != first.pk) {
            return Err(Error::invalid("a batch must stay within one partition of one table"));
        }
        let mut seen = HashSet::new();
        if !ops.iter().all(|o| seen.insert(o.sk.as_str())) {
            return Err(Error::invalid("a batch writes the same document more than once"));
        }
        let (id, feeds) = (self.partition(&first.table, &first.pk), self.bindings.feeds_changes(&first.table));
        let req = if ops.iter().any(|o| matches!(o.kind, WriteKind::Patch { .. })) {
            PartitionRequest::Change { id, feeds, ops: ops.iter().map(to_change).collect() }
        } else {
            PartitionRequest::Write { id, feeds, ops: ops.iter().map(to_wire).collect() }
        };
        match self.call(req).await? {
            PartitionResponse::Metas(m) if m.len() == ops.len() => Ok(m),
            _ => Err(unexpected("batch")),
        }
    }

    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        let limit = q.limit.clamp(1, MAX_QUERY_LIMIT);
        if let Some(index) = &q.index {
            return self.query_index(&q, index, limit).await;
        }
        let req = PartitionRequest::Query {
            id: self.partition(&q.table, &q.pk),
            sort: q.sort.as_ref().map(WireSort::from),
            desc: q.descending,
            limit,
            cursor: q.cursor.clone(),
        };
        match self.call(req).await? {
            PartitionResponse::Page { items, cursor } => Ok(QueryPage { items: items.into_iter().map(StoredDoc::from).collect(), cursor }),
            _ => Err(unexpected("query")),
        }
    }

    async fn apply_replicated(&self, write: ReplicatedWrite) -> Result<bool> {
        let req = PartitionRequest::Replicate {
            id: self.partition(&write.table, &write.pk),
            feeds: self.bindings.feeds_changes(&write.table),
            write,
        };
        match self.call(req).await? {
            PartitionResponse::Applied(a) => Ok(a),
            _ => Err(unexpected("apply_replicated")),
        }
    }
}
