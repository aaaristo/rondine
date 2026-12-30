//! Queues: one per declared queue, plus its `-poison` queue, in the storage account.

use super::buckets::host_owned;
use super::resources::{Ids, API_STORAGE};
use super::spec::{ManifestSpec, Names};
use super::target::{step, Change, Clients, Step};
use rondine::Result;
use serde_json::json;
use std::collections::BTreeSet;

pub(super) fn queue_endpoint(n: &Names) -> String {
    format!("https://{}.queue.core.windows.net", n.storage_account())
}

fn desired_queues(m: &ManifestSpec, n: &Names) -> Vec<(String, String)> {
    m.queues
        .iter()
        .flat_map(|q| [(q.name.clone(), n.queue(&q.name)), (format!("{}-poison", q.name), crate::queues::poison_queue(&n.queue(&q.name)))])
        .collect()
}

pub(super) fn plan(m: &ManifestSpec, n: &Names, have_queues: &BTreeSet<String>, steps: &mut Vec<Step>) {
    let want_queues = desired_queues(m, n);
    for (logical, physical) in &want_queues {
        steps.push(step("queue", logical, physical, if have_queues.contains(physical) { Change::Keep } else { Change::Create }));
    }
    for name in have_queues.iter().filter(|q| !host_owned(q) && !want_queues.iter().any(|(_, p)| p == *q)) {
        steps.push(step("queue", "no longer declared", name, Change::Orphan));
    }
}

pub(super) async fn apply(c: &Clients, m: &ManifestSpec, ids: &Ids, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let sa = ids.storage(n);
    for (_, queue) in desired_queues(m, n) {
        c.arm.put(&format!("{sa}/queueServices/default/queues/{queue}"), API_STORAGE, &json!({ "properties": {} })).await?;
        log(format!("queue {queue}"));
    }
    Ok(())
}
