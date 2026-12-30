//! What the test app is made of: entities, buckets, messages, handlers and workflows.

use super::STREAM_GAP;
use rondine::prelude::*;
use rondine_workflows::prelude::*;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(
    table = "rn-items",
    partition_key = group,
    sort_key = id,
    index(name = by_color, partition_key = color, sort_key = rank),
    ttl = expires_at,
)]
pub struct Item {
    pub group: String,
    pub id: String,
    pub color: String,
    pub rank: i64,
    pub note: String,
    pub expires_at: Option<Timestamp>,
    /// A counter for patch checks.
    #[serde(default)]
    pub count: i64,
}

impl Item {
    pub fn new(group: &str, id: &str, color: &str, rank: i64) -> Self {
        Item { group: group.into(), id: id.into(), color: color.into(), rank, note: String::new(), expires_at: None, count: 0 }
    }
}

/// What handlers saw, keyed by kind (`change`, `message`, `attempt`, `tick`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "rn-seen", partition_key = kind, sort_key = id, replicate = none)]
pub struct Seen {
    pub kind: String,
    pub id: String,
    pub count: u32,
}

/// Several kinds of documents in one table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[entity(table = "rn-bank", partition_key = bank, sort_key = id, index(name = by_owner, partition_key = owner))]
pub enum Bank {
    /// One per bank: it has no sort key.
    Info { bank: String, transfers: i64 },
    Account { bank: String, id: u32, owner: String, balance: i64 },
    BankTransfer { bank: String, id: u32, from: u32, to: u32, amount: i64 },
}

/// With encrypted fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "rn-logins", partition_key = customer, sort_key = site)]
pub struct Login {
    pub customer: String,
    pub site: String,
    pub password: Encrypted<String>,
    pub recovery: Option<Encrypted<Vec<String>>>,
}

#[on_change(Login)]
pub(super) async fn login_changed(ctx: Ctx, change: Change<Login>) -> Result<()> {
    if let Change::Upsert(l) = change {
        // only for the check: a real app must not write an exposed value anywhere
        let id = format!("{}-{}", l.site, l.password.expose());
        ctx.table::<Seen>().put(&Seen { kind: "login".into(), id, count: 1 }).await?;
    }
    Ok(())
}

#[derive(Bucket)]
#[bucket(name = "rn-files")]
pub struct Files;

#[derive(Bucket)]
#[bucket(name = "rn-other")]
pub struct OtherFiles;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "rn-ping", max_attempts = 3)]
pub struct Ping {
    pub id: String,
    /// The handler fails this many times before succeeding.
    pub fail_times: u32,
    pub padding: String,
}

pub(super) async fn record(ctx: &Ctx, kind: &str, id: &str) -> Result<u32> {
    let seen = ctx.table::<Seen>();
    let key = Seen::key(&kind.to_owned(), &id.to_owned());
    match seen.get(&key).await? {
        Some(_) => Ok(seen.update(&key, |s| s.count += 1).await?.count),
        None => {
            seen.put(&Seen { kind: kind.into(), id: id.into(), count: 1 }).await?;
            Ok(1)
        }
    }
}

pub(super) async fn seen(ctx: &Ctx, kind: &str, id: &str) -> Result<Option<u32>> {
    Ok(ctx.table::<Seen>().get(&Seen::key(&kind.to_owned(), &id.to_owned())).await?.map(|d| d.count))
}

#[on_change]
pub(super) async fn item_changed(ctx: Ctx, change: Change<Item>) -> Result<()> {
    let key = match &change {
        Change::Upsert(doc) => doc.key(),
        Change::Delete(key) => key.clone(),
    };
    record(&ctx, "change-trace", &format!("{key}/{}", ctx.trace().id())).await?;
    match change {
        Change::Upsert(doc) => record(&ctx, "change", &format!("upsert/{}/{}/{}", doc.group, doc.id, doc.note)).await?,
        Change::Delete(key) => record(&ctx, "change", &format!("delete/{key}")).await?,
    };
    Ok(())
}

#[on_message]
pub(super) async fn ping(ctx: Ctx, msg: Ping) -> Result<()> {
    let attempt = record(&ctx, "attempt", &msg.id).await?;
    if attempt <= msg.fail_times {
        return Err(Error::unavailable(format!("planned failure {attempt}")));
    }
    record(&ctx, "message", &msg.id).await?;
    if msg.id.starts_with("fan-out") {
        doubles(&ctx, &msg.id).await?;
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) enum Work {
    Double,
    Fail,
    /// Writes to a table.
    Record(String),
    /// Tries to start another fan-out.
    Nested,
    /// Answers with the length of this.
    Input(String),
    /// Answers with this many bytes.
    Answer(usize),
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Part {
    pub n: u32,
    pub work: Work,
}

/// A number, and the trace it ran in (or a filler).
#[piece]
pub(super) async fn rn_piece(ctx: Ctx, part: Part) -> Result<(u32, String)> {
    let n = match part.work {
        Work::Double => part.n * 2,
        Work::Fail => return Err(Error::conflict("planned failure")),
        Work::Record(id) => {
            record(&ctx, "piece", &id).await?;
            part.n
        }
        Work::Nested => {
            for a in ctx.fan_out(rn_piece, [Part { n: 1, work: Work::Double }]).await {
                a?;
            }
            part.n
        }
        Work::Input(text) => text.len() as u32,
        Work::Answer(bytes) => return Ok((part.n, "x".repeat(bytes))),
    };
    Ok((n, ctx.trace().id().to_string()))
}

/// Records a fan-out that worked, for handlers without an answer.
async fn doubles(ctx: &Ctx, from: &str) -> Result<()> {
    let answers = ctx.fan_out(rn_piece, (0..10).map(|n| Part { n, work: Work::Double })).await;
    let sum = answers.into_iter().try_fold(0, |sum, a| Ok::<_, Error>(sum + a?.0))?;
    if sum == 90 {
        record(ctx, "fan-out", from).await?;
    }
    Ok(())
}

/// Only what `blobs_on_upload` writes.
#[on_upload(Files, prefix = "arrivals/")]
pub(super) async fn arrived(ctx: Ctx, file: BlobRef) -> Result<()> {
    let size = ctx.bucket::<Files>().head(&file).await?.map_or(0, |i| i.size);
    record(&ctx, "arrived", &format!("{}/{}:{size}", file.bucket, file.key)).await?;
    Ok(())
}

#[schedule(cron = "0 0 1 1 *", run = once_globally)]
pub(super) async fn yearly(ctx: Ctx, tick: Tick) -> Result<()> {
    record(&ctx, "tick", &tick.name).await?;
    doubles(&ctx, &tick.name).await?;
    // the portable deadline: 14 minutes after the run started
    let left = tick.time_left(ctx.now());
    if left > Duration::from_secs(13 * 60) && left <= rondine::limits::MAX_TICK_DURATION {
        record(&ctx, "tick", "deadline-ok").await?;
    }
    Ok(())
}

/// One of everything a workflow can do, twice, with a history that needs more than one row.
#[workflow]
pub(super) async fn rn_flow(wf: Wf, start: i64) -> Result<i64> {
    let parts = wf.all((0..4).map(|i| wf.step("part", move |_| async move { Ok((i, "x".repeat(12_000))) }))).await?;
    let mut sum = start + parts.iter().map(|(i, _)| i).sum::<i64>();
    sum += wf
        .step("flaky", |s| async move {
            record(&s, "step", s.key()).await?;
            if s.attempt() < 2 { Err(Error::unavailable("planned failure")) } else { Ok(10) }
        })
        .backoff(Duration::from_millis(100), Duration::from_secs(1))
        .await?;
    wf.sleep("nap", Duration::from_secs(1)).await;
    sum += wf.child(rn_child, &format!("{}-{}", wf.id(), wf.round()), &100).await?;
    sum += wf.event::<i64>("add").await?;
    if wf.round() == 0 { wf.restart(&sum) } else { Ok(sum) }
}

#[workflow]
pub(super) async fn rn_child(wf: Wf, n: i64) -> Result<i64> {
    wf.step("double", move |_| async move { Ok(n * 2) }).await
}

/// Three SSE events, [`STREAM_GAP`] apart, resuming after `Last-Event-ID`.
#[endpoint(GET "/rn/events")]
pub(super) async fn rn_events(ctx: Ctx, last: LastEventId) -> Sse<impl Stream<Item = Event>> {
    let first = last.0.and_then(|id| id.parse::<u32>().ok()).map_or(1, |n| n + 1);
    Sse::new(rondine::stream::unfold(first, move |n| {
        let ctx = ctx.clone();
        async move {
            if n > 3 {
                return None;
            }
            if n > first {
                ctx.sleep(STREAM_GAP).await;
            }
            Some((Event::data(format!("event {n}")).id(n.to_string()), n + 1))
        }
    }))
}

/// A buffered response on the same HTTP path as the stream.
#[endpoint(GET "/rn/hello")]
pub(super) async fn rn_hello(ctx: Ctx) -> Json<serde_json::Value> {
    Json(serde_json::json!({ "greeting": ctx.var("RN_GREETING") }))
}
