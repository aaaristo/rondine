//! Plays the part of the Lambda event source mappings: polls DynamoDB Streams and SQS and
//! hands Lambda-shaped events to [`crate::lambda::handle`]. Used by tests against LocalStack,
//! so the exact code path a deployed function runs is the one being tested.

use crate::bindings::Bindings;
use aws_sdk_dynamodbstreams::types::{AttributeValue as Sav, ShardIteratorType};
use base64::Engine;
use rondine::{App, Ctx, Error, Result};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct Pump {
    app: Arc<App>,
    ctx: Ctx,
    bindings: Arc<Bindings>,
    ddb: aws_sdk_dynamodb::Client,
    streams: aws_sdk_dynamodbstreams::Client,
    sqs: aws_sdk_sqs::Client,
    iterators: Mutex<HashMap<String, Option<String>>>,
    /// Stream records already handled, as `<stream>/<shard>/<sequence number>`. LocalStack sometimes
    /// returns a next iterator that doesn't advance; Lambda keeps its own checkpoint, and so does this.
    handled: Mutex<HashSet<String>>,
}

fn e<E: std::fmt::Debug>(what: &'static str) -> impl Fn(E) -> Error {
    move |err| Error::unavailable(format!("{what}: {err:?}"))
}

/// A stream attribute value in the DynamoDB JSON that Lambda delivers.
fn to_ddb_json(v: &Sav) -> Value {
    let b64 = |b: &[u8]| Value::String(base64::engine::general_purpose::STANDARD.encode(b));
    match v {
        Sav::S(s) => json!({ "S": s }),
        Sav::N(n) => json!({ "N": n }),
        Sav::Bool(b) => json!({ "BOOL": b }),
        Sav::Null(_) => json!({ "NULL": true }),
        Sav::L(l) => json!({ "L": l.iter().map(to_ddb_json).collect::<Vec<_>>() }),
        Sav::M(m) => json!({ "M": m.iter().map(|(k, v)| (k.clone(), to_ddb_json(v))).collect::<Map<_, _>>() }),
        Sav::Ss(s) => json!({ "SS": s }),
        Sav::Ns(n) => json!({ "NS": n }),
        Sav::B(b) => json!({ "B": b64(b.as_ref()) }),
        Sav::Bs(bs) => json!({ "BS": bs.iter().map(|b| b64(b.as_ref())).collect::<Vec<_>>() }),
        _ => Value::Null,
    }
}

impl Pump {
    pub fn new(sdk: &aws_config::SdkConfig, app: Arc<App>, ctx: Ctx, bindings: Arc<Bindings>) -> Self {
        Pump {
            app,
            ctx,
            bindings,
            ddb: aws_sdk_dynamodb::Client::new(sdk),
            streams: aws_sdk_dynamodbstreams::Client::new(sdk),
            sqs: aws_sdk_sqs::Client::new(sdk),
            iterators: Mutex::new(HashMap::new()),
            handled: Mutex::new(HashSet::new()),
        }
    }

    async fn deliver(&self, event: Value) -> Result<Vec<String>> {
        let out = crate::lambda::handle(&self.app, &self.ctx, &self.bindings, event)
            .await
            .map_err(|err| Error::internal(err.to_string()))?;
        Ok(out["batchItemFailures"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|f| f["itemIdentifier"].as_str().map(str::to_owned))
            .collect())
    }

    /// Waits until every bound table's stream has a shard. Emulators enable streams a little
    /// after the table becomes active, and writes made before that are not captured.
    pub async fn wait_ready(&self) -> Result<()> {
        for physical in self.bindings.tables.values() {
            let mut ready = false;
            let started = std::time::Instant::now();
            while started.elapsed() < std::time::Duration::from_secs(60) {
                let desc = self.ddb.describe_table().table_name(physical).send().await.map_err(e("DescribeTable"))?;
                if let Some(arn) = desc.table().and_then(|t| t.latest_stream_arn()) {
                    // a slow emulator reports the stream's ARN before the stream exists
                    let s = match self.streams.describe_stream().stream_arn(arn).send().await {
                        Ok(s) => Some(s),
                        Err(err) if err.as_service_error().is_some_and(|x| x.is_resource_not_found_exception()) => None,
                        Err(err) => return Err(e("DescribeStream")(err)),
                    };
                    let d = s.as_ref().and_then(|s| s.stream_description());
                    let enabled = d.and_then(|d| d.stream_status()).is_some_and(|st| st.as_str() == "ENABLED");
                    if enabled && d.is_some_and(|d| !d.shards().is_empty()) {
                        ready = true;
                        break;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            if !ready {
                return Err(Error::unavailable(format!("the stream of table {physical} did not become ready")));
            }
        }
        Ok(())
    }

    /// One pass over every shard of every bound table's stream.
    pub async fn poll_streams(&self) -> Result<usize> {
        let mut delivered = 0;
        for physical in self.bindings.tables.values() {
            let desc = self.ddb.describe_table().table_name(physical).send().await.map_err(e("DescribeTable"))?;
            let Some(arn) = desc.table().and_then(|t| t.latest_stream_arn()).map(str::to_owned) else { continue };
            let shards = self.streams.describe_stream().stream_arn(&arn).send().await.map_err(e("DescribeStream"))?;
            let shard_ids: Vec<String> = shards
                .stream_description()
                .map(|d| d.shards().iter().filter_map(|s| s.shard_id().map(str::to_owned)).collect())
                .unwrap_or_default();
            for shard in shard_ids {
                let key = format!("{arn}/{shard}");
                let mut its = self.iterators.lock().await;
                let iterator = match its.get(&key) {
                    Some(Some(it)) => it.clone(),
                    Some(None) => continue, // closed shard, fully read
                    None => self
                        .streams
                        .get_shard_iterator()
                        .stream_arn(&arn)
                        .shard_id(&shard)
                        .shard_iterator_type(ShardIteratorType::TrimHorizon)
                        .send()
                        .await
                        .map_err(e("GetShardIterator"))?
                        .shard_iterator
                        .unwrap_or_default(),
                };
                let out = self.streams.get_records().shard_iterator(&iterator).send().await.map_err(e("GetRecords"))?;
                let mut handled = self.handled.lock().await;
                let sequence = |r: &aws_sdk_dynamodbstreams::types::Record| {
                    format!("{key}/{}", r.dynamodb().and_then(|s| s.sequence_number()).unwrap_or_default())
                };
                let fresh: Vec<_> = out.records().iter().filter(|r| !handled.contains(&sequence(r))).collect();
                let sequences: Vec<String> = fresh.iter().map(|r| sequence(r)).collect();
                let records: Vec<Value> = fresh
                    .into_iter()
                    .map(|r| {
                        let sr = r.dynamodb();
                        json!({
                            "eventName": r.event_name().map(|n| n.as_str()).unwrap_or("MODIFY"),
                            "eventSource": "aws:dynamodb",
                            "eventSourceARN": arn,
                            "dynamodb": {
                                "SequenceNumber": sr.and_then(|s| s.sequence_number()).unwrap_or_default(),
                                "NewImage": sr.and_then(|s| s.new_image()).map(|m| {
                                    m.iter().map(|(k, v)| (k.clone(), to_ddb_json(v))).collect::<Map<_, _>>()
                                }).unwrap_or_default(),
                            },
                        })
                    })
                    .collect();
                if records.is_empty() {
                    its.insert(key, out.next_shard_iterator);
                    continue;
                }
                let n = records.len();
                let failed = self.deliver(json!({ "Records": records })).await?;
                if failed.is_empty() {
                    handled.extend(sequences);
                    its.insert(key, out.next_shard_iterator);
                    delivered += n;
                } else {
                    // like Lambda: retry the batch from the start (records before the failure were handled)
                    delivered += 1;
                }
            }
        }
        Ok(delivered)
    }

    /// One receive on every bound queue.
    pub async fn poll_queues(&self) -> Result<usize> {
        use aws_sdk_sqs::types::MessageSystemAttributeName;
        let mut delivered = 0;
        for url in self.bindings.queues.values() {
            let out = self
                .sqs
                .receive_message()
                .queue_url(url)
                .max_number_of_messages(10)
                .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
                .send()
                .await
                .map_err(e("ReceiveMessage"))?;
            let messages = out.messages();
            if messages.is_empty() {
                continue;
            }
            let name = url.rsplit('/').next().unwrap_or_default();
            let records: Vec<Value> = messages
                .iter()
                .map(|m| {
                    let count = m
                        .attributes()
                        .and_then(|a| a.get(&MessageSystemAttributeName::ApproximateReceiveCount))
                        .cloned()
                        .unwrap_or_else(|| "1".into());
                    json!({
                        "messageId": m.message_id().unwrap_or_default(),
                        "body": m.body().unwrap_or_default(),
                        "attributes": { "ApproximateReceiveCount": count },
                        "eventSource": "aws:sqs",
                        "eventSourceARN": format!("arn:aws:sqs:us-east-1:000000000000:{name}"),
                    })
                })
                .collect();
            let failed = self.deliver(json!({ "Records": records })).await?;
            for m in messages {
                let id = m.message_id().unwrap_or_default();
                let receipt = m.receipt_handle().unwrap_or_default();
                if failed.iter().any(|f| f == id) {
                    // make it visible again right away (Lambda waits for the visibility timeout)
                    let _ = self.sqs.change_message_visibility().queue_url(url).receipt_handle(receipt).visibility_timeout(0).send().await;
                } else {
                    self.sqs.delete_message().queue_url(url).receipt_handle(receipt).send().await.map_err(e("DeleteMessage"))?;
                }
            }
            delivered += messages.len();
        }
        Ok(delivered)
    }

    /// Delivers until streams and queues stay empty for `quiet` (stream records reach
    /// DynamoDB Streams asynchronously, so an empty poll right after a write proves nothing).
    pub async fn drain(&self) -> Result<()> {
        let quiet = std::time::Duration::from_millis(2500);
        let started = std::time::Instant::now();
        let mut last_activity = std::time::Instant::now();
        let (mut records, mut messages, mut polls) = (0, 0, 0);
        while started.elapsed() < std::time::Duration::from_secs(120) {
            let (r, m) = (self.poll_streams().await?, self.poll_queues().await?);
            (records, messages, polls) = (records + r, messages + m, polls + 1);
            if r + m > 0 {
                last_activity = std::time::Instant::now();
            } else if last_activity.elapsed() >= quiet {
                return Ok(());
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
        Err(Error::internal(format!(
            "drain did not settle within 2 minutes ({polls} polls delivered {records} stream records and {messages} messages)"
        )))
    }
}
