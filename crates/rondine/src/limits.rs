//! Portable limits: the strictest value across all targets, enforced everywhere.

use std::time::Duration;

/// How long a streaming response may last; then it ends and the client reconnects
/// (AWS Lambda's 15-minute function timeout, with margin for setup).
pub const MAX_STREAM_DURATION: Duration = Duration::from_secs(14 * 60);
/// Bytes in one streaming response (AWS Lambda response streaming limit).
pub const MAX_STREAM_BYTES: usize = 20 * 1024 * 1024;
/// An idle SSE stream gets a keep-alive comment this often (well under the idle
/// timeouts of Azure's and AWS's load balancers).
pub const SSE_KEEP_ALIVE: Duration = Duration::from_secs(15);
/// How long a scheduled run may take ([`crate::schedule::Tick::deadline`]).
pub const MAX_TICK_DURATION: Duration = Duration::from_secs(14 * 60);
/// Outbound request timeout when none is given.
pub const DEFAULT_FETCH_TIMEOUT: Duration = Duration::from_secs(10);
/// Longest outbound request timeout. Within a request, the endpoint's own timeout comes first.
pub const MAX_FETCH_TIMEOUT: Duration = MAX_RESPONSE_DEADLINE;
/// Largest outbound response body.
pub const MAX_FETCH_RESPONSE_BYTES: usize = 20 * 1024 * 1024;
/// Request and buffered response bodies (AWS Lambda synchronous payload limit).
pub const MAX_BODY_BYTES: usize = 6 * 1024 * 1024;
/// How long a request may take, unless its endpoint has a `timeout` (API Gateway / Workers CPU budget, with margin).
pub const RESPONSE_DEADLINE: Duration = Duration::from_secs(25);
/// The longest `timeout` of an endpoint (Azure ends a request after 230 seconds, with margin).
pub const MAX_RESPONSE_DEADLINE: Duration = Duration::from_secs(225);
/// Serialized document including its keys (DynamoDB item limit).
pub const MAX_DOC_BYTES: usize = 400 * 1024;
/// A partition key or sort key, in bytes (Cosmos DB `id` limit is 1023).
pub const MAX_KEY_BYTES: usize = 1023;
/// Operations in one atomic batch.
pub const MAX_BATCH_OPS: usize = 25;
/// Items per query page.
pub const MAX_QUERY_LIMIT: usize = 1000;
/// Items per query page when no limit is given.
pub const DEFAULT_QUERY_LIMIT: usize = 50;
/// How long a deleted document's tombstone is kept so the delete can replicate.
pub const TOMBSTONE_TTL: Duration = Duration::from_secs(7 * 24 * 3600);
/// `set` plus `add` operations in one patch (Cosmos DB allows 10 per partial update, and
/// adapters need room to update the document's metadata in the same call).
pub const MAX_PATCH_OPS: usize = 8;
/// Keys in one `get_many` (DynamoDB `BatchGetItem` limit).
pub const MAX_GET_MANY: usize = 100;
/// Read-modify-write attempts in `Table::update` before giving up.
pub const UPDATE_RETRIES: usize = 10;
/// Queue message body (Azure Storage Queues limit; Cloudflare Queues allow 128 KB).
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024;
/// Longest delivery delay for a queue message (SQS limit).
pub const MAX_MESSAGE_DELAY: Duration = Duration::from_secs(15 * 60);
/// Blob key length in bytes.
pub const MAX_BLOB_KEY_BYTES: usize = 1024;
/// Longest validity of a presigned URL (S3 SigV4 limit).
pub const MAX_PRESIGN_EXPIRY: Duration = Duration::from_secs(7 * 24 * 3600);
