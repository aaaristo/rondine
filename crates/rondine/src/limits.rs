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
/// Operations in one atomic batch (DynamoDB and Cosmos DB).
pub const MAX_BATCH_OPS: usize = 100;
/// All documents of one atomic batch as they are stored, with their keys and index entries (Cosmos DB takes
/// requests of 2 MiB). See [`crate::store::BatchSize`].
pub const MAX_BATCH_BYTES: usize = 2_000_000;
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
/// The smallest part of an upload, except the last one (S3, Cloud Storage and R2).
pub const MIN_PART_BYTES: u64 = 5 * 1024 * 1024;
/// The largest part: Cloudflare takes requests of up to 100 MB on its Free and Pro plans.
pub const MAX_PART_BYTES: u64 = 95 * 1024 * 1024;
/// Parts in one upload (S3, Cloud Storage and R2).
pub const MAX_PARTS: u32 = 10_000;
/// Parts in an upload that somebody else finishes: every part is a link.
pub const MAX_HANDED_PARTS: u32 = 100;
/// The largest file, about 927 GiB: [`MAX_PARTS`] of [`MAX_PART_BYTES`].
pub const MAX_UPLOAD_BYTES: u64 = MAX_PARTS as u64 * MAX_PART_BYTES;
/// How long an upload in parts can take before the cloud deletes its parts.
pub const UPLOAD_TTL: Duration = Duration::from_secs(7 * 24 * 3600);
/// How long a message, a change or a new file may keep its handler busy before it counts as failed (Pub/Sub waits
/// 10 minutes, with margin).
pub const MAX_DELIVERY_DURATION: Duration = Duration::from_secs(9 * 60);
/// Pieces of one fan-out that run at once when it doesn't say.
pub const DEFAULT_CONCURRENCY: usize = 8;
/// The most pieces of one fan-out that run at once.
pub const MAX_CONCURRENCY: usize = 32;
/// Inputs in one fan-out (a request may do 1000 operations on Cloudflare's Free plan, with margin for the app's own).
pub const MAX_PIECES: usize = 500;
/// The input and the answer of one piece, each as JSON (AWS Lambda takes 6 MB, and quotes in it count twice).
pub const MAX_PIECE_BYTES: usize = 1024 * 1024;
/// Longest validity of a presigned URL (S3 SigV4 limit).
pub const MAX_PRESIGN_EXPIRY: Duration = Duration::from_secs(7 * 24 * 3600);
