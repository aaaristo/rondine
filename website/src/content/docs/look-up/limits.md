---
title: Limits
description: "The portable limits, enforced on every cloud and on your own computer."
---

<img class="diagram only-light" src="../../limits.svg" alt="Five overlapping circles for AWS, Google Cloud, Cloudflare, Azure and local, with Rondine in the middle where they all overlap" />
<img class="diagram only-dark" src="../../limits-dark.svg" alt="" />

Every cloud has its own limits. Rondine works in the area they share: for each limit it takes the
strictest value, and the core enforces it on every target. Your own machine has no such limits, but
`rondine start` applies them too, so you find out while developing and not after deploying.

| What | Limit | Set by |
|---|---|---|
| Request and buffered response bodies | 6 MB | AWS Lambda |
| Time to start a response | 25 s, or up to 225 s with `#[endpoint(GET "/report", timeout = 120)]` | Azure, with margin |
| Streaming response | 14 minutes, 20 MB | AWS Lambda |
| Scheduled run | 14 minutes | AWS Lambda, with margin |
| Document, including its keys | 400 KB | AWS DynamoDB |
| Partition or sort key | 1023 bytes | Azure Cosmos DB |
| Changes in one patch | 8 | Azure Cosmos DB, with margin |
| Keys in one `get_many` | 100 | AWS DynamoDB |
| Operations in one batch | 100, within one partition | AWS DynamoDB, Azure Cosmos DB |
| All documents of one batch | 2 MB, with their keys, their index entries and 0.5 KB of metadata each | Azure Cosmos DB |
| Queue message | 64 KB | Azure Storage Queues |
| Queue delivery delay | 15 minutes | AWS SQS |
| Upload in one request, with a presigned URL | 100 MB | Cloudflare, Free and Pro plans |
| Upload in parts | 10,000 parts of 5 to 95 MiB, so 927 GiB; 7 days | S3, Cloudflare |
| Presigned URL validity | 7 days; on AWS it can end earlier, with the temporary credentials of the function | AWS S3 |
| Upload for somebody else | 100 parts, so 9500 MiB | Rondine |
| Fan-out | 500 pieces, 32 at once; 1 MiB for each input and each answer | Cloudflare Free, AWS Lambda |
| Outbound HTTP | 225 s timeout (10 s default), 20 MB responses | Rondine |

**When a cloud service is busy** (such as HTTP 429), Rondine asks it again, with pauses that grow and are partly
random. This holds for tables, files, queues, secrets, refused pieces of a fan-out, and on AWS for calls to other apps
that didn't start. It takes about 3 seconds at most, or longer if the service says so; then your handler gets
`ErrorKind::Unavailable`. A write that may have happened, although its answer got lost, is only repeated if that changes
nothing. An overloaded partition on Cloudflare is not asked again, because that would make it worse. `ctx.fetch` never
repeats a request: only you know whether that's safe.

An instance can handle several messages of a queue at the same time (up to 10 on AWS and Cloudflare, 16 on
Azure and locally), so handlers share its memory.

Schedules use 5-field cron in UTC, and idle SSE streams get a keep-alive every 15 s. All values are in
`crates/rondine/src/limits.rs`.

## More values from the code

| What | Value |
|---|---|
| Items in a query page | 50 by default, 1000 at most |
| Attempts of `update` before it gives up | 10 |
| A message, change or new file may keep its handler busy | 9 minutes |
| Key of a file | 1024 bytes |

[`limits.rs`](https://github.com/aaaristo/rondine/blob/main/crates/rondine/src/limits.rs) has them all. Features with
their own limits say so on their pages: [workflows](/build/workflows/), [long jobs](/build/long-jobs/),
[email](/connect/email/), [sandbox](/connect/sandbox/) and [calling apps](/build/calling-apps/).
