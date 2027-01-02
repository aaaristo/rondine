---
title: Costs
description: "What can cost money. Rondine has not measured costs yet."
---

Rondine uses each cloud's serverless services, and you pay the cloud. **Costs have not been measured yet**: it is on the
[roadmap](https://github.com/aaaristo/rondine/blob/main/ROADMAP.md). This page only lists what the project says about
where money goes. Check your cloud's price pages.

## While nobody uses the app

| What | Cost |
|---|---|
| `always_on` instances | cost money all the time |
| Long jobs on Azure | the registry for the image costs a few dollars a month |
| A domain | depends on the cloud, see below |
| A restored copy of the tables | costs money until you delete it |
| Longer backups | cost more |

SQL databases and shared memory caches are not offered, because they aren't serverless on every cloud.

## While it is used

- **Logs on Azure:** you pay for the amount of logs.
- **Fan-out:** what a piece costs depends on the cloud.

| | What a piece of a fan-out costs |
|---|---|
| AWS | an invocation and its time, while the caller's time counts too |
| Azure, Google Cloud | a request, and the time the instance is active |
| Cloudflare | a Durable Object request, and 128 MB for as long as the object is active, also while it waits |

- **Job sessions:** a container costs money while it waits for a message, so choose a short idle time.

## Plans you may need

- Cloudflare: long jobs and email need the Workers Paid plan.
- Google Cloud: only the Firestore database `(default)` has a free quota.

## Domains

The [domain design](https://github.com/aaaristo/rondine/blob/main/docs/design/custom-domains.md#prices) lists prices as
they were on 2026-12-31. It says that some of them need checking.
