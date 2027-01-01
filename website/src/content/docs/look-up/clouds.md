---
title: Differences between clouds
description: "The same behaviour everywhere, and the places where clouds differ."
---

The app code is the same on every cloud. These are the differences you can notice.

## Services

| You declare | AWS | Azure | Google Cloud | Cloudflare | Local |
|---|---|---|---|---|---|
| Endpoints | Lambda | Functions | Cloud Run | Workers | one process |
| Documents, change feed | DynamoDB | Cosmos DB | Firestore | Durable Objects, D1 | SQLite |
| Files | S3 | Blob Storage | Cloud Storage | R2 | filesystem |
| Queues | SQS | Storage Queues | Pub/Sub, Cloud Tasks | Queues | SQLite |
| Cron | EventBridge Scheduler | timer triggers | Cloud Scheduler | Cron Triggers | built in |
| Secrets | Secrets Manager | Key Vault | Secret Manager | Workers secrets | JSON file |
| Fan-out | Lambda, invoking itself | requests to itself | requests to itself | Durable Objects | tasks in one process |
| Long jobs | ECS on Fargate | Container Apps jobs | Cloud Run jobs | Containers | in the same process |

## Behaviour and settings

| | AWS | Azure | Google Cloud | Cloudflare |
|---|---|---|---|---|
| Memory | 128 to 10240 MB | 512, 2048 or 4096 MB | 512 to 32768 MB | always 128 MB |
| Logs are kept | forever | 90 days | 30 days | up to 7 days |
| Backups of tables | 1 to 35 days | 7 or 30 days | 7 days | history of up to 30 days |
| Restore | into a copy | into a copy | into a copy | in place, with `rollback` |
| Email sent by | Amazon SES | Cloudflare | Cloudflare | Cloudflare |
| Models without a key | Amazon Bedrock | Foundry, Azure OpenAI | Vertex AI | Workers AI |
| Own domain, CDN | CloudFront | no CDN without `.behind_cloudflare()` | no CDN without `.behind_cloudflare()` | yes |
| Architecture of job containers | arm64 | amd64 | amd64 | amd64 |

## Not the same everywhere

- **Private apps** on Azure are protected with function keys, or with an Entra ID app registration.
- **Public-only requests** on Cloudflare check only the address itself, not what its name leads to.
- **Slow answers** with a domain must start within 120 seconds on AWS and about 100 on Cloudflare.
- **Replication** between clouds isn't implemented.

## What isn't tested

The four adapters pass the same conformance suite on **local emulators**. Running that suite against real accounts is
still to do. Features were tried on real accounts as the [changelog](/look-up/changelog/) says for each one.
