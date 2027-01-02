---
title: Google Cloud
description: "Deploy to Google Cloud: Cloud Run, Firestore, Cloud Storage and more."
---

## What runs where

| You declare | Google Cloud service |
|---|---|
| Endpoints | Cloud Run |
| Documents, change feed | Firestore |
| Files | Cloud Storage |
| Queues | Pub/Sub, Cloud Tasks |
| Cron | Cloud Scheduler |
| Secrets | Secret Manager |
| Fan-out | requests to itself |
| Long jobs | Cloud Run jobs |

Google builds a [function](https://docs.cloud.google.com/run/docs/functions/comparison) from source code and runs it on
Cloud Run. It doesn't offer that for Rust, so Rondine deploys the finished program to Cloud Run directly. It scales to
zero like a function.

## Target

```rust
gcp::target("gcp-us").project("my-project").region("us-central1")
```

The project is required.

| Setting | Meaning |
|---|---|
| `.service_account(email)` | Use this service account |
| `.cpu_idle(false)` | Bill instances for as long as they run |
| `.startup_cpu_boost(false)` | No extra CPU while instances start |
| `.keep_logs(30.days())` | How long the project keeps its logs, also those of other programs; 7 days otherwise |
| `.secret_ref(name, secret)` | Use an existing Secret Manager secret |
| `.bind::<Bucket>(..)` | Use an existing Cloud Storage bucket |

## Sign in and deploy

You need the `gcloud` CLI. The app is compiled for amd64 on your computer, [without Docker](/look-up/how-it-works/#building-for-linux).

```sh
rondine login test
rondine preview test
rondine up test
```

## Good to know

- Instances get CPU only while they work on requests, and more of it while they start. `.cpu_idle(false)` bills them for
  as long as they run instead, at a lower rate and without a fee per request, which can be cheaper for an app that is
  always busy.
- The apps of a Google Cloud project share one Firestore database `(default)`, except that each new app of a
  [project with several apps](/build/several-apps/) gets one of its own. Only `(default)` has a free quota.
- **Production:** Rondine never turns the database's deletion protection off.
- After `rondine down --delete-data`, apps with queues or calls to other apps need another environment name for about 7
  days, because Google Cloud keeps the names of deleted tasks queues that long.
- **Domains:** a domain mapping isn't recommended by Google for production, so there it is an error. Use
  `.behind_cloudflare()`. See [domains](/run/domains/).
- For some minutes after the first deployment, jobs can start late and pieces of a fan-out can wait, because new
  permissions take time to work everywhere.
- **Models** on Vertex AI need no key. **Email** is sent with Cloudflare Email Sending.
