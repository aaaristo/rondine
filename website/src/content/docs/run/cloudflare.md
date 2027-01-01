---
title: Cloudflare
description: "Deploy to Cloudflare: Workers, Durable Objects, D1, R2, Queues and Cron Triggers."
---

## What runs where

| You declare | Cloudflare service |
|---|---|
| Endpoints | Workers (WebAssembly) |
| Documents, change feed | Durable Objects, D1 |
| Files | R2 |
| Queues | Queues |
| Cron | Cron Triggers |
| Secrets | Workers secrets |
| Fan-out | Durable Objects |
| Long jobs | Containers |

## Target

```rust
cloudflare::target("cf-edge").account("0123456789abcdef0123456789abcdef")
```

`.bind::<Bucket>(..)` uses an existing R2 bucket.

## Sign in and deploy

The Worker is built on your computer, with tools that `rondine` installs under `.rondine/tools`. Docker is needed only
for long jobs.

```sh
rondine login test
rondine preview test
rondine up test
```

`rondine login` installs Cloudflare's CLI `cf` under `.rondine/tools`. Each command then has `cf` create an API token for
the target's account, with only the permissions Rondine needs, and deletes it at the end; it expires after an hour in any
case. When you sign in to `cf`, turn on the permission to create account API tokens; your role must be Super
Administrator or have the API Token Provisioning capability. Without that, or with Node.js older than 22.19, Rondine uses
a Wrangler login, which can't read stored logs for `rondine logs`.

In CI, set `CLOUDFLARE_API_TOKEN`, which always comes first.

## Good to know

- A Worker always has 128 MB of memory. There are no settings for memory or scaling.
- `rondine secret set` works after the first `rondine up`.
- **Restore** is different: [`rondine rollback`](/run/backups/) changes the live tables in place.
- **Long jobs** need the Workers Paid plan. An API token of your own needs the permission "Workers Containers Write".
- **Logs** are kept for up to 7 days.
- An answer must start within about 100 seconds, also for endpoints with a longer `timeout`.
- `ctx.fetch(..).public_only()` and added MCP servers check only the address itself, not what its name leads to.
- Programs in the [sandbox](/connect/sandbox/) with very large numbers end earlier.
