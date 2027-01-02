---
title: Environments and releases
description: "Environments and targets, releases, memory and scaling, and several clouds."
---

The deploy crate says where an app runs. An **environment** has one or more **targets**, each on one cloud. Commands take
the environment's name. Without one, `start`, `preview` and others use the one declared with `.default_env(..)`.

```rust
use rondine_deploy::{aws, local, prelude::*};

fn environments() -> Environments {
    Environments::new()
        .env("dev", Env::new().target(local::target()))
        .env("test", Env::new().target(aws::target("aws-test").account("123456789012").region("eu-west-1")))
        .default_env("dev")
}
```

## What an environment sets

| Setting | Meaning |
|---|---|
| `.target(..)`, `.targets(..)` | Where it runs |
| `.var(name, value)`, `.secret(name)` | Provides what the app declares, see [secrets](/run/secrets/) |
| `.production()` | Protects the data, see [backups](/run/backups/) |
| `.sign_in(..)` | The service that signs users in, see [sign-in](/connect/sign-in/) |
| `.allow_origins([..])` | Websites that may call the API, see [CORS](/connect/websites/#websites-on-another-address-cors) |
| `.private()` | Only apps that call this one reach it, see [calling apps](/build/calling-apps/) |
| `.log_level(..)`, `.telemetry(..)` | See [logs and metrics](/run/logs-and-metrics/) |

Every environment must provide the secrets that the app declares, and the variables that have no default. A production environment may not share an
account, subscription or project with another environment; Cloudflare accounts are the exception.

## Build once, deploy the same release everywhere

Every build is saved as a release in `.rondine/releases/<id>`: the programs, plus the tables, queues and other resources
described with them. `--artifact` deploys a saved release without building, so production gets exactly what you tested:

```sh
rondine build                          # prints the release id
rondine up staging --artifact <id>
rondine up prod --artifact <id>
```

`preview` prints the id too, to apply exactly what you reviewed. A release is a plain folder, so CI can pass it between
jobs and use `--artifact path/to/folder`; changed files are refused. Accounts, regions and variables always come from the
current deploy crate.

## Memory and scaling

Each target can size its function:

```rust
aws::target("aws").memory_mb(1024).max_instances(20).always_on(1)
```

| | AWS | Azure | Google Cloud | Cloudflare |
|---|---|---|---|---|
| `memory_mb` | 128 to 10240, default 512 | 512, 2048 or 4096, default 2048 | 512 to 32768, default 512 | always 128 |
| `max_instances` | yes | yes, default 100 | yes | no limit to set |
| `requests_per_instance` | always 1 | yes | yes, default 80 | Cloudflare decides |
| `always_on` | yes | yes | yes | not needed |

- `always_on` instances answer without a [start-up delay](/look-up/cold-starts/), and cost money also while nobody uses the app. On AWS they get
  an address of their own, which `rondine up` prints; the first one keeps working without them.
- Except on AWS, requests that run in the same instance share its memory. If one of them uses it up, the others fail too.
  A smaller `requests_per_instance` gives each request more room, and may need more instances.
- An app that needs more than 128 MB doesn't fit on Cloudflare. `rondine preview` reminds you, and an environment with
  both has to say `.memory_may_differ()`.

`rondine preview` shows what changes. A setting you remove goes back to the default.

## Several clouds in one environment

An environment can deploy to several clouds, and name the targets where `once_globally` schedules run with `.leader(..)`.
Copying data **between** clouds isn't implemented: replication works only between local regions today.
[`examples/orders-deploy`](https://github.com/aaaristo/rondine/blob/main/examples/orders-deploy/src/main.rs) declares a
three-cloud `prod` with replication links; those links don't copy data yet.
