---
title: How it works
description: "The app crate, the deploy crate, the local runtime and the crates of Rondine."
---

- **App crate:** says *what* exists (endpoints, tables, buckets, queues, schedules) and how
  conflicts merge (`replicate = lww | none`).
- **Deploy crate:** says *where* it runs. It's a small binary the CLI builds and queries
  with `<binary> __rondine describe`.
- **`rondine start`:** generates a wrapper crate in `.rondine/build/local` that links
  the app with exactly one adapter, then runs one process per local region. Local data
  lives in `.rondine/local/<region>`.
- **Replication:** each region relays its own writes to its peers. Peers apply them
  last-writer-wins on a hybrid logical clock and never relay them again, so nothing loops.
  Change handlers only see local writes unless they opt in with `origin = any`.

## Building for Linux

Programs for Lambda are compiled for arm64, those for Azure Functions and Cloud Run for amd64. This works on macOS,
Linux and Windows, without Docker:

- `rondine` installs a Rust version of its own choice with `rustup`, so that everybody gets the same program from the
  same code. `RONDINE_BUILD_RUST=1.101.0` takes another version.
- Zig compiles and links C and C++. `rondine` downloads it once into your cache folder and checks it.
  `RONDINE_CACHE_DIR` names another folder.
- `RONDINE_BUILD=docker` builds in a container, for dependencies that need tools or libraries your computer doesn't
  have. `RONDINE_BUILD_IMAGE` names your own image for it. Docker is also used where Rust isn't from `rustup`.

Cloudflare Workers are compiled to WebAssembly.

## Crates

| Crate | What it is |
|---|---|
| `crates/rondine` | Core types, traits and limits. The only rondine dependency of app code. No provider SDKs, no web framework, no async runtime. |
| `crates/rondine-macros` | `#[derive(Entity, KeyPart, Bucket, Message)]`, `#[endpoint]`, `#[on_change]`, `#[on_message]`, `#[on_upload]`, `#[schedule]` |
| `crates/rondine-workflows` | Durable workflows, built only on what `crates/rondine` offers |
| `crates/rondine-jobs` | Long jobs in containers of their own, with files in and files out |
| `crates/rondine-models` | Language and embedding models, with the provider chosen per environment |
| `crates/rondine-sandbox` | Runs Python code that a language model wrote, with the app's tools and nothing else |
| `crates/rondine-mcp` | Tools of MCP servers for an app or a language model, and endpoints of an app as such tools |
| `crates/rondine-email` | Email, sent by the cloud the app runs in or by Cloudflare; kept locally instead of sent |
| `crates/rondine-local` | Local adapter: one process per region, SQLite and the filesystem, replication between local regions, chaos mode. In-memory mode for tests. |
| `crates/rondine-conformance` | Behaviour every adapter must show. A feature joins the core only when every adapter passes. |
| `crates/rondine-deploy` | Topology in Rust: targets, bindings to existing infrastructure, replication links, leaders, extensions |
| `crates/rondine-cli` | The `rondine` command |
| `crates/rondine-aws` | AWS adapter: Lambda, DynamoDB with streams, S3, SQS, EventBridge Scheduler, Secrets Manager; plus its provisioner |
| `crates/rondine-azure` | Azure adapter: Functions Flex Consumption (custom handler), Cosmos DB, Blob Storage, Storage Queues, timer triggers, Key Vault; plus its provisioner |
| `crates/rondine-cloudflare` | Cloudflare adapter: Workers (WASM), Durable Objects with SQLite (documents and change-feed outbox), D1 (indexes), R2, Queues, Cron Triggers; plus its provisioner |
| `crates/rondine-gcp` | GCP adapter: Cloud Run, Firestore (with an outbox for the change feed), Cloud Storage, Pub/Sub, Cloud Tasks, Cloud Scheduler, Secret Manager; plus its provisioner |
| `examples/chat`, `examples/chat-deploy` | Example app: a chat with a language model, with its web page |
| `examples/orders` | Example app: customers, orders, invoices, a queue consumer, a change handler and a cron job |
| `examples/orders-deploy` | Where the example runs: `dev`, `dev-multi`, `staging` and a three-cloud `prod` |
| `examples/shop`, `examples/billing`, `examples/shop-deploy` | Two apps in one project: shop calls billing |

## Contributing

`cargo test --workspace` needs no setup. The conformance suites skip themselves unless their
emulators are running; the comment at the top of each `crates/rondine-*/tests/conformance.rs`
shows how to start them. A feature joins the core only when every adapter passes.
Releases are described in [`RELEASING.md`](https://github.com/aaaristo/rondine/blob/main/RELEASING.md).

## License

Licensed under either the [Apache License 2.0](https://github.com/aaaristo/rondine/blob/main/LICENSE-APACHE) or the [MIT license](https://github.com/aaaristo/rondine/blob/main/LICENSE-MIT),
at your option. Unless you state otherwise, any contribution you submit is licensed the same way,
without additional terms.
