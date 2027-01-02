<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/aaaristo/rondine/main/assets/logo/rondine-logo-dark.svg">
  <img src="https://raw.githubusercontent.com/aaaristo/rondine/main/assets/logo/rondine-logo.svg" alt="Rondine" width="320">
</picture>

# Rondine

**Backends your agent can build once, and any cloud can run.**

Write a backend once in Rust. Run it on AWS, Azure, Google Cloud, Cloudflare or your laptop.

Serverless is simple until you need to know how each cloud does it. Rondine gives you one set of building blocks
with the same behaviour and the same limits everywhere, so you learn it once. Where clouds really differ, it tells
you what to do.

Your app declares HTTP endpoints, JSON documents, files, queues and cron jobs against one API.
Rondine runs them on each cloud's own serverless services. App code never names a provider,
and everything runs locally with no cloud account and no containers.

```rust
use rondine::prelude::*;

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "notes", partition_key = owner, sort_key = id)]
pub struct Note {
    pub owner: String,
    pub id: Ulid,
    pub text: String,
}

#[derive(Deserialize)]
pub struct NewNote {
    pub text: String,
}

#[endpoint(POST "/notes/{owner}")]
pub async fn add_note(ctx: Ctx, Path(owner): Path<String>, Json(req): Json<NewNote>) -> ApiResult<Created<Note>> {
    let note = Note { owner, id: ctx.ulid(), text: req.text };
    ctx.table::<Note>().insert(&note).await?;
    Ok(Created(note))
}

pub fn app() -> App {
    App::new("notes").endpoints(endpoints![add_note]).tables(tables![Note])
}
```

> **Status: early.** All four cloud adapters pass the same conformance suite on local emulators,
> and the example app has been deployed to a real account on each of them. An environment can
> deploy to several clouds, but copying data *between* clouds isn't implemented: replication works only
> between local regions today. The API can still change. See the
> [roadmap](https://github.com/aaaristo/rondine/blob/main/ROADMAP.md) for what comes next.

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

On Google Cloud, functions and Cloud Run are the same service: Google builds a
[function](https://docs.cloud.google.com/run/docs/functions/comparison) from source code and runs it on Cloud Run. It
doesn't offer that for Rust, so Rondine deploys the finished program to Cloud Run directly. It scales to zero like a function.

## Get started

You need [Rust](https://rustup.rs) 1.94.1 or newer. Install the `rondine` command on macOS or Linux:

```sh
curl -fsSL https://github.com/aaaristo/rondine/releases/latest/download/install.sh | sh
```

It goes to `~/.local/bin`. On Windows, download it from the [newest release](https://github.com/aaaristo/rondine/releases/latest), or use
`cargo binstall rondine-cli`. `cargo install rondine-cli --locked` compiles it instead, on every system, which takes some minutes.

```sh
rondine init my-app
cd my-app
rondine start          # http://127.0.0.1:8700, rebuilds when files change
rondine test           # runs in-process, no network
```

```sh
curl -X POST localhost:8700/notes/ada -H 'content-type: application/json' -d '{"text":"hello"}'
curl localhost:8700/notes/ada
```

`rondine init` creates two crates:

- **`app`** says *what* exists: endpoints, tables, buckets, queues, schedules. It depends only on
  `rondine` and `serde`.
- **`deploy`** says *where* it runs: environments, accounts and regions, also in Rust.

## Building with an AI coding agent

[`AGENTS.md`](https://github.com/aaaristo/rondine/blob/main/AGENTS.md) is written for coding agents: the rules, the whole API on one page, a
tested example, and the mistakes to avoid. Many agents read a file with that name automatically.
Copy it into your own app, or paste this prompt:

> Build this app with Rondine. First read
> https://raw.githubusercontent.com/aaaristo/rondine/main/AGENTS.md and follow it. Put all app code
> in the `app` crate, add tests using `LocalRuntime`, and make `rondine test` and
> `rondine describe` pass. Don't run `rondine up` or `rondine down`.

It suits agents because wrong keys, routes and field names fail to compile, portable limits are
enforced locally, and tests need no cloud account.

## Commands

| Command | What it does |
|---|---|
| `rondine init <dir>` | Creates an app crate and a deploy crate |
| `rondine start [--env <env>] [--chaos]` | Runs locally; `--chaos` adds duplicate and delayed deliveries |
| `rondine test` | Runs the workspace tests |
| `rondine describe [--json]` | Shows resources, environments and problems |
| `rondine login <env>` | Signs in to every account the environment uses and verifies them |
| `rondine secret set <env> <NAME>` | Stores a secret value, read from stdin |
| `rondine build [env]` | Builds a release to deploy later; touches no cloud |
| `rondine preview <env> [--artifact <id>]` | Builds and shows what would change; changes nothing |
| `rondine up <env> [--artifact <id>]` | Shows the changes, asks, then applies them |
| `rondine status <env>` | Shows what is deployed |
| `rondine metrics <env> [--since 2h]` | Shows runs, failures, durations and queues, as each cloud measures them |
| `rondine logs <env> [--since 2h] [--level error] [--trace <id>] [--run <id>] [--follow]` | Shows the log lines of every target, in order of time |
| `rondine jobs list <env>` | Shows the runs of long jobs; `show`, `again`, `cancel` and `clean` work on one |
| `rondine workflows list <env>` | Shows the runs of durable workflows; `show`, `pause`, `resume`, `retry` and `cancel` work on one |
| `rondine restore <env> --to "2026-12-28 14:00"` | Restores the tables, as they were then (UTC), into a new copy |
| `rondine repoint <env> --data <copy>` | Makes the app use a restored copy; `--data original` goes back |
| `rondine rollback <env> --to "2026-12-28 14:00"` | Cloudflare: takes the live tables back in place; `--undo` reverses it |
| `rondine down <env> [--delete-data]` | Removes the deployment; data is kept unless you ask |

In a project with [several apps](#several-apps-in-one-project), each command is for all of them, or for one with `--app <name>`.

## Deploying

Add an environment to `deploy/src/main.rs`:

```rust
use rondine_deploy::{aws, local, prelude::*};

fn environments() -> Environments {
    Environments::new()
        .env("dev", Env::new().target(local::target()))
        .env("test", Env::new().target(aws::target("aws-test").account("123456789012").region("eu-west-1")))
        .default_env("dev")
}
```

Then run `rondine login test`, `rondine preview test` and `rondine up test`.
`azure::target`, `gcp::target` and `cloudflare::target` work the same way; see
[`examples/orders-deploy`](https://github.com/aaaristo/rondine/blob/main/examples/orders-deploy/src/main.rs).

Deploying reads the target account and applies only the differences. There is no state
file: deterministic names and `rondine:*` tags on every resource are the state. The
binaries are compiled for Linux (arm64 for Lambda, amd64 for Azure Functions and Cloud Run) on your computer, without
Docker. For this, `rondine` installs a Rust version of its own choice with `rustup`, and downloads Zig, which compiles
and links C and C++, into your cache folder. Cloudflare Workers are built to WASM with tools installed under
`.rondine/tools`. Sign-in uses
each provider's own tool (`aws login` or `aws sso login`, `az login`, `gcloud auth login`, `cf auth login`).

For Cloudflare, `rondine login` installs its CLI `cf` under `.rondine/tools`. Each command then has `cf` create an
API token for the target's account, with only the permissions Rondine needs, and deletes it at the end; it expires
after an hour in any case. When you sign in to `cf`, turn on the permission to create account API tokens; your role
must be Super Administrator or have the API Token Provisioning capability. Without that, or with Node.js older than 22.19, Rondine uses a Wrangler login, which can't read stored
logs for `rondine logs`. In CI, set `CLOUDFLARE_API_TOKEN`, which always comes first.

Some variables for special cases: `RONDINE_BUILD_RUST=1.101.0` takes another Rust version, `RONDINE_CACHE_DIR` another
folder for Zig. `RONDINE_BUILD=docker` builds in a container, for dependencies that need tools or libraries your computer
doesn't have; `RONDINE_BUILD_IMAGE` names your own image for it. Docker is also used where Rust isn't from `rustup`.

### Build once, deploy the same release everywhere

Every build is saved as a release in `.rondine/releases/<id>`: the programs, plus the tables,
queues and other resources described with them. `--artifact` deploys a saved release without
building, so production gets exactly what you tested:

```sh
rondine build                          # prints the release id
rondine up staging --artifact <id>
rondine up prod --artifact <id>
```

`preview` prints the id too, to apply exactly what you reviewed. A release is a plain folder, so
CI can pass it between jobs and use `--artifact path/to/folder`; changed files are refused.
Accounts, regions and variables always come from the current deploy crate.

### Memory and scaling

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

- `always_on` instances answer without a start-up delay, and cost money also while nobody uses the app. On AWS
  they get an address of their own, which `rondine up` prints; the first one keeps working without them.
- On AWS, `max_instances` reserves them for this app, and AWS refuses if too few remain for other functions.
  New accounts have a limit of 10, which leaves nothing for `max_instances` or `always_on`: ask for more
  "Concurrent executions" of Lambda in Service Quotas first. `rondine preview` checks it.
- On Google Cloud, instances get CPU only while they work on requests, and more of it while they start.
  `.cpu_idle(false)` bills them for as long as they run instead, at a lower rate and without a fee per request, which
  can be cheaper for an app that is always busy. `.startup_cpu_boost(false)` turns the extra CPU off.
- Except on AWS, requests that run in the same instance share its memory. If one of them uses it up, the others fail
  too. A smaller `requests_per_instance` gives each request more room, and may need more instances.
- An app that needs more than 128 MB doesn't fit on Cloudflare. `rondine preview` reminds you, and an
  environment with both has to say `.memory_may_differ()`.

`rondine preview` shows what changes. A setting you remove goes back to the default.

Without `always_on`, the first request after a pause waits for a cold start. The extra time we measured with Rondine
0.0.17, as the median of 19 to 28 cold starts:

| | AWS | Azure | Google Cloud | Cloudflare |
|---|---|---|---|---|
| App with one endpoint | 0.33 s | 1.25 s | 0.33 s | 0.01 s |
| With sign-in and a document read and written | 0.64 s | 1.67 s | 0.48 s | 0.20 s |

[How we measured, and a script to repeat it](https://aaaristo.github.io/rondine/look-up/cold-starts/).

### Your own domain

```rust
aws::target("aws").account("123456789012").region("eu-west-1").domain("app.example.com")
gcp::target("gcp").project("my-project").region("europe-west1").domain("app.example.com").behind_cloudflare()
```

**This is new.** It was tested on real accounts on all four clouds. The
[design](https://github.com/aaaristo/rondine/blob/main/docs/design/custom-domains.md) lists what still has to be tested,
and the prices.

| Target | What `.domain(..)` sets up | CDN |
|---|---|---|
| AWS | CloudFront | Yes |
| Azure | The hostname and a free certificate on the function app; subdomains only | No |
| Google Cloud | A domain mapping, which Google doesn't recommend for production, so there it is an error | No |
| Azure or Google Cloud, with `.behind_cloudflare()` | A small generated Worker in your Cloudflare account, which has the domain | Yes |
| Cloudflare | A Custom Domain on the app's Worker | Yes |

- **DNS:** `rondine preview` prints the records. If the zone is in the same account, `rondine up` adds them and never
  replaces one that is there. Otherwise add them yourself and run `rondine up` again, until it says that the domain works.
- **Caching:** the CDN keeps only what the app allows with a `cache-control` header. Answers without one get `no-store`.
  Cookies don't matter to the CDN, so an answer that depends on one needs `private`.
- **The cloud's own address** stops working for visitors once the domain works, if there is a CDN on AWS, Azure or Google
  Cloud. The CDN adds a secret header, and the app refuses requests without it. On Azure and Google Cloud that includes
  calls from your other Rondine apps: let them use the domain, with `callee_url`.
- **Slow answers:** an answer must start within 120 seconds on AWS, and within 100 on Cloudflare or behind it, also for
  endpoints with a longer `timeout`. Send a stream, or start a job.
- **AWS login:** ACM refuses a certificate to credentials from `aws login`, even for an administrator. To set up a domain, use
  a profile with a role that you assume.
- **Cloudflare login:** Rondine finds the account by the zone. If you use `cf`, add `.cloudflare_account("…")`.

### Deleting the data

`rondine down <env> --delete-data` also deletes tables, buckets, queues and secrets that an earlier version of the app
declared, and names them before it asks. On Cloudflare, and for collections in a Firestore database that apps share, a
name alone doesn't prove whose data it is: there it only lists them, and you delete them yourself.

### Production data

Mark an environment with `Env::new().production()` and Rondine protects its data:

- `rondine down --delete-data` refuses, even with `--yes`. The lock is stored in the cloud, so removing
  the mark doesn't take it off. To delete the data after all, add `.allow_data_deletion()`, run
  `rondine up`, then type the environment's name when `down` asks.
- The cloud's own deletion protection is on for tables on AWS, for the Cosmos DB and storage accounts on
  Azure, and for the Firestore database on Google Cloud.
- Tables can be restored to any minute of the last 7 days, and deleted or overwritten files are kept as
  long. `.backups(35.days())` changes that, also outside production, and `.no_backups()` turns it off.
  AWS offers 1 to 35 days, Azure 7 or 30, Google Cloud 7.

Restoring takes two steps, so you can look at the copy before users see it:

```sh
rondine restore prod --to "2026-12-28 14:00"   # new copy: r2612281400; the app doesn't notice
rondine repoint prod --data r2612281400        # the app uses the copy
rondine repoint prod --data original           # and back
```

What is written between the two steps stays in the tables the app used before. No data is merged, and
change handlers don't run again for restored rows. Later `rondine up`s keep using the copy. Files aren't
part of a restore: bring single ones back with the cloud's own tools.

**Cloudflare** can't restore into a copy, so there it is one command that changes the live tables:

```sh
rondine rollback prod --to "2026-12-28 14:00"  # up to 30 days back
rondine rollback prod --undo                   # as it was before
```

The app is paused while it runs: requests get a 503, queue messages wait, and schedules are skipped. If
it stops halfway the app stays paused; run the same command again to continue, or `--undo`. Cloudflare
always keeps this history, whatever `.backups()` says, but has no backups of files.

**On Azure**, continuous
backups can't be turned off again. **On Google Cloud** the apps of a project share one database, so a
copy has the tables of all of them, and Rondine never turns its protection off.

## Example app

[`examples/orders`](https://github.com/aaaristo/rondine/blob/main/examples/orders) has customers, orders, invoices, a queue consumer, a change
handler and a cron job. Run `rondine start --deploy orders-deploy` in a clone of this repository, then:

```sh
curl -X POST localhost:8700/customers -H 'content-type: application/json' \
     -d '{"id":"c1","email":"c1@example.com","name":"Ada"}'
curl -X POST localhost:8700/customers/c1/orders -H 'content-type: application/json' \
     -d '{"items":[{"sku":"widget","quantity":2,"unit_price_cents":1250}]}'
curl -X POST localhost:8700/customers/c1/orders/<id>/pay   # renders the invoice in the background
curl -L localhost:8700/customers/c1/orders/<id>/invoice    # redirects to a presigned URL
curl -N localhost:8700/customers/c1/orders/<id>/events     # live status as Server-Sent Events
```

[`examples/chat`](https://github.com/aaaristo/rondine/blob/main/examples/chat) is a small web page to chat with a
[language model](#language-models). It needs an API key from Anthropic:

```sh
rondine --deploy chat-deploy secret set dev MODEL_KEY < my-key
rondine start --deploy chat-deploy                # then open http://localhost:8700
```

## Streaming responses

An endpoint can return Server-Sent Events, or any body as a stream of chunks. Each target
delivers chunks to the client as they're written: Lambda function URLs in streaming mode,
the Azure Functions host as a reverse proxy, Cloud Run, Workers, and the local server.

```rust
#[endpoint(GET "/ticks")]
pub async fn ticks(ctx: Ctx, last: LastEventId) -> Sse<impl Stream<Item = Event>> {
    let start = last.0.and_then(|id| id.parse().ok()).unwrap_or(0u64);
    Sse::new(rondine::stream::unfold(start, move |n| {
        let ctx = ctx.clone();
        async move {
            ctx.sleep(std::time::Duration::from_secs(1)).await;
            Some((Event::data(format!("tick {n}")).id(n.to_string()), n + 1))
        }
    }))
}
```

The response must start within the 25 s deadline; the body can then keep flowing. A stream
ends after 14 minutes, and SSE clients reconnect on their own with `Last-Event-ID`. Idle SSE
streams get a keep-alive comment every 15 s. For raw chunks, return
`RawResponse::new(StatusCode::OK).with_body(Body::stream(chunks))`.

## Updating fields without a read

`patch` changes fields on the server, atomically, with optional conditions. Counters never
lose an update, however many writers there are.

```rust
let doc = ctx.table::<Account>()
    .patch(&Account::key(&id))
    .when(field!(Account::status).eq(&Status::Active))   // else PreconditionFailed
    .add(field!(Account::credits), -5)
    .set(field!(Account::last_charge_at), &ctx.now())
    .await?;                                             // the new version
```

`.or_insert(&value)` creates the document first if it's missing. Fields that are part of a key,
an index or the TTL can't be patched (use `update` for those).

## Several changes at once

A batch changes up to 100 documents of one partition, 2 MB in all. All of its operations happen, or none.
An enum puts several kinds of documents in one table, so one batch can change them together:

```rust
#[derive(Entity, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[entity(table = "bank", partition_key = bank, sort_key = id)]
pub enum Bank {
    Account { bank: BankId, id: AccountId, balance: i64 },
    Transfer { bank: BankId, id: TransferId, from: AccountId, to: AccountId, amount: i64 },
}

ctx.table::<Bank>().batch(Bank::partition(&bank))
    .patch(&Bank::account_key(&bank, &from), |p| {
        p.when(field!(Bank::Account.balance).ge(&50)).add(field!(Bank::Account.balance), -50)
    })
    .patch(&Bank::account_key(&bank, &to), |p| p.add(field!(Bank::Account.balance), 50))
    .insert(&transfer)
    .commit()
    .await?;                    // PreconditionFailed, and nothing changed, below 50
```

A batch also has `put`, `replace`, `delete`, and `delete_unchanged(&doc)`, which fails if someone
changed the document since it was read. Each document can be in a batch once. To list one kind,
query the partition with `.sort_key(Bank::account_keys())`. The sort key in the table starts with
the kind's serialized name, so renaming a kind changes its keys.

## Encrypted fields

For values that only the app may read, such as a customer's access token:

```rust
#[derive(Entity, Serialize, Deserialize)]
#[entity(table = "connections", partition_key = customer)]
pub struct Connection {
    pub customer: CustomerId,
    pub token: Encrypted<String>,       // any type; Option<Encrypted<..>> works too
}

let c = Connection { customer, token: token.into() };
ctx.table::<Connection>().put(&c).await?;
let c = ctx.table::<Connection>().get(&key).await?.or_not_found()?;
call_them(c.token.expose()).await?;
```

Tables, backups and logs only have the ciphertext, and a copy of it works nowhere else. An encrypted
field can't be part of a key or an index, a condition can't compare it, and it can't be part of a
response: that is an error instead of a leak. An existing field can become encrypted: what is stored
already stays readable, and is encrypted the next time its document is written.

`rondine up` creates the key in the cloud's secret store, and gives the same one to all targets of an
environment. **Without the key the values are lost, also those in backups.** `rondine down` keeps it, and
`down --delete-data` deletes it with the data, which `.production()` locks. For a new key, add
`.encryption_keys(2)` to the environment: values written from then on use it, and the old one stays
for those from before. `rondine start` uses a fixed key that is not secret.

## Large files

A phone that uploads a long video can lose its connection. Uploaded in parts, it goes on where it
stopped, and a part that failed is repeated alone:

```rust
// POST /videos: start, and remember whose upload it is
let upload = ctx.bucket::<Videos>().upload("holiday.mov").size(bytes).start().await?;
uploads.insert(&Pending { id, user, upload: upload.reference().clone() }).await?;

// GET /videos/{id}/parts/{n}: a link for one part, straight to the bucket
let upload = ctx.bucket::<Videos>().resume_upload(&pending.upload)?;
let link = upload.presign_part(n, 1.hours()).await?;

// GET /videos/{id}: the parts the bucket has, not the ones the client believes it sent
let arrived = upload.parts().await?;

// POST /videos/{id}/complete: now the file exists
let video: BlobRef = upload.complete().await?;
```

The client cuts the file into pieces of `upload.part_size()` bytes and sends each one with its link, in any
order and several at the same time. `complete` fails if a part is missing or has the wrong size, so
nobody ever reads half a file. Uploads that nobody completes are deleted after 7 days.

A handler that writes a large file itself needs the memory of one part only:

```rust
let mut out = ctx.bucket::<Exports>().writer("orders.jsonl");
out.write(&line).await?;                // as often as needed
let file: BlobRef = out.finish().await?;
```

## When a file arrives

A handler can run for every new file in a bucket, however it got there: written by the app, through a
presigned link, in parts, or with the cloud's own tools:

```rust
#[on_upload(Photos, prefix = "raw/")]
async fn shrink(ctx: Ctx, file: BlobRef) -> Result<()> {
    let photo = ctx.bucket::<Photos>().get(&file).await?;
    ctx.bucket::<Photos>().put(file.key.replace("raw/", "small/"), smaller(photo.bytes)?).await?;
    Ok(())
}

App::new("album").bucket::<Photos>().on_upload(shrink)
```

`rondine up` makes the bucket report its new files to a queue of the app, so they are handled like messages:
at least once and in any order. A file whose handler fails is tried 5 times, and then its message goes to the
dead-letter queue. A few things to know:

- A file uploaded in parts arrives once, when it is complete.
- A handler that writes into the prefix it watches starts itself again, for ever. Write somewhere else.
- By the time the handler runs, the file may have been replaced or deleted. It gets what is there now.
- Files that were there before the handler was deployed don't count as new.
- Two handlers can't watch the same files: their prefixes in a bucket must not overlap.

## More building blocks

- `table.get_many(&keys)`: up to 100 documents in one call, in order.
- `bucket.head(key)`, `bucket.get_range(key, 0..4096)`, `bucket.get_last(key, 1024)`; presigned
  GETs honour `Range` too.
- `ctx.fetch(Method::POST, url).json(&body).await?`: outbound HTTP that also works on Workers. Add `.public_only()` if
  a user entered the address, so that it can't lead into the cloud's own network.
  In tests, `LocalRuntime::builder(app).fetch_handler(..)` answers instead of the network.
- `Env::new().allow_origins(["https://app.acme.com"])` in the deploy crate: lets a website call the
  API from a browser (CORS) and use presigned URLs, on every target.
- `tick.deadline` / `tick.time_left(ctx.now())`: a scheduled run has 14 minutes on every target.

## Websites

Serve a web app from the same address as its API, so it needs no CORS. Name its build folder in the
deploy crate:

```rust
Environments::new().assets("web/dist")
```

`rondine build` and `rondine up` put the files in the release, next to the program that goes with
them. Run the web app's own build first (`npm run build`). `rondine start` serves the folder too.

- Endpoints come first, so give them a common prefix such as `/api`.
- A page the folder doesn't have shows `index.html`, for apps that do their own routing. If there is
  a `404.html`, that is shown instead. Scripts that call a wrong API path still get a 404.
- Files with a hash in their name (`index-BX3k9aZ1.js`) are cached for a year; for all others the
  browser asks whether they changed.
- Files of earlier versions stay available, so a tab that is still open keeps working.
- Everyone can read the files. Hidden ones (`.env`) are left out, and one file can have up to 6 MB.

The app itself sends the files, from a private bucket, uncompressed except on Cloudflare.

## User sign-in

An endpoint that takes a `User` knows who is calling:

```rust
#[endpoint(GET "/my/notes")]
async fn my_notes(ctx: Ctx, user: User) -> ApiResult<Json<Page<Note>>> {
    let page = ctx.table::<Note>().query(Note::partition(&user.id().to_owned())).await?;
    Ok(Json(page.map(Doc::into_inner)))
}
```

An OpenID Connect service (Auth0, Entra ID, Keycloak, ...) keeps the accounts and passwords, shows the sign-in page
and issues tokens. Rondine only checks them, the same way on every cloud. The deploy crate names the service for each environment:

```rust
Env::new().sign_in(oidc("https://issuer").audience("shop-api"))
```

- Clients send the token as `Authorization: Bearer <token>`. Without a valid one the answer is 401.
- With `Option<User>`, a request without a token gets `None`. An invalid or expired token is still a 401.
- `user.id()` never changes for a user; `user.claim::<String>("email")` reads what else the token says.
- **What a user may do is up to your app.** Endpoints without a `User` are open to everyone.
- Tokens must be JWTs signed with RS256 or ES256, for exactly this issuer and audience.
- A token works until it expires, even if the user signs out before, so let the service issue short-lived ones.

Without `.sign_in(..)`, a local environment has test users, and `rondine start` hands out their tokens:

```sh
TOKEN=$(curl -X POST localhost:8700/_rondine/test-token -d '{"sub":"ada","email":"ada@example.com"}')
curl localhost:8700/my/notes -H "Authorization: Bearer $TOKEN"
```

The answer is the token and nothing else, as plain text.

In tests, use `RawRequest::get("/my/notes").bearer(&rt.test_token("ada"))`. Test users don't exist in the cloud. The
details are in [`sign-in.md`](https://github.com/aaaristo/rondine/blob/main/docs/design/sign-in.md).

## Calling another app

One Rondine app can call the endpoints of another. The caller declares it by name:

```rust
App::new("orders").calls("billing")

// wait for the answer
let invoice: Invoice = ctx.app("billing").post("/invoices").json(&order).await?.error_for_status()?.json()?;

// or send it and go on; Rondine retries until billing answers with a success status
ctx.app("billing").post("/invoices").json(&order).send_later().await?;
```

The cloud checks who is calling, so your apps need no shared secret, and the called app can be off the
internet: `Env::new().private()`. By default `billing` is looked up in the environment and target
with the caller's names; the deploy crate can say otherwise:

```rust
Env::new().callee("billing", callee("prod", "aws-main"))            // same account and region
Env::new().callee("billing", callee_url("http://localhost:8701"))   // for `rondine start`
```

- A call sent later can arrive more than once. Its `rondine-call-id` header is the same each time.
  After 5 failed attempts it goes to the dead-letter queue. It can have up to 64 KB.
- An answer to a waiting call can have up to 6 MB, or about 4.5 MB on AWS if it isn't text. Put
  larger files in a bucket and return a presigned link.
- Deploy the called app first. On Azure, Google Cloud and Cloudflare `rondine up` insists on it. In
  [one project](#several-apps-in-one-project) this happens by itself.

**On Azure** a private app asks for a function key. Every caller gets its own, which `rondine up`
creates and keeps in the caller's Key Vault. To replace one, delete it on the called function app
and run `rondine up` for the caller. To use Entra ID identities instead of keys, protect the called
app with an app registration:

```rust
Env::new().private().target(azure::target("azure-eu").app_registration("billing"))
```

`rondine up` looks for a registration with the Application ID URI `api://<tenant ID>/billing` and
creates it if there is none. If you may not create one, an administrator can do it once, with its
enterprise application; or pass the client ID of an existing one. Deploy the callers again after
switching. Such an app accepts about 13 callers, and calls to it can't carry an `authorization`
header of their own.

In tests, `LocalRuntime::builder(orders).called_app("billing", billing_runtime)` connects two apps.

### On behalf of a user

If an endpoint of billing takes a `User`, orders can call it for the user it is working for:

```rust
#[endpoint(POST "/orders")]
async fn order(ctx: Ctx, user: User, Json(order): Json<NewOrder>) -> ApiResult<Created<Invoice>> {
    let res = ctx.app("billing").on_behalf_of(&user).post("/invoices").json(&order).await?;
    Ok(Created(res.error_for_status()?.json()?))
}
```

Billing checks which app calls, and its own `.sign_in(..)` checks for which user. So billing has to be `.private()`. Orders never forwards
the user's token: the sign-in service exchanges it for one that is only for billing. Say how in the deploy crate of orders:

```rust
// OAuth 2.0 Token Exchange (RFC 8693): Keycloak and others
oidc("https://id.acme.com/realms/shop").audience("orders-api")
    .exchange(token_exchange("orders-api", "ORDERS_CLIENT_SECRET").app("billing", "billing-api"))

// Microsoft Entra ID has its own way, and wants a scope instead of the audience
oidc("https://login.microsoftonline.com/<tenant>/v2.0").audience("<client ID of orders>")
    .exchange(entra_on_behalf_of("<client ID of orders>", "ORDERS_CLIENT_SECRET").app("billing", "api://<client ID of billing>/.default"))
```

- Set the client's password with `rondine secret set prod ORDERS_CLIENT_SECRET`. On Azure and Cloudflare this needs the first `rondine up`.
- Keycloak needs version 26.2, "Standard token exchange" turned on for the client of orders, and an audience mapper for billing there.
- With Entra ID, `user.id()` is different in every app. Use `user.claim::<String>("oid")` to recognise a user in both.
- `PreconditionFailed` means that the user has to sign in again.
- It doesn't work with `.send_later()` yet, because the token could expire in the queue.
- Test users work too, in tests and between apps with `rondine start`.

## Several apps in one project

Apps that belong together can be one project. Each is a crate of its own; the deploy crate depends on all of them and lists them:

```rust
use rondine_deploy::{aws, local, prelude::*};

fn main() {
    rondine_deploy::run(
        Project::new()
            .app(shop::app())                 // App::new("shop").calls("billing")
            .app(billing::app().private()),   // only shop can call it
        environments(),                       // accounts and regions once, for all apps
    )
}
```

`rondine start` runs all of them on ports in a row, connected to each other, and `rondine up test` deploys all of them. Called
apps go first, so there is no `.callee(..)` to write and no order to remember. Apps may call each other.

- Each app keeps its own function, tables, secrets and rights. It can't read the tables of another one, and can call only
  what it declares.
- `up` stops at the first error and says how far each app got. The next `up` goes on from there. `down` removes callers first.
- An app that is deployed already keeps all its resources when it becomes part of a project.

An app can differ from the environments. The narrowest setting wins:

```rust
.app(billing::app()
    .private()
    .set_var("CURRENCY", "EUR")
    .in_env("prod", |b| b.memory_mb(2048).on_target("aws-eu", |b| b.domain("billing.acme.com"))))
```

Variables and secrets of an environment go to the apps that declare them. Domains and `.assets(..)` belong to one app, so they are set on
the app. `.always_on(1)` on a target counts for each app. If the crate isn't named like the app, add `.package("acme-billing")`.

An app can also come from crates.io or git, as a normal dependency of the deploy crate: `cargo add gheppio` and
`.app(gheppio::app().private())`. It has to use the same version of Rondine as your project. Read whether it checks who calls it:
with `.private()` only your other apps can.

An app that you publish for other projects can bring defaults for single clouds, so that nobody else has to know their limits:

```rust
use rondine::app::Cloud;

App::new("search").var_or("GROUP_MB", "300").var_on(Cloud::Cloudflare, "GROUP_MB", "32")
```

What an environment, a target or `.set_var(..)` says wins. Local targets and tests use `var_or`. `rondine describe` shows the value on each
target and where it comes from. In your own project, set such differences in the deploy crate: `cloudflare::target(..).var("GROUP_MB", "32")`.

If shop calls billing [on behalf of a user](#on-behalf-of-a-user), each app needs its own audience: `shop::app().sign_in(oidc(..).audience("shop-api").exchange(..))`
and `billing::app().private().sign_in(oidc(..).audience("billing-api"))`. Use `.in_env(..)` to leave out `dev`, which has test users.

**On Google Cloud** each new app of a project with several gets a Firestore database of its own. Only the database `(default)` has a
free quota; an app with `.shared_database()` stays there. Apps that share it can read each other's tables.

[`examples/shop-deploy`](https://github.com/aaaristo/rondine/blob/main/examples/shop-deploy/src/main.rs) has two apps and a test that
goes through both. The details are in
[`several-apps.md`](https://github.com/aaaristo/rondine/blob/main/docs/design/several-apps.md).

## Many pieces at the same time

`ctx.fan_out` runs one of the app's own handlers for many inputs at the same time and waits for all answers:

```rust
#[piece(timeout = 10)]
async fn search_group(ctx: Ctx, group: Group) -> Result<GroupHits> { /* .. */ }

App::new("search").piece(search_group)

let answers: Vec<Result<GroupHits>> = ctx.fan_out(search_group, groups).concurrency(32).await;
```

- The answers are in the order of the inputs, each with its own `Result`. A piece that fails doesn't stop the others,
  and is not repeated.
- `concurrency` is how many pieces run at once, 8 without it and 32 at most. It counts for this one fan-out, not for
  the whole app: ten requests that run 32 pieces each run 320. The other pieces wait, and one starts as soon as
  another one ends.
- When the cloud refuses to start a piece because too much is running, Rondine tries it again, with growing pauses of
  partly random length, until the caller's time is up. If it never started, its error has the kind
  `ErrorKind::NotStarted`, and the app can safely start it again.
- A piece has 25 seconds, or up to 225 with `timeout`, but never more than its caller. About a second before the caller's
  time is up the fan-out ends: finished pieces keep their answers, waiting ones get `NotStarted`, and running ones
  `Unavailable`. Those stop at their next `.await` after that time; what they did until then stays done.
- It works in endpoints and in the handlers of messages, changes, files and schedules. A piece can't start a fan-out
  itself, and nobody can start a piece from outside the app.
- Logs, traces and telemetry of the pieces belong to the caller's trace.

What a piece has for itself depends on the target:

| | A piece runs in | Memory and connections | What it costs |
|---|---|---|---|
| AWS | a Lambda instance of its own | its own | an invocation and its time, while the caller's time counts too |
| Azure | an instance of the app, together with other requests (`requests_per_instance`) | shared in an instance | a request, and the time the instance is active |
| Google Cloud | an instance of the app, together with up to 79 other requests | shared in an instance | a request, and the time the instance is active |
| Cloudflare | a Durable Object | own connections and CPU time (30 s); objects can share the 128 MB of an isolate | a Durable Object request, and 128 MB for as long as the object is active, also while it waits |
| Local | a task in the same process | shared | |

So use memory only as a cache, and keep in mind that the answers of all pieces are in the caller's memory together. For
pieces that compute a lot on Google Cloud or Azure, a small `requests_per_instance` gives each one more of a processor.

- **AWS**: a new account runs only 10 functions at once, callers included. More pieces than that work, but take
  turns, and meanwhile AWS can refuse other requests to your apps with status 429. Ask for more "Concurrent
  executions" of Lambda in Service Quotas before you use fan-outs in production. Pieces the caller no longer waits for still finish or stop on their own time.
- **Cloudflare**: the objects have names from a fixed set, so they stay warm. They store nothing. Each stays in the
  region where it was first used; requests from different continents use different ones.
  Measured on 2026-12-30: 32 pieces that each read 12 files of 256 KB took 0.3 to 0.4 s with warm objects, and 1.7 s
  right after the first deployment. 16 of them without a fan-out took 2.3 s.
- **Azure, Google Cloud**: in the first minutes after the first deployment, pieces can wait until new permissions work.

In tests, `LocalRuntime::builder(app).on_piece(|_| Fate::Refuse)` lets a piece be refused, fail or be slow, and
`.pieces_at_once(10)` imitates a cloud that runs no more than that.

## Logs

```rust
info!(ctx, "order paid", order = id, cents = total);
```

`debug!`, `info!`, `warn!` and `error!` write one line with any fields you add. Rondine adds a line for
every request, message, change and scheduled run, with its result and duration. It never logs bodies,
headers or secrets. Failed requests answer with a general message; the reason is in the log.

Every line has a trace ID that stays the same from a request to the messages it sends, the handlers of
the tables it changes and the private apps it calls, so `rondine logs prod --trace <id>` shows the
whole story. Answers carry it in the `rondine-trace-id` header.

`Env::new().log_level(Level::Debug)` changes the lowest level written; it is `Info` otherwise. `Debug`
adds a line for every table, bucket and queue operation and every request sent, without contents.

To find a problem you can also log the contents of everything that goes in and out:

```rust
Env::new().log_payloads_until("2027-01-05T18:00:00Z") // at most 7 days ahead; stops by itself
```

Locally that is `rondine start --payloads`. Values of the app's secrets, and headers, fields and URL
parameters such as `authorization`, `password` or `token`, are hidden. Name your own with
`App::new("shop").sensitive(["iban", "birth_date"])`: all other personal data ends up in the logs.
Keys of documents and files are always shown. Each body is cut at 8 KB.

On Azure the lines go to an Application Insights resource that `rondine up` creates; you pay for the
amount of logs. `azure::target("azure-eu").application_insights("/subscriptions/../components/shared")`
sends them to one you already have, and `.no_logs()` keeps none.

| | Logs are kept | Change it with |
|---|---|---|
| AWS | 7 days | `aws::target("aws").keep_logs(30.days())` |
| Azure | 7 days | `azure::target("azure-eu").keep_logs(30.days())` |
| Google Cloud | 7 days, all logs of the project | `gcp::target("gcp").keep_logs(30.days())` |
| Cloudflare | up to 7 days | |

Until 0.0.17, AWS kept logs forever, Azure for 90 days and Google Cloud for 30. The next `rondine up` shortens that, which deletes older
logs; set `.keep_logs(..)` first if you need them. Google Cloud has one period for the whole project, so this also
applies to the logs of other programs there. Without `.keep_logs(..)`, Rondine changes it only if it is Google's own 30 days.

`rondine down` leaves the logs on AWS and Azure; `--delete-data` deletes them too.

`rondine metrics prod --since 2h` shows what each cloud measures by itself, with nothing to set up: how
often the app ran, failures, durations, and what waits in the queues or was given up. Clouds only see the
app as a whole, so the numbers per endpoint and handler below come from the log lines.

To use New Relic, Grafana, Datadog or your own collector, send logs, traces and metrics there too, with
OpenTelemetry's protocol:

```rust
Env::new().telemetry(otlp("https://otlp.eu01.nr-data.net").header_secret("api-key", "NEW_RELIC_KEY"))
```

Store the key with `rondine secret set prod NEW_RELIC_KEY`. Traces show each request with the table, bucket
and queue operations, messages and changes it caused; metrics are durations per endpoint, queue, handler and
schedule. Contents logged with `log_payloads_until` are never sent, but the fields you log are. The cloud's own
logs stay as they are. On AWS and Google Cloud the data is sent before the answer is complete, because the app
is stopped after it, so every request waits for it: normally some milliseconds, and up to 3 seconds if the
service doesn't answer. After a failure Rondine leaves the service alone for a minute; what can't be sent is lost.

## Durable workflows

Add the crate `rondine-workflows` for work that takes many steps, or days:

```rust
use rondine_workflows::prelude::*;

#[workflow]
async fn checkout(wf: Wf, order: Order) -> Result<Receipt> {
    let o = order.clone();
    let receipt = wf.step("charge", move |s| charge(s, o.clone())).await?;
    if wf.event::<Shipped>("shipped").timeout(7.days()).await?.is_none() {
        wf.step("refund", move |s| refund(s, order.clone())).await?;
    }
    Ok(receipt)
}

App::new("shop").workflows(workflows![checkout])

// in any handler
ctx.workflow(checkout).start(&order.id, &order).await?;
ctx.workflow(checkout).send(&order.id, "shipped", &Shipped {}).await?;
```

Every finished step is saved. After a crash, a deployment or a week of waiting, the function runs again
from the start, finished steps return their saved result, and it goes on where it was. While it waits,
nothing runs. It needs no extra service: only Rondine's tables, queues and schedules, so it works the
same on every target and in tests, where you control the clock.

- `wf.step(name, ..)` tries again after temporary errors: 8 times by default, or `.attempts(3)`,
  `.backoff(first, longest)`, `.timeout(d)`. `wf.all(steps)` runs several at the same time,
  and `wf.all(steps).at_once(20)` no more than 20 of them. Children work too. The first error ends the waiting;
  `wf.all(steps).each()` waits for all and returns a `Vec` with a `Result` for each.
- `wf.step(name, ..).at_most_once()` is for what must never be repeated silently: see below.
- `wf.sleep(name, 30.days())`, `wf.event::<T>(name)`, and `wf.child(other_workflow, id, &input)`.
- `return wf.restart(&state)` starts again with an empty history, for workflows that run for years.
- `wf.status(&"3 of 8 shipped")?` says how far it is.
- `ctx.workflow(w)` also has `get`, `list`, `cancel`, `pause`, `resume`, `retry`, `remove` and `history`.

`retry(id)` lets a failed run go on from the step that failed, together with a child that failed. What was
done before that step is kept; what was done after it, such as cleaning up, is done again if the code gets
there. If it isn't clear which step was the reason, it says so, and `retry_from(id, "ship")` names it.
`pause(id, reason)` lets the steps under way finish and starts no new ones until `resume(id)`.

The same works from the terminal, for an app that is deployed:

```sh
rondine workflows list prod --state failed
rondine workflows show prod checkout order-17     # add --contents to see inputs and results
rondine workflows retry prod checkout order-17    # or pause, resume, cancel
```

Only people with access to the cloud account can do this. On AWS the command invokes the function; on the
other clouds it stores a key in the app's own database or key vault that is valid for two minutes.

**Outside of steps the code must always decide the same,** because it runs again: use `wf.now()` and
`wf.ulid()`, and read or change anything else in a step. If the process stops in the middle of a step,
that step runs again; give `s.key()` to services that can recognise repeats.

**Some things must never be repeated silently,** such as an email, a comment, or a payment to a service that
doesn't recognise repeats:

```rust
wf.step("email", move |s| send_email(s, to.clone())).at_most_once().await?;
```

The run saves that the step is about to start, and never starts it a second time by itself. If the process
stops in the middle, or the step takes too long, nobody can know whether the email was sent: the step ends
with an error that says so. With `?` the run fails and a person can check. To decide in the code instead,
`.at_most_once().if_known().await?` returns `None` in that case. An error the step returns isn't tried again
either. `retry` refuses to repeat such a step, and keeps its result when it tries something before it again;
only naming the step, `retry_from(id, "email")`, runs it again.

**Heavy or long work.** The steps of a run share one function instance, and a step ends after 9 minutes.
There are three ways to work outside of it:

- **A child workflow** gets its own instance: `wf.all(ids.iter().map(|id| wf.child(render, id, &()))).at_once(20)`.
- **Another app**, for example a PDF service, called in a step. The run waits for the answer, up to 225 s:
  `wf.step("pdf", |s| async move { s.app("pdf").post("/render").json(&doc).timeout(..).await?.. })`.
- **A message to a handler of your own**, or `.send_later()` to another app, which reports back with an event.
  Nothing runs while the workflow waits:

```rust
let done = format!("rendered/{report}");           // a name of its own, as the work may be done twice
let job = Render { report, run: wf.id(), done: done.clone() };
wf.step("render", move |s| { let job = job.clone(); async move { s.send(job).await } }).await?;
let pdf = wf.event::<PdfKey>(&done).timeout(1.hours()).await?;   // `None` if it never came

#[on_message]
async fn render(ctx: Ctx, job: Render) -> Result<()> {
    let key = make_pdf(&ctx, &job.report).await?;
    ctx.workflow(reports).send(&job.run, &job.done, &key).await
}
```

A run reads its whole history each time it goes on. After 2000 finished operations it logs a warning: go on
with `wf.restart(&state)`, or move parts to children.

**Changing a workflow while runs are under way:** if new code doesn't fit what a run has saved, the run is
paused with the reason, and `resume` continues it once that is fixed. `wf.since("new-check")` is `false` for
runs that were already past that place, and `testing::replay` checks new code against a saved history in
your tests.

Inputs and results can have 128 KB, results of steps 350 KB, events 64 KB; a step can take 9 minutes. Finished
runs are kept for 30 days. A run stays in the region that started it.

## Long jobs

A function has minutes and little memory. For work that needs hours, or 8 GB of it, add the crate
`rondine-jobs`. A job runs in a container of its own until it is finished, and nothing runs in between:

```rust
use rondine_jobs::prelude::*;

#[job(size = "large")]
async fn clean(job: Job, options: Options) -> Result<Summary> {
    let mut rows = job.open("export.csv").await?;
    let mut out = job.create("rows.jsonl").await?;
    let mut count = 0;
    while let Some(line) = rows.line().await? {
        out.write(convert(&line, &options)?).await?;
        count += 1;
    }
    out.finish().await?;
    Ok(Summary { count })
}

async fn cleaned(ctx: Ctx, run: Info<Summary>) -> Result<()> { .. }   // in the app, when a run has ended

App::new("shop").jobs(jobs![clean.on_end(cleaned)])

// in any handler
ctx.job(clean).start_plan("import-2026-12", clean.input(&options).file_in("export.csv", &upload)).await?;
```

**Files in, files out.** A job has no access to tables, queues or buckets. The app names the files it reads,
and uses what it writes. So half-finished work never reaches the tables, and a second try does the same work.

- Another program next to yours, such as a browser: see [Other programs](#other-programs-in-a-job).
- Questions to a job while it runs: see [Messages](#messages-to-a-running-job).
- Sizes: `small` (1 processor, 2 GB, the default), `medium` (2 and 4 GB) and `large` (4 and 8 GB).
- An output file appears when it is finished: in the place given with `.file_out(name, &file)`, or else in the
  bucket `jobs` until `ctx.job(clean).clean_up(id)` deletes it.
- Input, result and checkpoints are JSON of up to 350 KB. Everything larger is a file.
- A run ends as `Completed`, `Failed`, `Interrupted`, `TimedOut` or `Cancelled`. `Interrupted` means that the
  container disappeared, which can happen on every cloud and says nothing about the job.
- `clean.input(&options).attempts(3)` starts again after an interruption or a temporary error, and
  `ctx.job(clean).again(id)` whenever you want. The next attempt gets the last `job.save_checkpoint(&position)`
  and the files that are finished.
- There is no time limit unless you set one with `.timeout(d)`. Only Google Cloud has one of its own, 7 days.
- `ctx.job(clean)` also has `start`, `get` and `cancel`. `job.stopping().await` lets a job tidy up in its last seconds.

`rondine up` creates what the jobs need, the image included, and `rondine down` deletes it. `rondine logs` shows the
lines of the containers too, with `--run <id>` only those of one run. Some things to know:

- **AWS**: the containers run in the default VPC of the region, with a public address for requests to the internet
  and no open ports.
- **Azure**: the registry for the image costs a few dollars a month, also while no job runs. The first deployment
  with jobs takes some minutes longer.
- **Google Cloud**: for some minutes after the first deployment, jobs can start late, because new permissions take
  time to work everywhere.
- **Cloudflare**: needs the Workers Paid plan. The first deployment with jobs can take some minutes longer. An API
  token of your own needs the permission "Workers Containers Write".

### Other programs in a job

A browser, ffmpeg or LibreOffice comes from a public container image that has it. Rondine adds your program to that
image and copies it into your cloud's registry; you need no Docker:

```rust
#[job(size = "medium", base = "docker.io/chromedp/headless-shell@sha256:4e0b...")]
async fn screenshot(job: Job, page: Page) -> Result<()> {
    let mut chrome = std::process::Command::new("headless-shell")
        .args(["--no-sandbox", "--remote-debugging-port=9222"])
        .spawn()
        .map_err(|e| Error::internal(format!("start Chrome: {e}")))?;
    ..
}
```

- `rondine jobs image docker.io/chromedp/headless-shell:latest` shows the digest to write there. An image never
  changes by itself, so security updates need a new digest: `rondine preview` says so when an image is older than 30 days.
- Use the digest that this command shows: it stands for the versions for both kinds of processors. AWS runs arm64,
  the other clouds amd64, and an image without the version for your cloud is refused before anything changes.
- The environment, the folder and the user of the image stay as they are. Many images run as root.
- Jobs with the same image have to name the same digest. Different images are fine, also in one app.
- The first deployment copies the whole image from the internet through your computer, later ones only your program.
- `rondine start` and tests don't use the image, but the programs that are installed on your computer.
- On Google Cloud, files that the other program writes count towards the memory of the job.

### Secrets in a job

```rust
#[job(secrets)]
async fn sign_in(job: Job, shop: Shop) -> Result<()> {
    let password = job.secret("login").await?;
    let smtp = job.secret("SMTP_PASSWORD").await?;
    ..
}

let plan = sign_in.input(&shop).secret("login", customer.password.expose()).app_secret("SMTP_PASSWORD");
ctx.job(sign_in).start_plan(id, plan).await?;
```

- `.app_secret(name)` passes on a secret of the app, declared with `App::secret`. `.secret(name, value)` is for anything else,
  such as a password of a customer. The job has to be marked with `#[job(secrets)]` for that, because the value is stored,
  [encrypted](#encrypted-fields), until the run is over.
- In a workflow use `.secret_from(name, |ctx| async move { .. })`, which reads the value when the job starts. A workflow saves
  the results of its steps as they are, so a secret must never be one.
- The app encrypts the values for the one container that asks. They are never in its settings, in a file or a log as plain
  text, and the container gets no access to your secret store.
- A run that has ended has no secrets any more: start it again with `ctx.job(sign_in).again_with(id, plan)`.
- What the job does with a secret is up to you: don't log it, and don't put it into a checkpoint, a result or a file.
- Who can read the settings of a starting container in your cloud account, or write to the bucket `jobs`, could ask in
  its place. If they are faster than the container, they get the secrets; the job then fails and the app logs an error.

### Messages to a running job

A job can be a session that keeps its state and does what it is told, such as a browser that an agent controls:

```rust
#[derive(Serialize, Deserialize)]
enum Command { Look, Click(u32), Close }
impl JobMessage for Command {
    type Reply = View;
}

#[job(size = "medium", base = "docker.io/chromedp/headless-shell@sha256:4e0b...")]
async fn browse(job: Job, page: Page) -> Result<()> {
    let mut browser = Browser::open(&page).await?;
    // ends when nothing has come for 5 minutes
    while let Some(m) = job.next_message::<Command>(5.minutes()).await? {
        m.reply(browser.run(m.message()).await).await?;
    }
    Ok(())
}

// in any handler or workflow step
ctx.job(browse).start_once("session-7", browse.input(&page)).await?;
let view = ctx.job(browse).ask("session-7", "step-1", &Command::Look).await?;
```

- The key, here `step-1`, names one message of the run. The same key is never delivered twice and always gets the same
  answer, so a workflow step or a handler can repeat it safely.
- An error in `reply` reaches whoever asked, and the job goes on.
- An answer takes longer than the work itself: about 0.3 seconds on AWS and Azure, 0.6 on Google Cloud and 1.4 on
  Cloudflare (measured in December 2026), and a little more after a quiet minute, when the job looks less often. So send
  several small steps in one message. This isn't for live video or a mouse.
- `ask` waits 20 seconds, or what you set with `.wait(d)`, and is `Unavailable` then. Ask again with the same key to go on
  waiting. The first answer takes longer, because the container has to start.
- If the container disappears, the open page and everything else in its memory is gone. `ask` is a `Conflict` then, and
  the message isn't sent again, because it may have had an effect.
- A container costs money while it waits, so choose a short idle time and close sessions that are done.
- Messages and answers are JSON of up to 350 KB and are stored for 30 days: no secrets. For a screenshot, write
  a file with `job.create(name)`, `finish()` it and answer with its name; the app finds it in `get(id)` under `files`.

In a workflow, one line runs a job and waits for it, for hours if needed, while the workflow itself doesn't run:

```rust
let done = wf.job("clean", clean.input(&options).file_in("export.csv", &upload).attempts(3)).await?;
let rows = done.file("rows.jsonl")?.clone();
wf.step("save", move |s| save_rows(s, rows.clone())).await?;
wf.step("clean up", move |s| { let id = done.id.clone(); async move { s.job(clean).clean_up(&id).await } }).await?;
```

A workflow that ends or is cancelled cancels its jobs, and `retry` lets a failed job go on from its checkpoint.

In tests, `rt.drain_jobs().await?` waits for the jobs, and `rt.kill_jobs()` ends them like a broken machine.

## Language models

Add the crate `rondine-models` to ask a language model, or to turn texts into vectors:

```rust
use rondine_models::prelude::*;

const ASSISTANT: Model = Model::new("assistant", "anthropic:claude-opus-5-6").key("MODEL_KEY");

App::new("shop").models([ASSISTANT])

// in any handler
let answer = ctx.model(ASSISTANT).system("Answer in one sentence.").user(&text).await?;
answer.text()?;
```

Every environment can use another model, without a change to the app:

```rust
Env::new().var("MODEL_ASSISTANT", "openai:<model>").secret("MODEL_KEY")
```

The setting is `provider:model`. The provider is `anthropic` or `openai`, and
`openai:<model>@https://example.com/v1` is any service with the same API as OpenAI, such as a model on your own
computer.

On AWS, `bedrock:<model>` is a model on Amazon Bedrock. It needs no key: `rondine up` allows the app's role to use
the model that the environment chose, and no other. If AWS asks you to accept a model's terms, do that first.

On Google Cloud, `vertex:<model>` is a model on Vertex AI, such as `vertex:eu/gemini-3.8-flash`, also without a key.
`eu` is the location; without one, the request goes to the target's region, which often doesn't have the newer
models. The newer Claude models are only in `eu`, `us` and `global`. Enable Claude models in Google's Model Garden first. Google has no
access control for single models, so `rondine up` allows the app to use all that the project has.

On Azure, `foundry:<resource>/<deployment>` is a model you deployed in Microsoft Foundry or Azure OpenAI, again
without a key. `rondine up` doesn't create the deployment, because that has its own capacity and price; it only
allows the app to use the resource. The name of a Claude deployment has to contain `claude`.

On Cloudflare, `workers-ai:<model>` is a model on Workers AI, such as `workers-ai:@cf/openai/gpt-oss-20b`, also without
a key: `rondine up` gives the Worker a binding to it. It works with the models whose answers have `choices` in
Cloudflare's documentation, and with embedding models.

These models only work on their own cloud, so give your local environment another one. In an environment with
several clouds, a target can have its own: `aws::target("aws-eu").var("MODEL_ASSISTANT", "bedrock:<model>")`.

If whoever deploys the app should decide how many models there are, declare a list instead. The environment fills it:

```rust
const TEAM: ModelList = ModelList::new("team", "strong = anthropic:claude-opus-5-6").key("MODEL_KEY");

App::new("helper").model_list(TEAM)

// the environment
Env::new()
    .var("MODELS_TEAM", "strong = bedrock:eu.anthropic.claude-opus-5-5, open = openai:<model>@https://openrouter.ai/api/v1 (OPENROUTER_KEY)")
    .secret("OPENROUTER_KEY")

// in a handler
let all = ctx.models(TEAM).list().await?;                 // to choose from: `name()`, and `is()` for what it is now
let chosen = ctx.models(TEAM).get(&role.model).await?;    // by a name that you stored
let answer = ctx.model(chosen).user(&text).await?;
```

- There are commas or line breaks between the models. Each has the settings from above, with a name in front. Without a name, it is called like its
  setting. A target can have a list of its own.
- In parentheses is the secret with its key, if it isn't the one that the app declared. Only the environment provides it: the app's code doesn't change.
- `rondine up` allows the app to use each listed model of the cloud, and no other.
- If a later deployment takes a model out of the list, `get` is a `NotFound` for its name. Only you know what is right then: take another one,
  or ask somebody to choose again. The same name can stand for another model after a deployment.

- `.stream()` gives the answer while the model writes it; `examples/chat` sends it on to the browser. When the
  reader goes away, the request to the model ends too.
- `.schema(json_schema)` and `answer.json::<T>()` for answers with a fixed structure.
- `.tool(Tool::new(..))` and `.run(max, |call| ..)` let the model call your code until it has the answer.
- `.turns(saved)` continues a conversation. A `Turn` can be saved in a table.
- `.attach(File::new("image/png", bytes))` shows the model an image, a PDF or a text file. The model has to be able to
  read it: Claude, Gemini and OpenAI's newer models read images and PDFs, others often only images, or
  neither. On Bedrock only Claude gets PDFs.
- `ctx.embed(MODEL, &texts)` gives one vector for each text. Vectors of different models can't be compared,
  so a cloud's own embedding model isn't portable: on another cloud you would have to compute all vectors again.
- Without a key, while you develop: `.var("MODEL_ASSISTANT", "fake:any")` on a local environment repeats the question, gives the
  smallest JSON that fits a schema, and calls a tool for a line such as `/find_order {"id": 7}` in the question.

In tests, `testing::model` answers instead of a model. It sees the question, so the order doesn't matter when several agents ask:

```rust
use rondine_models::testing::{self, Say};

LocalRuntime::builder(app())
    .secret("MODEL_KEY", "test")
    .fetch_handler(testing::model(|q| match q.results().next() {
        Some(found) => Say::text(format!("It is {found}.")).usage(900, 50),   // tokens, if your app has a limit
        None => Say::tool("find_order", json!({ "id": 7 })),
    }))
```

`q` has the model's name, the system prompt, the whole conversation, the tools and the schema. `testing::answers([..])` is shorter if the order is
known. To play other services as well, add `.fetch_handler_at("https://api.acme.com/", |req| ..)` for each address.

An answer may take up to 14 minutes, but a handler has its own [limit](#portable-limits): stream it, give the
endpoint a `timeout`, or ask in a message handler or a workflow step. How many tokens each answer took is in
`answer.usage` and in the log at the level `debug`. The code is the same with every model; the answers are not, so
try your prompts with each one you use.

## Code written by a model

Add the crate `rondine-sandbox` to run Python code that a language model wrote. The code can calculate, filter, and call the tools
that you give it. It can't reach anything else: no internet, files, secrets or data of the app.

```rust
use rondine_sandbox::prelude::*;

App::new("tracker").sandbox()

// in any handler
let sandbox = ctx.sandbox().input("limit", 90).tool(list_issues, move |q: Search| search(ctx.clone(), q));
let prompt = sandbox.describe();   // tells the model which tools, inputs and parts of Python there are
// .. ask the model for the code ..
match sandbox.python(&code).await? {
    Run::Done { value, output } => ..,     // the value of the last line, and what the code printed
    Run::Failed { error, output } => ..,   // give it to the model, which can correct its code
    _ => ..,
}
```

So the model can write `[i["id"] for i in list_issues(state="open") if i["age_days"] > limit]` and read one short line, instead of 500
issues. `list_issues` is a `Tool`, the same type as in `rondine-models`.

- It works the same on every target, without a service to set up. The interpreter is
  [Monty](https://github.com/pydantic/monty), which has a subset of Python, and no packages.
- A program gets 5 s of computing time, 32 MB of memory and 100 calls of tools; change that with `.time(d)`, `.memory(bytes)`
  and `.calls(n)`. The time that tools take doesn't count.
- On Cloudflare, programs with very large numbers end earlier, and so do those that sort more than 100,000 values with a `key`.
- The clock shows when the run began and stands still.
- The crate needs Rust 1.98.

**What the code gives back, prints or passes to a tool is untrusted.** It can contain a script or instructions for a model. A tool is also a
way out: don't combine private data with tools that reach strangers. The interpreter is the only wall around the code. An app
that needs more can run the sandbox in a second, private app without tables, and [call](#calling-another-app) that.

**To let a person approve an action,** give the code only tools that read. It returns what should happen, a
[workflow](#durable-workflows) waits for the answer, and then the app does exactly that:

```rust
let ids: Vec<u32> = wf.step("choose", move |s| choose(s, code.clone())).await?;   // runs the code
wf.status(&ids)?;                                                                  // what the person sees
if wf.event::<Approved>("approved").timeout(7.days()).await?.is_some_and(|a| a.0) {
    wf.step("close", move |s| close(s, ids.clone())).await?;
}
```

`crates/rondine-sandbox/tests/approval.rs` has the whole example.

## MCP servers

Add the crate `rondine-mcp` to use the tools of [MCP](https://modelcontextprotocol.io) servers, from your code or by a
language model:

```rust
use rondine_mcp::prelude::*;

const GITHUB: McpServer = McpServer::new("github", "https://api.githubcopilot.com/mcp/").key("GITHUB_TOKEN");

App::new("helper").models([ASSISTANT]).mcp([GITHUB])

// one tool, called by your code
let answer = ctx.mcp(GITHUB).call("get_issue", json!({ "number": 7 })).await?;

// the tools of one or more servers, called by a model
let tools = ctx.toolbox([GITHUB]).await?.keep(|_server, tool| tool.name.starts_with("get_"));
let ask = tools.offer(ctx.model(ASSISTANT).user(&question));
let (answer, turns) = ask.run(10, |call| tools.run(call)).await?;
```

- It is a client for servers with an HTTP address, in the current version of MCP and the older ones. The app signs in with its own
  key, or [for a user](#mcp-for-a-user) if the server trusts the same sign-in service. Access for each user of other servers is
  [designed](docs/design/mcp.md#access-per-user), but not built.
- The list of tools is kept in a table, for as long as the server allows. `ctx.mcp(GITHUB).refresh()` asks again.
- If your customers bring their own servers, the address and the key are data:
  `ctx.mcp(AddedServer::new(&c.customer, &c.name, &c.url).key(&c.key))`, with the key in an
  [encrypted field](#encrypted-fields). Such an address must use HTTPS and be on the public internet, also after its name
  is resolved. On Cloudflare that last check isn't possible.
  These requests go out directly, also if the system has a proxy, because a proxy would resolve the name itself.
  To try a server on your own computer with `rondine start`, allow it for that environment with `local::target().allow_local_servers()`, and check what
  somebody enters with `server.check_on(&ctx)`.
- `rondine_mcp::prelude` has the types `AddedServer`, `McpServer`, `McpTool`, `Server`, `ToolAnswer` and `Toolbox`, and `rondine_models::prelude`
  has `Answer`, `Effort`, `File`, `ListedModel`, `Model`, `ModelList`, `Piece`, `Stop`, `Tool`, `ToolCall` and `Turn`. If your app has a type with such a name, import what you need one by one.
- With more than 30 tools, the model gets two instead: `find_tools`, a search by words, and `call_tool`.
- An environment can have another address: `Env::new().var("MCP_GITHUB", "https://..").secret("GITHUB_TOKEN")`.
- What a server sends is untrusted. Rondine limits its size and removes hidden characters, but text can still contain
  instructions for the model. Give a model only the tools it needs with `keep`, and ask a person before a tool changes
  something: `tools.wanted(&call)` says which one a call is for. If the server changes a tool after that, `tools.run` is a
  `Conflict` instead of running the new one. Without a model, `call_exactly(&tool, input)` does the same with a tool that
  you got from `tools()`; `call("name", input)` takes the tool as it is now.
- A call is never repeated on its own, because only you know whether that is safe.
- In tests, play the server with `rondine_mcp::testing`:
  `.fetch_handler_at("https://desk.example/mcp", server([tool("get_ticket", |input| Ok(json!({ "id": input["id"] })))]))`. An `Err` is a
  tool that ran and failed. It works next to a fake [model](#language-models).

### MCP for a user

If a server trusts the same sign-in service as your app, it can know for which user you call it:

```rust
ctx.mcp(CRM).on_behalf_of(&user).call("find_contact", json!({ "name": "Ada" })).await?;
let tools = ctx.toolbox([Server::from(CRM).on_behalf_of(&user)]).await?;
```

It works as it does [between apps](#on-behalf-of-a-user). Say in the deploy crate which audience the server has:
`.exchange(token_exchange("helper", "HELPER_CLIENT_SECRET").mcp("crm", "crm-api"))`. The server then gets a token that is only for it,
instead of your key. Each user has a list of tools of their own. A server that a customer added never gets such a token.

### Your app as an MCP server

With the feature `server` of `rondine-mcp`, and the crate `schemars`, endpoints of your app can be tools for MCP clients:

```rust
#[derive(Deserialize, JsonSchema)]
struct NewTicket {
    /// One line that says what is wrong.
    title: String,
}

/// Creates a ticket for the signed-in user.
#[endpoint(POST "/tickets", mcp(title = "Create a ticket", destructive = false))]
async fn create_ticket(ctx: Ctx, user: User, Json(t): Json<NewTicket>) -> ApiResult<Json<Ticket>> { .. }

App::new("desk").endpoints(endpoints![create_ticket, delete_ticket]).mcp_server("/mcp")
```

- Only endpoints with `mcp` are tools, and each has to take a [`User`](#user-sign-in). `rondine describe` lists them.
- The description is the doc comment, and the hints follow from the method: a `GET` is read-only. Set what doesn't fit:
  `mcp(name = "..", title = "..", description = "..", inputs(id = ".."), read_only = .., destructive = .., idempotent = .., open_world = ..)`.
  A long description can be in a file: `description = include_str!("create_ticket.md")`.
- `.mcp_server(McpEndpoint::new("/mcp").title("..").instructions(".."))` describes the whole server.
- Every request needs a token for this app. A client without one learns where to sign in. If your sign-in service wants a scope for
  that, add it: `.sign_in(oidc("https://..").audience("desk").scopes(&["api://desk/access"]))`.
- With Entra ID, add the address of the server, such as `https://desk.acme.com/mcp`, as another "Application ID URI" of the app
  registration. Otherwise it refuses MCP clients with `AADSTS9010010`. Clients can't register themselves there: give them the client ID of
  a registration.

The [design](docs/design/mcp.md#the-app-as-a-server) has the details.

## Email

Add the crate `rondine-email` to send email, and to [receive](#receiving) it:

```rust
use rondine_email::prelude::*;

const RECEIPTS: Mailer = Mailer::new("receipts");

App::new("shop").mailers([RECEIPTS])

// in any handler
ctx.email(RECEIPTS)
    .to((&customer.name, &customer.email))
    .subject("Your receipt")
    .text("Thank you for your order.")
    .html("<p>Thank you for your order.</p>")
    .attach(Attachment::new("receipt.pdf", "application/pdf", pdf))
    .send()
    .await?;
```

**Locally nothing is ever sent.** `rondine start` shows the emails at <http://127.0.0.1:8700/_rondine/emails>, and tests read
them with `rt.emails()?`.

Every other environment sets the sender's address, and its cloud decides who sends, without a change to the app:

```rust
Env::new().var("EMAIL_RECEIPTS", "Acme <orders@acme.com>")
```

| Target | Who sends | What it needs |
|---|---|---|
| AWS | Amazon SES | Nothing: the app has its own identity |
| Cloudflare | Cloudflare Email Sending | Nothing: the app has its own binding |
| Azure, Google Cloud, servers | Cloudflare Email Sending | `.var("EMAIL_CLOUDFLARE_ACCOUNT", "<account id>")` and `.secret("EMAIL_KEY")`, an API token with Email Sending Edit |

Cloudflare's service is a beta, and needs its Workers Paid plan and a domain that uses its DNS.

`rondine preview` looks up the DNS records of the sender's domain, and the sandbox of Amazon SES, and says what a person still has to do. It
never changes them. The
[design](https://github.com/aaaristo/rondine/blob/main/docs/design/email.md) compares the providers.

**Against sending twice:** neither provider takes an ID that would protect against it, and a handler can run more than once. If an email
must not arrive twice, send it in a [workflow step](#durable-workflows) with `.at_most_once()`.

- An email has at most 50 recipients and 5 MB, its files as Base64. Send a link to larger files.
- `.cc(..)`, `.bcc(..)` and `.reply_to(..)` take an address, or a name and an address; only one `.reply_to(..)`. One text is one address, so what a user
  types in can't add a recipient or a header. Escape it yourself in the HTML.
- `Attachment::new("logo.png", "image/png", bytes).inline("logo")` is an image for `<img src="cid:logo">` in the HTML.
- `ErrorKind::Unavailable` means that the email may have been sent or not. Rondine has already repeated the request
  if the provider said that it sent nothing.
- Logs never have a key, an address or contents of an email, even while `.log_payloads_until(..)` is on.
- `Ok` means that the provider took the email, not that it arrived. Bounces are on the provider's page.

### Receiving

An app receives emails with their attachments in a handler. What happens with them is up to the app:

```rust
const SUPPORT: Mailbox = Mailbox::new("support");

#[on_email(SUPPORT)]
async fn ticket(ctx: Ctx, mail: Received) -> Result<()> {
    for file in mail.attachments() {
        ctx.bucket::<Files>().put(format!("{}/{}", mail.id(), file.index()), file.bytes()?).await?;
    }
    let from = mail.from().map_or("", |a| a.email());
    ctx.table::<Ticket>().put(&Ticket { id: mail.id().into(), from: from.into(), text: mail.text().into() }).await?;
    Ok(())
}

App::new("desk").on_email(ticket)
```

Locally, give it an email with `rt.receive(&email, checks)` in tests, or to `rondine start`:

```sh
curl -T mail.eml "localhost:8700/_rondine/emails?to=support@localhost"
```

Every other environment says at which address, or `"none"` if it receives none:

```rust
Env::new().var("MAILBOX_SUPPORT", "support@in.acme.com")
```

| Target | Who receives | What a person does once |
|---|---|---|
| AWS | Amazon SES, in [most Regions](https://docs.aws.amazon.com/general/latest/gr/ses.html) | Verify the domain in SES, and add its MX record |
| Cloudflare | Cloudflare Email Routing | Turn on Email Routing for the domain, and subaddressing for addresses with a `+` |
| Azure, Google Cloud | Cloudflare Email Routing, with a small Worker that `rondine up` creates | The same, and `.cloudflare_account("<account id>")` on the target |

`rondine preview` checks the MX records and the domain, and never changes them. `rondine up` only adds and removes its own rules. An API token of
your own for Cloudflare needs the permission "Email Routing Rules Write" for it.

- **Use a domain of its own,** such as `in.acme.com`. The MX records of `acme.com` would take every address from the company's own mailboxes.
- **Anybody can write anything into an email,** also as the sender. `mail.sender_checked()` says whether it really comes from the domain in
  `from()`. Treat names and contents of files as untrusted.
- An answer to `support+123@in.acme.com` reaches the same mailbox, and `mail.tag()` is `123`.
- Before the app answers by itself, check `mail.is_automatic()`: two programs could write to each other forever.
- The handler can run more than once for an email. `mail.id()` is the same each time.
- An email has at most 25 MiB, its files as Base64, which is about 18 MiB of files. After 5 attempts it goes to the dead-letter queue.
- Rondine deletes the stored emails after 14 days. Keep what the app needs yourself.
- Only one target of an environment can receive for a mailbox. With several, name it with `.var(..)` on that target, and give the others `"none"`.
- An app on Azure or Google Cloud with `.private()` can't receive emails.

Receiving works in tests and in Cloudflare's local simulator, but hasn't been tried with real accounts yet. The
[design](https://github.com/aaaristo/rondine/blob/main/docs/design/receiving-email.md) has the details.

Templates and newsletters are not part of it.

## Extensions

When an app needs something Rondine doesn't set up, add it yourself in the deploy crate. An
extension is part of `rondine preview`, `up` and `down`:

```rust
impl Extension for ErrorAlarm {
    fn name(&self) -> &str { "error-alarm" }
    fn plan(&self, cx: &ExtensionCtx) -> ExtensionResult<Vec<Step>> { /* what would change */ }
    fn apply(&self, cx: &ExtensionCtx) -> ExtensionResult<()> { /* create or update it */ }
    fn down(&self, cx: &ExtensionCtx, delete_data: bool) -> ExtensionResult<()> { /* remove it */ }
}

aws::target("aws").account("..").region("eu-north-1").extension(ErrorAlarm::over(5))
```

`cx` knows the real names (`cx.table::<Order>()?`, `cx.function()?`) and runs `aws`, `az` or `gcloud`
for the right account and region: `cx.cloud(&["cloudwatch", "describe-alarms"])?`. `fn vars` gives the
app values it reads with `ctx.var(..)`. The complete example is in
[`extensions.rs`](https://github.com/aaaristo/rondine/blob/main/examples/orders-deploy/src/extensions.rs).

## Portable limits

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/aaaristo/rondine/main/assets/limits-dark.svg">
    <img src="https://raw.githubusercontent.com/aaaristo/rondine/main/assets/limits.svg" width="520" alt="Five overlapping circles for AWS, Google Cloud, Cloudflare, Azure and local, with Rondine in the middle where they all overlap">
  </picture>
</p>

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
| Presigned URL validity | 7 days | AWS S3 |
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

## How it works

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
| `crates/rondine-email` | Email, sent and received by the cloud the app runs in or by Cloudflare; kept locally instead of sent |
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
