# Design: `server` and `k8s` targets

**Status:** proposal, 2026-12-30. Nothing here is built. The `server::`, `k8s::` and storage APIs are
sketches. Statements about the code refer to commit `96c259c`, except those about long jobs.

## Summary

Rondine should gain two targets that work on almost any provider, including European ones such as
Infomaniak:

- **`server`**: one machine, for the lowest cost. The local runtime, made safe to put online: one process,
  SQLite, and continuous backup to S3.
- **`k8s`**: a cluster that survives losing an availability zone (AZ). Stateless app pods over one
  replicated Postgres and the provider's object storage.

Build `server` first. It is smaller, and `k8s` reuses its S3 storage and graceful shutdown.

Neither needs Firecracker, because both run the owner's own code. See [Sandboxes](#firecracker-and-sandboxes).

## Goals and limits

Goals:

- App code stays the same on every target. Only the deploy crate changes.
- Both targets pass `rondine-conformance`, like the four cloud adapters.
- There is still no state file: names and labels in the target are the state.
- On `k8s`, losing one AZ loses no acknowledged document write or queued message.

Limits:

- SQL stays inside the adapters. It doesn't become an app feature, which the [roadmap](../../ROADMAP.md) rules out.
- `server` is not highly available.
- `k8s` costs money while idle: nodes, load balancer and Postgres always run.
- Failover to a second region is manual. Replication works only between local regions today.
- Hosted models (`ctx.authorize`) have no equivalent here. Apps use a provider with a key.

## Which target to use

| Need | Target | Cost while idle | What you give up |
|---|---|---|---|
| Lowest cost, least work | Cloudflare, Google Cloud or AWS (exist today) | Near zero | Choice of provider |
| Lowest cost on any provider | `server` | One small machine | High availability |
| A cluster you already have | `k8s`, one replica and one Postgres instance | Little extra | High availability |
| Must survive losing an AZ | `k8s`, three AZs | Three or more nodes, load balancer, volumes | Low cost |

Kubernetes with fewer pods is not the cheap option: the nodes, load balancer and Postgres remain.

## Shared parts

### File storage

Most providers offer S3-compatible storage, but not all. Azure Blob Storage has its own API, and a cluster on
your own hardware has nothing until you install it. So storage is a setting of the target:

```rust
k8s::target("ik").storage(s3("https://…").region("…"))   // the default
k8s::target("aks").storage(azure_blob("account"))
k8s::target("onprem").storage(in_cluster())               // Ceph or similar; only when someone needs it
```

**`rondine-s3`** is a new crate, extracted from `rondine-aws/src/blobs.rs`. That module is private and tied to the
AWS `Bindings`. `AzureBlobStore` can be extracted the same way.

Outside AWS, set both `request_checksum_calculation` and `response_checksum_validation` to `WhenRequired`. The
SDK's default checksums are refused by some compatible stores. Today only the client for uploads in parts does this
for requests.

"S3-compatible" varies, so `rondine preview` tests the real bucket instead of trusting a list of providers:

| Rondine needs | Likely gap | If it is missing |
|---|---|---|
| Presigned GET and PUT | Rare | Refuse |
| Uploads in parts, with presigned parts | Rare | Refuse |
| CORS rules | Sometimes | Warn: browsers can't use presigned links |
| Deleting unfinished uploads after 7 days | Sometimes | A cleanup job in the app |
| Keeping deleted files (`.backups()`) | Sometimes | Refuse in production, warn otherwise |
| Events for `#[on_upload]` | Often | Poll the bucket's listing |

Polling compares listings with a table of keys and etags already seen, and puts new files into the `app-uploads`
queue. It is slower than events, and its cost grows with the number of files.

### Graceful shutdown

Neither HTTP server stops cleanly today: the accept loops in `rondine-local/src/serve.rs` and
`rondine-gcp/src/server.rs` run until the process ends. Both new targets need this on SIGTERM:

1. Stop accepting connections and taking new messages, changes and schedules.
2. Close SSE streams, so clients reconnect elsewhere with `Last-Event-ID`.
3. Let running requests and handlers finish, up to a limit.
4. Send waiting telemetry, then exit.

Requests may take 225 s and scheduled runs 14 minutes. Work cut off by the limit runs again if it came from a queue,
a change or a schedule. A plain request is lost, so the limit should cover the app's longest endpoint.

### Calls between apps

Each app is deployed on its own, as on the clouds, and `ctx.call` reaches the other one directly:

| | `k8s` | `server` |
|---|---|---|
| An app is | Its own Deployment, with a Service in front | Its own process and SQLite file |
| Address | The Service's name inside the cluster | A local port |
| Private app | No route from the gateway | No entry in Caddy |
| Who is calling | A service account token, issued for the called app only | A secret per pair of apps, created by `rondine up` |

Being able to reach an app is not permission to call it: every pod in a cluster can normally reach every other one.
On the clouds, the cloud checks the caller. Here Rondine's runtime in the called app has to do it: `rondine up` for the
caller adds it to the called app's list, and the runtime compares the token with that list. A NetworkPolicy can come
on top, but not every cluster enforces them.

This covers apps on the same machine or in the same cluster.

### Schedules

There is no scheduler from the provider here, so the app's own processes start the runs. The rules are the same on
both targets:

- **One run per due time.** Whoever inserts the row `(schedule, time)` first runs the handler.
- **A run isn't lost when its process dies.** The row holds a state and a lease that expires. Another worker, or
  the same process after a restart, then takes the run over. So a handler can run twice for one due time, as everywhere
  in Rondine. A run that fails is tried again, up to a limit.
- **Missed times become one run.** If nothing was running when a schedule was due, only the latest missed time runs, as
  soon as a worker is back. `rondine-local` already does this.

A Kubernetes CronJob isn't used: it starts a new pod for every run, can occasionally start twice, and doesn't exist on
`server`.

### Long jobs

[`rondine-jobs`](../../crates/rondine-jobs/src/lib.rs) was merged after the first version of this design. A job only
reads and writes files through links, so it needs no access to the database.

- **`k8s`**: a Kubernetes Job per attempt, with `backoffLimit: 0` and `restartPolicy: Never`, because Rondine decides
  whether to try again. The app's service account may create and delete Jobs. Whoever can create a Job can also use the
  other service accounts and Secrets of that namespace, so each app needs a namespace of its own.
  Kubernetes keeps finished Jobs forever by default. Rondine deletes a Job once its end is recorded, and sets
  `ttlSecondsAfterFinished` to a day in case that didn't happen.
- **`server`**: a job written in Rust runs as a process of its own in a systemd unit, with limits for memory and
  processors, so it can't take the app down. A custom image needs a container runtime such as Podman, installed only if
  an app has such a job. Jobs share the machine, so `preview` refuses a size that doesn't fit.

## The `server` target

```mermaid
flowchart LR
  I[Internet] --> C[Caddy, HTTPS] --> A[App process]
  A --> D[(SQLite)]
  A --> S[(S3: files)]
  D --> L[Litestream] --> B[(S3: database backup)]
```

```rust
server::target("vps").ssh("deploy@example.com").domain("app.example.com")
    .storage(s3("https://…").region("…"))
```

`rondine up` copies the binary over SSH, installs the systemd units and the Caddy configuration, and checks that
the app answers. The server needs no container runtime, except for jobs with a custom image. Releases are kept side by
side, so a failed check goes back to the last one.

### What has to change in the local runtime

| Problem in `rondine-local` | Change |
|---|---|
| Presigned links use the listener's address (`http://127.0.0.1:8700`) | Use S3 links, or a public base URL if files stay on disk |
| `PRAGMA synchronous = NORMAL` can lose the last commits in a power cut | `FULL` |
| No graceful shutdown | [As above](#graceful-shutdown). systemd holds the socket, so connections wait during a deploy |
| `rondine start` uses a fixed encryption key that isn't secret | `rondine up` generates one. Tell the owner to keep a copy off the machine |
| Rows are never deleted from `changes`, so the database grows forever | Delete delivered rows once every reader has passed them |
| An attempt is counted only after a handler fails, so a message that crashes the process is retried forever | Count the attempt before running the handler |
| A scheduled run is recorded as done before its handler starts, so a crash or an error loses it | [A state and a lease](#schedules) |
| Changes wait while a scheduled run is working, for up to 14 minutes | Run schedules on their own |
| `purge_expired` scans the whole index table every 200 ms | Delete index rows with their document, and purge every minute |
| A failing change holds back the changes of all partitions, for up to 5 attempts | Hold back only its own partition |
| All database work shares one locked connection | Fine for small apps. Add read connections when measurements ask for it |

Tests and `rondine start` should keep using the same code, so these are changes to `rondine-local`, not a copy of it.

### Backup and recovery

[Litestream](https://github.com/benbjohnson/litestream) copies SQLite's changes to S3 continuously. It is
asynchronous: when the machine is lost, so are the last writes it hadn't copied yet, normally about a second's worth.
Its README still calls it beta.

Files belong in S3. On the machine's disk they would need a backup of their own, and unfinished uploads are stored
inside SQLite.

To recover: create a machine, run `rondine up`, restore the database, then start the app. The app must never start
with an empty database because the restore failed.

## The `k8s` target

```mermaid
flowchart TB
  LB[Load balancer]
  subgraph Z1[AZ 1]
    G1[Gateway] --> W1[Web pods]
    K1[Worker pods]
    P1[(Postgres primary)]
  end
  subgraph Z2[AZ 2]
    G2[Gateway] --> W2[Web pods]
    K2[Worker pods]
    P2[(Postgres standby)]
  end
  subgraph Z3[AZ 3]
    G3[Gateway] --> W3[Web pods]
    K3[Worker pods]
    P3[(Postgres standby)]
  end
  LB --> G1 & G2 & G3
  P1 -- sync --> P2 & P3
  P1 --> S[(S3: files and backups)]
```

All web and worker pods use the primary. Web and worker pods run the same image in two modes, so a backlog in a queue
doesn't slow down requests.

```rust
k8s::target("ik").context("infomaniak-prod").region("dc4-a")
    .zones(["az-1", "az-2", "az-3"])
    .always_on(3).max_instances(30)
```

### What each feature becomes

| Rondine | Kubernetes |
|---|---|
| Endpoints | A Deployment and an autoscaler |
| Documents and indexes | Postgres tables |
| Change feed | An outbox table, written in the document's transaction |
| Queues, delays, dead letters | Postgres tables, read with `FOR UPDATE SKIP LOCKED` |
| Schedules | Workers insert `(schedule, time)` under a unique key; one wins. [Rules](#schedules) |
| Files | [S3 or Azure Blob](#file-storage) |
| Calls between apps | [A Service per app](#calls-between-apps) |
| Long jobs | [Kubernetes Jobs](#long-jobs) |
| Secrets | Kubernetes Secrets. Keep a copy of the encryption key elsewhere |
| `always_on`, `max_instances` | Minimum and maximum replicas |
| `rondine logs` | Pod logs, which end with the pod. Longer needs a log store |

Postgres also holds the queues, instead of NATS or Kafka, so there is **one stateful system to keep available**.

`up` applies resources with server-side apply and finds its own by label. The image needs a registry that the cluster
can pull from.

### Rules for the Postgres adapter

- **Order of changes.** The contract asks for order per partition, but sequence numbers don't follow commit order. Each
  write takes `pg_advisory_xact_lock` on a hash of `(table, partition)` before it takes a number. Writes to one
  partition then run one after the other.
- **Sort order.** Declare key columns `COLLATE "C"`. A language's collation would sort keys differently from the other targets.
- **Documents as text, not `jsonb`.** Postgres [refuses `\u0000` in `jsonb`](https://www.postgresql.org/docs/current/datatype-json.html).
  Queries only use keys and declared indexes, so nothing needs it. Patches read the row `FOR UPDATE`, then use
  `WriteOp::resolve`.
- **No open transaction while a handler runs.** Take a lease with an expiry, run the handler, then delete the row, as
  `rondine-gcp/src/outbox.rs` does. Renew leases for long handlers.
- **Count an attempt when the message is taken**, so one that crashes the pod still reaches the dead letters.
- **Connections.** `max_instances` times the pool size must stay below Postgres's limit. `preview` checks it. Otherwise
  use PgBouncer in transaction mode, which works with transaction-level advisory locks.

### Surviving the loss of an AZ

**Postgres** runs on [CloudNativePG](https://github.com/cloudnative-pg/cloudnative-pg), with one instance per AZ:

```yaml
instances: 3
postgresql:
  synchronous:
    method: any
    number: 1
    dataDurability: required
    failoverQuorum: true
```

- A commit waits for one standby, so every write takes a round trip to another AZ.
- [`failoverQuorum`](https://github.com/cloudnative-pg/cloudnative-pg/blob/main/docs/src/failover.md) stops a standby from
  being promoted if it might lack an acknowledged write. With one standby already down, losing the primary
  therefore stops writes until someone acts. That is the right choice for this target.
- Writes fail during a failover. Handlers from queues and changes try again; clients see errors.

**Pods** spread over zones with `topologySpreadConstraints` and `nodeTaintsPolicy: Honor`. The default, `Ignore`, still
counts the nodes of a dead zone and can keep replacement pods waiting. Pods also stay 300 s on an unreachable node
by default, so lower `tolerationSeconds`. Add PodDisruptionBudgets for maintenance.

**Nodes** need a pool in each AZ, sized so that two AZs carry the full load.

**The gateway** has to allow 14-minute streams. Don't build on ingress-nginx, which
[has been retired](https://www.kubernetes.io/blog/2025/11/11/ingress-nginx-retirement/).

### Restore

CloudNativePG [restores into a new cluster](https://github.com/cloudnative-pg/cloudnative-pg/blob/main/docs/src/recovery.md),
never in place. That fits the two steps Rondine has: `rondine restore` creates the cluster, and `rondine repoint`
moves the app to it.

It also brings back old queues, changes and schedule records. Clear those tables in the copy before the app uses it, so
work isn't done twice. Backups can go to S3, Azure Blob or Google Cloud Storage.

### What a cluster must offer

`preview` checks for these, and nothing else is assumed:

- a storage class with persistent volumes
- a working `LoadBalancer` service
- `topology.kubernetes.io/zone` labels on nodes, for more than one AZ
- file storage, as above

## Infomaniak

None of this is confirmed by Infomaniak. It comes from excerpts of third-party pages, which should be read in full
or replaced by an answer from support.

| Question | What was found |
|---|---|
| Does managed Kubernetes offer several AZs? | A [public configuration](https://github.com/brawer/production/pull/20) names `az-1` to `az-3` in `dc4-a` |
| Are the AZs separate sites? | [One review](https://c9group.dev/en/articles/infomaniak-european-cloud-review) suggests they may share a data centre |
| Do the control plane and load balancer survive losing an AZ? | Unknown |
| Can a volume move between AZs? | Unknown. The design works if it can't |
| Does S3 storage send events and support CORS and lifecycle rules? | Unknown. `preview` will test it |
| Can instances use `/dev/kvm`? | [One undated report](https://hackmd.io/@Alexandra-ASSAGA/H18lx2xyze) says no. Only needed for Firecracker |

If the AZs share a site, three of them don't protect against losing it. Keep backups in a second region, and add a
Postgres replica cluster there if restoring from backup takes too long.

## Firecracker and sandboxes

Firecracker isolates code that you don't trust. It fits the Sandboxes item on the roadmap: running code that a language
model wrote.

It needs `/dev/kvm`, so either bare metal or a provider that allows nested virtualization. Where there is none:

- run Firecracker workers on bare metal at another provider, or
- use gVisor on the cluster, which needs no KVM but isolates less strongly than a virtual machine.

Decide this in the design for Sandboxes. Nothing in `server` or `k8s` depends on it.

## Moving between targets

App code moves without changes, but data doesn't. A later `rondine export` and `rondine import` would copy documents and
files, first from `server` to `k8s`. Encrypted fields only stay readable if the encryption key moves too.

## Build order

| Step | Done when |
|---|---|
| 1. Fix the local runtime: attempts, schedules, growth, purging, partitions | Conformance passes, and each fix has a test |
| 2. Graceful shutdown | A deploy under load fails no request within the time limit |
| 3. `rondine-s3` | The conformance checks for files pass on AWS and two other providers |
| 4. `server` target | `up`, `preview`, `down` work, and a lost machine is recovered from S3 |
| 5. Postgres documents, changes, queues | Conformance passes, and concurrent writers see changes in order |
| 6. `k8s` target | `up`, `preview`, `down` work on a real cluster |
| 7. Calls and long jobs, on both targets | One app calls another private one, others are refused, and a job survives a deploy of its app |
| 8. Loss of an AZ | One AZ is cut off under load: no acknowledged write lost, no change out of order |

Steps 1 and 2 are useful on their own. Step 5 carries the most risk, and needs only a plain Postgres.

## Open questions

- Should `server` and `k8s` share the Postgres adapter, with SQLite only for local use? This design says no, because
  SQLite needs no second service and Litestream makes backup simple.
- Should `k8s` create the Postgres cluster, or also accept an existing Postgres? Managed databases would remove the
  hardest part to operate, where a provider has them.
- Should apps be able to scale to zero on `k8s`? It saves little while Postgres and the nodes keep running.
- How are service account tokens checked: by asking the cluster each time, or with its public keys? The keys are faster, but
  not every provider publishes them where pods can read them.
