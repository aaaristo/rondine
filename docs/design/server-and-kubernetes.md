# Design: `server` and `k8s` targets

**Status:** proposal, 2026-12-30. The [build order](#build-order) says what is built. The `server::`, `k8s::target` and Azure storage APIs are
sketches. Statements about the code refer to commit `96c259c`, except those about long jobs and fan-out. Knative
and many apps per cluster were added on 2026-12-31. On 2027-01-01, `k8s` moved
before `server`, and has to work without outside services.

## Summary

Rondine should gain two targets that work on almost any provider, including European ones such as
Infomaniak:

- **`k8s`**: many apps on one cluster that survives losing an availability zone (AZ). [Knative](https://knative.dev)
  runs the apps and stops idle ones. They share one replicated Postgres and an object storage, the provider's or one in the cluster.
- **`server`**: one machine, for the lowest cost. The local runtime, made safe to put online: one process,
  SQLite, and continuous backup to S3.

**Why:** an app should always have somewhere to run, also where no cloud is allowed or wanted. `k8s` is serverless on your own
cluster: apps sleep when nobody uses them, and start again when there is work. The cluster itself keeps running, and somebody has
to look after it.

Build `k8s` first, because it serves that purpose best. `server` follows and reuses its storage and graceful shutdown.

Neither needs Firecracker, because both run the owner's own code. See [Sandboxes](#firecracker-and-sandboxes).

## Goals and limits

Goals:

- App code stays the same on every target. Only the deploy crate changes.
- Both targets pass `rondine-conformance`, like the four cloud adapters.
- There is still no state file: names and labels in the target are the state.
- On `k8s`, losing one AZ loses no acknowledged document write or queued message.
- On `k8s`, an app that nobody uses has no pods, and still wakes for requests, messages and schedules.
- On `k8s`, everything can run [without any outside service](#without-outside-services), for example in your own data centre.

Limits:

- SQL stays inside the adapters. It doesn't become an app feature, which the [roadmap](../../ROADMAP.md) rules out.
- `server` is not highly available.
- `k8s` costs money while idle: nodes, load balancer, Postgres and Knative always run. Only the apps stop.
- The apps of a cluster belong to one owner. They are kept apart, but not as strictly as hostile tenants need.
- Failover to a second region is manual. Replication works only between local regions today.
- Hosted models (`ctx.authorize`) have no equivalent here. Apps use a provider with a key.

## Which target to use

| Need | Target | Cost while idle | What you give up |
|---|---|---|---|
| Lowest cost, least work | Cloudflare, Google Cloud or AWS (exist today) | Near zero | Choice of provider |
| Lowest cost on any provider | `server` | One small machine | High availability |
| Many apps on a cluster you already have | `k8s`, one Postgres instance | The shared parts, once for all apps | High availability |
| Many apps that must survive losing an AZ | `k8s`, three AZs | Three or more nodes, load balancer, volumes | Low cost |

For a single small app, Kubernetes is not the cheap option: the shared parts remain when the app sleeps. They pay off
when many apps use them. Many small apps that can live without high availability are cheapest on one `server`.

## Shared parts

### File storage

Most providers offer S3-compatible storage, but not all. Azure Blob Storage has its own API, and a cluster on
your own hardware has nothing until you install it. So storage is a setting of the target:

```rust
k8s::target("infomaniak").storage(s3("https://…").region("…"))   // the default
k8s::target("aks").storage(azure_blob("account"))
k8s::cluster("onprem").storage(k8s::in_cluster())         // for your own hardware, shared by its apps
```

**`rondine-s3`** is a crate of its own, which `rondine-aws` uses too. It also has the settings of buckets: CORS,
deleting unfinished uploads, keeping deleted files. `AzureBlobStore` can be extracted from `rondine-azure` the same way.

Outside AWS, both `request_checksum_calculation` and `response_checksum_validation` are `WhenRequired`. The
SDK's default checksums are refused by some compatible stores.

"S3-compatible" varies, so `rondine preview` tests the storage instead of trusting a list of providers
(`rondine_s3::check`). It does so in a new bucket with a random name, which it deletes again: the test changes the settings of the bucket
and leaves files there, and before the first `up` the app's own buckets don't exist. So the key must be allowed to
create buckets.

| Rondine needs | Likely gap | If it is missing |
|---|---|---|
| Presigned GET and PUT | Rare | Refuse |
| Uploads in parts, with presigned parts | Rare | Refuse |
| CORS rules | Sometimes | Warn: browsers can't use presigned links |
| Deleting unfinished uploads after 7 days | Sometimes | The app aborts them (`S3BlobStore::abort_unfinished`) |
| Keeping deleted files (`.backups()`) | Sometimes | Refuse in production, warn otherwise |
| Events for `#[on_upload]` | Often | Poll the bucket's listing |

Polling compares listings with a table of keys and etags already seen, and puts new files into the `app-uploads`
queue. It is slower than events, and its cost grows with the number of files. On `k8s`, every poll wakes the app, so
`preview` says so when an app would hardly ever sleep.

**`in_cluster()` is part of the first version,** because a cluster in your own data centre often has no object storage.
`rondine cluster up` then installs one, and the apps use it like any other through `rondine-s3`.

#### Files in the cluster

`in_cluster()` installs **[SeaweedFS](https://github.com/seaweedfs/seaweedfs)**, with its list of files in the shared PostgreSQL. It was compared with
[RustFS](https://github.com/rustfs/rustfs) on 2027-01-01, on kind with three nodes in three zones, while eight clients wrote files:

| | RustFS 1.1.0, three pods | SeaweedFS 4.60, three pods, two copies of each file |
|---|---|---|
| A node dies | No pause, nothing lost | A pause of 25 seconds, or 80 if PostgreSQL's primary was on it. Nothing lost |
| A node hangs for a minute | No pause, nothing lost | A pause as long as the node hangs. Nothing lost |
| One node after the other is down | 19 of 1,345 files unreadable two minutes later, even with repair set to its fastest | All 904 files fine |
| A disk is lost, after another node was down | Of 4,301 files, 357 were missing and **53 came back in an older version**, without an error | Copied anew within 90 seconds, then all 2,508 files fine without another node |
| From one node to three | Not possible with the same data | While files are written, without a failed write |

A pause is better than an old version that nobody notices, so SeaweedFS it is. RustFS would be the better one if it repaired what a node missed. Not
tried: [Ceph](https://github.com/rook/rook) with Rook, which is the most to operate. [MinIO](https://github.com/minio/minio) is no longer maintained, and
[Garage](https://garagehq.deuxfleurs.fr/documentation/reference-manual/s3-compatibility/) has no versioning, so `.backups()` wouldn't work.

- **As many copies as the rest.** With three nodes or more there are three pods, and every file is on two of them, in different zones if there are
  three. With fewer nodes there is one of each. Growing happens by itself, as with Postgres; going back isn't supported.
- **The list of files is in PostgreSQL,** in a database of its own. So there is still one system that decides what was confirmed, and files pause when
  it does, which the apps do too.
- **SeaweedFS repairs nothing unless it is told to.** Every minute it gets the task to make missing copies, and to delete uploads that nobody
  completed after 7 days. A confirmed file has been written to the disk of both pods, not only to their memory.
- **Only S3 is open.** The other ports need a certificate that only the pods have; without that, any pod in the cluster could read and change
  files. Inside the cluster, S3 itself isn't encrypted.
- **It sends nothing to its makers,** which it would by default.
- **An address outside,** `files.<domain>`, because links have to work from a browser. It goes through Knative's gateway without a `DomainMapping`:
  that would change the host name, which is part of a link's signature. An app can't have the name `files` then. Without a domain, `preview` says that links only work inside.
- **One key can be limited to one app's buckets,** so two apps can't read each other's files. Tried by hand, with everything from listing to copying; each
  app gets its key with the [`k8s` target](#cluster-and-apps).
- **The files are only in this cluster.** `preview` says so. Backups of Postgres must not be lost together with them, so they need a second place.
- **Taking it away** is refused while it has buckets; `rondine cluster down --delete-data` deletes them too.

`.storage(s3("https://…").region("…"))` uses one that is there already. `cluster up` takes its key from `RONDINE_STORAGE_ACCESS_KEY` and
`RONDINE_STORAGE_SECRET_KEY`, and keeps it in the cluster.

### Graceful shutdown

Both HTTP servers, the one in `rondine-local` and the one in `rondine-gcp`, share the code in
`rondine-fetch/src/server.rs`. On SIGTERM they:

1. Stop accepting connections and taking new messages, changes and schedules. Connections that are already open may
   bring one more request for 200 ms, because it may have been on its way.
2. Close SSE streams, so clients reconnect elsewhere with `Last-Event-ID`. Only answers to a `GET`
   that have sent an event with an ID are closed: nobody can resume the others, such as the answer of a model to a `POST` in
   `examples/chat`, so they count as running requests.
3. Let running requests and handlers finish, up to a limit.
4. Send waiting telemetry for up to 3 s, then exit. This also works if a handler never gives its thread back.

On `k8s`, step 1 needs nothing for background work: it arrives [as requests](#the-dispatcher).

Requests may take 225 s and scheduled runs 14 minutes. Work cut off by the limit runs again if it came from a queue,
a change or a schedule. A plain request is lost, so the limit should cover the app's longest endpoint where the platform
allows it:

| | Limit | Why |
|---|---|---|
| `rondine-local` | The longest `timeout` of the app's endpoints, at least 25 s | Whoever starts the process has to wait longer than that, plus 3.5 s, before killing it |
| `rondine-gcp` | 6 s | Cloud Run [kills the container 10 s after SIGTERM](https://docs.cloud.google.com/run/docs/container-contract). It normally waits for running requests before it sends the signal |

In the local runtime an attempt cut off by the limit doesn't count, or a message with `max_attempts = 1` would be set
aside instead of handled again. On Cloud Run it counts, because Pub/Sub does the counting.

Ctrl+C isn't SIGTERM: it ends the process at once, so `rondine start` stops quickly.

### Calls between apps

Each app is deployed on its own, as on the clouds, and `ctx.call` reaches the other one directly:

| | `k8s` | `server` |
|---|---|---|
| An app is | Its own namespace and Knative Services | Its own process and SQLite file |
| Address | The Knative Service's name inside the cluster, which also wakes it | A local port |
| Private app | Visible only inside the cluster (`cluster-local`) | No entry in Caddy |
| Who is calling | A key per pair of apps, which follows from the called app's own | A secret per pair of apps, created by `rondine up` |

Being able to reach an app is not permission to call it: every pod in a cluster can normally reach every other one.
On the clouds, the cloud checks the caller. Here Rondine's runtime in the called app has to do it. A NetworkPolicy can come
on top, but not every cluster enforces them.

On `k8s`, every app has a key. `rondine up` for the caller derives another one from the called app's key and the caller's name, and puts it
into the caller's Secret. Each call is signed with it, for two minutes: its method, path, query string and body, and who calls. The called app
derives the same key from its own and the name, so it needs no list, and the right works at once, without a new version of the called app.
A private app answers everything that isn't signed like this with 403. An app that isn't private takes calls from anybody, as on the clouds.

- **Why no service account token,** as the first version of this design said: the called app would have to ask the cluster about every
  call, or check the token with public keys, which not every provider publishes. Calls would then also fail whenever the cluster's API
  does, which no request of an app otherwise needs. And `up` would have to change the called app for every new caller.
- **What it can't do:** there is no list from which to strike a caller. One that no longer declares the call loses its key with the next `up`, but
  whoever has copied the key can go on. Only a new key of the called app ends that, and its callers then have to be deployed again;
  `preview` shows it for each of them.
- **Order.** The called app has to be there first. `up` refuses otherwise, and a project with several apps deploys them in the right order.

This covers apps on the same machine or in the same cluster.

### Schedules

There is no scheduler from the provider here. On `server`, the app's process starts the runs. On `k8s` the app may be
asleep, so the [dispatcher](#the-dispatcher) wakes it, and the app then starts the run. The rules are the same on both:

- **One run per due time.** Whoever takes the row of the schedule first runs the handler. There is one row per schedule, not one per
  `(schedule, time)`: runs of one schedule never overlap, a missed time needs no row, and old rows don't have to be removed.
- **A run isn't lost when its process dies.** The row holds a state and a lease that expires. Another instance, or
  the same process after a restart, then takes the run over. So a handler can run twice for one due time, as everywhere
  in Rondine. A run that fails is tried again, up to a limit.
- **Missed times become one run.** If nothing was running when a schedule was due, only the latest missed time runs, as
  soon as the app is back. `rondine-local` already does this.

Kubernetes CronJobs aren't used: each run would start a pod of its own, and could occasionally start twice.

### Long jobs

[`rondine-jobs`](../../crates/rondine-jobs/src/lib.rs) was merged after the first version of this design. A job only
reads and writes files through links, so it needs no access to the database.

- **`k8s`**: a Kubernetes Job per attempt, with `backoffLimit: 0` and `restartPolicy: Never`, because Rondine decides
  whether to try again. The app's service account may create and delete Jobs, and only the pods of `work` have its token. Whoever can
  create a Job can also use the other service accounts and Secrets of that namespace, so each app needs a namespace of its own. They could
  also give its pod the disks of the node, and so all apps. So the namespace of an app with jobs only admits pods that fit
  Kubernetes' [`baseline`](https://kubernetes.io/docs/concepts/security/pod-security-standards/). The job itself gets no token.
  What a Job is like is part of a version of the app, so an attempt always runs the code that started it, and a deploy doesn't touch it.
  Kubernetes keeps finished Jobs forever by default. Rondine sets `ttlSecondsAfterFinished` to a day. The first version of this design deleted
  a Job once its end was recorded, but the log of a pod goes with it, and nobody could read why a job failed.
  A job with a base image needs `.registry(..)`, also on a cluster made with kind: that is where Rondine puts the two together.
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
| No graceful shutdown | Done, [as above](#graceful-shutdown). systemd holds the socket, so connections wait during a deploy |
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
  LB[Load balancer] --> GW[Gateway: Kourier]
  subgraph shared[Shared by all apps, spread over three AZs]
    GW
    KN[Knative: starts and stops pods]
    DI[Dispatcher]
    PG[(Postgres: one database per app)]
  end
  subgraph orders[Namespace of app orders]
    OW[web]
    OK[work]
  end
  subgraph chat[Namespace of app chat, asleep]
    CW[web: no pods]
    CK[work: no pods]
  end
  GW --> OW
  GW -. a request wakes it .-> CW
  DI --> OK
  DI -. due work wakes it .-> CK
  PG -- what is due --> DI
  OW & OK --> PG
  OW & OK --> S3[(S3: files)]
```

Knative Serving gives Kubernetes the model of Cloud Run: a container gets requests, more instances when there are many,
and none when there are none. So the adapter follows `rondine-gcp`, where messages, changes and schedules also
arrive as requests under `/_rondine/events/`.

Knative is used for every app, also for a cluster with only one, so that there is one way to run and test.

### Cluster and apps

What the apps share is installed once. A deploy crate of its own, without an app, describes it:

```rust
fn main() {
    rondine_deploy::run_clusters([k8s::cluster("ik").context("infomaniak-prod").region("dc4-a")
        .zones(["az-1", "az-2", "az-3"])
        .domain("apps.example.com")
        .registry("ghcr.io/acme")
        .postgres(|p| p.disk_gb(50))
        .storage(k8s::s3("https://…").region("…"))])
}
```

`rondine cluster up` installs and upgrades Knative, its gateway, CloudNativePG, the shared Postgres and the [dispatcher](#the-dispatcher).
It keeps the settings in the cluster, where the apps' `up` reads them. `rondine cluster down` refuses while there are apps, databases, or
anything of Knative's or CloudNativePG's types that Rondine didn't create: with a type, Kubernetes deletes every object of it.

- **The releases are part of Rondine,** as their projects published them, so nothing is downloaded from GitHub and a change shows up in a
  review. Rondine changes them for the number of copies, and removes what an upgrade no longer has.
- **Upgrades.** Knative supports going up by one minor version at a time. Whoever skips versions of Rondine is told to install those in between.
- **What was there before stays.** A Knative or CloudNativePG that somebody else installed isn't upgraded, and keeps its gateway.
- **The domain is only for what Rondine deploys.** Each app gets a name of its own below it, see [below](#cluster-and-apps). Knative's
  setting for domains stays as it is, so other services of Knative in the cluster don't get a public address through it.

**`zones` is the only setting for availability.** It says where the shared parts go, and Rondine derives the number of copies:

| Zones | Shared parts | Survives the loss of |
|---|---|---|
| One, with one or two nodes | One copy of each | Nothing |
| One, with three or more nodes | Three instances of Postgres, two or more of the others, on different nodes | One node |
| Three or more | The same, in different zones | One AZ |

- **Without `zones`,** Rondine takes the ones it finds on the nodes, and shows them.
- **A listed zone without nodes** is an error, so nobody believes in a protection that isn't there.
- **Two zones count as one.** If they lose contact, neither has a majority, so neither can know whether the other is down. `preview`
  says so.
- **`preview` states the result in words:** "Survives the loss of one zone. No confirmed write is lost." It can only speak for what
  Rondine installs. The control plane, the load balancer and a storage outside the cluster are up to the provider, and so is whether the
  zones are really separate buildings.
- **Taking a zone away** moves its copies first. `preview` shows that, because it takes time. An instance of Postgres can't take its disk
  along, so a new one is made from the others, one at a time; if the primary has to go, another instance takes over before.
- **Copies never go away on their own.** If a zone that had nodes has none, or fewer than three nodes are left, `up` stops and says so: they
  may only be down. Going back from three instances of Postgres to one isn't supported.

An app then only says where it goes, and what differs from the defaults:

```rust
k8s::target("infomaniak").context("infomaniak-prod").registry("ghcr.io/acme")           // sleeps when idle
    .always_on(2).max_instances(30)                                             // always answers at once
```

`up` creates a namespace per app and environment, with a database, a database user, Secrets, a service account and two
Knative Services from the same image:

- **`web`** answers requests, calls from other apps and the pieces of a fan-out.
- **`work`** gets messages, changes, new files and schedules from the dispatcher. It is never public. A backlog in a
  queue then doesn't slow down requests.

It applies resources with server-side apply and finds its own by label.

- **Names.** The namespace, the database, its user and the address all have the name `<app>-<environment>-<target>`. So apps and
  environments can share a cluster, also production with others.
- **The address** is `https://<app>-<environment>-<target>.<domain>`, or `http://` if the cluster has no [certificate](#certificates). It has one level below the domain, so that one wildcard certificate
  fits all apps. Both services are private in Knative, and a `DomainMapping` leads from the public name to `web`. A private app just
  has none.
- **Apps are kept apart.** An app's database user may not connect to another database, which CloudNativePG sees to. In the storage in
  the cluster, each app has a key that only opens its own buckets. Its pods get no token for Kubernetes, except those of `work` if the app
  has [long jobs](#long-jobs). A storage outside the cluster is
  different: Rondine has one key for it, and its protocol has no way to make others. All apps then share that key, and `preview` says so.
- **The registry.** `.registry(..)` is where `up` pushes the image, as whom the developer signed in with `docker login`. If it isn't
  public, `.pull_secret("name")` names a secret in `rondine-system` that the cluster pulls with, and `up` copies it to the app. The
  developer's own password never goes to the cluster. A cluster made with kind needs no registry: `up` loads the image into its nodes.
- **A new version starts next to the old one,** and both work on what arrives. Each says which handlers it has, so a change for a
  handler that only the new one has waits for it. When the new one is ready, Rondine ends the old one's pods, and the new one
  declares that it is the only one. Knative tells an old pod to stop only after about half a minute, so that requests on their way still
  arrive. Until then it may also take new work, with the old code.
- **A version that doesn't start** is given up after 20 seconds of failing, or 10 minutes of silence. Rondine puts the one before back and
  lets that one declare the same, because otherwise changes would wait for ever for handlers that only the failed one had. Knative alone
  would go on sending requests to the old version, but `work` may have been replaced already.
- **`up` can be interrupted.** The namespace is marked as unfinished until one version has taken over everything. `preview` shows that, and the next `up` finishes it.

Not offered yet, and refused by name: an app's own domain, extensions, existing resources and outside secrets on this target.
Backups come with step 13; until then, a production environment has to say `.no_backups()`.

### What each feature becomes

| Rondine | Kubernetes |
|---|---|
| Endpoints | The Knative Service `web` |
| Documents and indexes | Tables in the app's database |
| Change feed | An outbox table, written in the document's transaction |
| Queues, delays, dead letters | Postgres tables, read with `FOR UPDATE SKIP LOCKED` |
| Schedules | A row per due time; the dispatcher wakes the app. [Rules](#schedules) |
| Fan-out | Requests to the app's own `web`, so Knative adds instances |
| Files | [S3 or Azure Blob](#file-storage) |
| Calls between apps | [A request to the other app's `web`](#calls-between-apps) |
| Long jobs | [Kubernetes Jobs](#long-jobs) |
| Secrets | Kubernetes Secrets. Keep a copy of the encryption key elsewhere |
| `always_on`, `max_instances`, `requests_per_instance` | Knative's own settings. [All of them](#settings) |
| `rondine logs` | Pod logs, which end with the pod. With sleeping apps a log store is needed almost at once |

Postgres also holds the queues, instead of NATS or Kafka, so there is **one stateful system to keep available**.

### Settings

Every default can be changed. There are three levels: the options that all clouds share, options for Kubernetes under
Kubernetes' or Knative's own names, and `patch` for everything else.

```rust
k8s::target("infomaniak").context("infomaniak-prod")
    .memory_mb(1024).max_instances(30).requests_per_instance(40)       // as on the clouds
    .cpu(0.25).cpu_limit(2.0)
    .scale_to_zero_after(15.minutes())
    .work(|w| w.memory_mb(2048).max_instances(5).requests_per_instance(4))
    .patch(k8s::Part::Web, json!({ "metadata": { "annotations": { "example.com/team": "shop" } } }))
```

For an app:

| Option | Default | What it sets |
|---|---|---|
| `memory_mb` | 512 | Memory request and limit |
| `cpu` | 0.1 | CPU request: what a pod is sure to get, and what it takes from a node's room |
| `cpu_limit` | none | CPU limit. Without one, a pod may use what is free on its node, also to start faster |
| `always_on`, `max_instances` | 0, 100 | `min-scale`, `max-scale` |
| `requests_per_instance` | 80 | `containerConcurrency` |
| `scale_to_zero_after` | 5 minutes | `scale-to-zero-pod-retention-period`: how long the last pod stays when there is nothing to do |
| `scale_down_delay` | 0 | `scale-down-delay`: how long to keep instances after a peak |
| `work(..)` | as `web`, but 10 requests per instance and never `always_on` | The same options for `work` alone |
| `storage` | the cluster's | [File storage](#file-storage) of this app, with a key of its own |
| `postgres` | shared | `dedicated()`, or `existing(..)` with the name of a secret that has the address and the certificate authority |
| `node_selector`, `toleration` | none | Which nodes the pods may use, also those of jobs |
| `patch(part, ..)` | none | Any other field of `web`, `work`, or the Jobs of the app (`k8s::Part::Jobs`) |
| `accept_data_loss` | no | Needed in production if the PostgreSQL can lose confirmed writes, see below |

For a cluster:

| Option | Default | What it sets |
|---|---|---|
| `zones` | those found on the nodes | Where the shared parts are spread, and [what they survive](#cluster-and-apps) |
| `replicas` | 2 with three nodes or more, else 1 | Copies of Knative, the gateway and the dispatcher |
| `postgres(..)` | 3 instances with three nodes or more, else 1 | Instances, memory, CPU, disk, storage class and Postgres's own parameters. `dedicated()` has the same options |
| `postgres(..durability(..))` | `required` | `preferred` keeps accepting writes with no standby, and can then lose the last ones |
| `backups` | 7 days | How long backups are kept, and where |
| `connections_per_app` | 20 | The limit in PgBouncer. Each of its copies counts for itself, so two copies get half of it each |
| `dispatcher_interval` | 1 minute | How often the dispatcher asks every app. [Apps tell it](#the-dispatcher) themselves when there is work |
| `registry`, `pull_secret` | none | Where the image of the dispatcher goes, and the secret to pull it with. Only a cluster made with kind needs no registry |
| `domain` | none | Addresses of the apps |
| `certificate` | none: HTTP, and `preview` says so | The name of a secret in `rondine-system` with the [certificate](#certificates) for `*.<domain>` |
| `authority` | none | An authority of your own that `rondine` and the apps trust besides the public ones |
| `images_from` | the registries of the releases | Your own registry for the images of the shared parts. `up` copies what is missing there |
| `patch(kind, name, ..)` | none | Any other field of an object that `cluster up` installs, such as the Deployment `activator` |

The numbers are a start, to be corrected once they are measured.

Rules:

- **`preview` shows every change**, and a setting that is removed goes back to its default, as on the clouds.
- **A patch wins over Rondine's own value**, and `preview` lists it. It can't change what Rondine relies on: names, labels
  that mark what it owns, the image, the service account and the `cluster-local` visibility of `work` and of private apps.
- **What Rondine doesn't set, it leaves alone.** Server-side apply records who set each field, so changes by other tools
  stay unless Rondine sets the same field. Then `preview` names the other tool.
- **A patch is merged.** `null` takes a field away, and in a list whose entries have names, such as variables, the entry of the same
  name is changed. Everything else is replaced.
- **Settings don't move data.** `postgres` and `storage` of an app are chosen before its first `up`. After that, another value is
  refused, because the app would begin without its data. `rondine down --delete-data` makes a new choice possible.
- **A database of somebody else belongs to one app.** Two apps with the same secret are refused, because they would mix their
  documents. `down --delete-data` leaves the database as it is, since Rondine didn't make it.
- **Numbers of instances.** PostgreSQL has one instance, or three and more: of two, neither could know whether the other is down. Each has
  a zone of its own, or a node without three zones. Going back to one isn't supported.
- **Weaker guarantees are said out loud.** With `preferred`, one Postgres instance or one replica, `preview` says what is
  lost. An environment with `.production()` has to confirm it with `.accept_data_loss()` for the first two.
- Some options need a Knative feature that is off by default, such as `podspec-nodeselector` and `podspec-tolerations`.
  `rondine cluster up` turns on those that Rondine has options for. For a patch that needs another one, `preview` says which.

### Settings that Knative needs

Some defaults of Knative, for [timeouts](https://github.com/knative/serving/blob/main/config/core/configmaps/defaults.yaml) and
[features](https://github.com/knative/serving/blob/main/config/core/configmaps/features.yaml), don't fit Rondine:

| Setting | Default | Rondine |
|---|---|---|
| `max-revision-timeout-seconds` | 600, less than the 14 minutes of a stream or a scheduled run | 900. The activator's `terminationGracePeriodSeconds` has to grow with it |
| `kubernetes.podspec-topologyspreadconstraints` | `disabled`, so pods can't be spread over AZs | `enabled` |
| `kubernetes.podspec-nodeselector`, `kubernetes.podspec-tolerations` | `disabled` | `enabled`, for the options of the same names |

They belong to the whole cluster. On one that already has Knative, `cluster up` shows them and asks before changing them; with `--yes` it
also needs `--change-knative`. If Knative's operator manages them, it would take the change back, so Rondine says what to set there.

Two more things are changed in the releases. Their disruption budgets ask for 80% of the pods, so with one or two copies no node could
ever be emptied; Rondine lets one pod go at a time. And the rules of Knative's webhooks are left to Knative, which writes them itself.

[Kourier](https://github.com/knative-extensions/net-kourier) is the gateway, because it is the smallest one for Knative.
It lets 14-minute streams through as it is: one that was silent for 13m50s arrived whole.

### The dispatcher

Knative wakes an app only for a request. The dispatcher turns due work into requests. It is the only new service that
Rondine has to write for this target, and takes the place of Pub/Sub, Cloud Tasks and Cloud Scheduler.

1. It asks each app's database what is due: changes, messages with new files, schedules, and upkeep.
2. It sends `work` a request per piece of work, up to a limit per app. Knative starts instances as needed.
3. The app claims a piece of work in its database, answers that it has one, runs the handler and records the end. The body of the answer
   ends when the handler does, so Knative knows that the pod is busy. Then the dispatcher sends the next request, until the app has nothing
   left to claim.

**The dispatcher only wakes; the app claims.** Leases, attempts and dead letters stay in the Postgres adapter. So the
dispatcher holds no state, two of them can run at the same time, and a request too many does no harm: the app finds
nothing to claim. A handler goes on if the dispatcher dies while it waits for it.

**What it may read.** In each database its user may read six views that say when something is due, and nothing else: no message and no
document. There is a view for each kind, because PostgreSQL would read whole tables to answer from a single one: with 300,000 messages
that took 137 ms instead of 3.5 ms. It connects to PostgreSQL itself and not through PgBouncer, which would keep a connection for each
app. It closes its own after 5 seconds without work. In a PostgreSQL of somebody else it uses the app's own address, because
Rondine can't make a user there.

**When it asks:**

- **When an app tells it.** After a commit that leaves work, the app says so, and repeats it until it is heard. So a message normally starts at
  once, and no awake app has to be asked every second. A pod that is told to stop says it once more.
- **When the next delayed message, lease or schedule is due.** It knows when from the answer before.
- **When a request has ended**, because that may have left more work.
- **Every app once a minute**, for what a process left that died before it could tell. `dispatcher_interval` changes that.

After a failure it waits 1 second, and up to a minute if it goes on.

**New files** in a storage announce themselves to nobody, so an app looks for them, if it has `#[on_upload]`. It looks at once after it has
stored a file itself. After it has given out an upload link, it looks every 10 seconds, and less and less often, until the link has expired.
Otherwise it looks once an hour, which wakes it. Files that somebody else puts into a bucket are therefore found within an hour.

**How both know each other.** Each app has a key, and both sign with one that is derived from it. [Calls](#calls-between-apps) work the same way. Nobody
without the key can start work, and the gateway leads nothing from outside to `work`.

**Where it knows the apps from.** The secret `dispatcher-apps` has an entry for each app, which `up` writes and `down` removes first. It is
the only object of Kubernetes that the dispatcher may read.

**Its image.** `rondine cluster up` builds the program, from the same version of Rondine as the project, and pushes it to the registry of the cluster, `.registry(..)`.
So nobody has to publish images of Rondine, and what runs is what the project's lock file says. A cluster made with kind needs no registry.

### Sleeping and waking

- The first request waits until a pod runs: scheduling, pulling the image if the node doesn't have it, and starting a
  small Rust program. It has to be measured. If a node has to be added first, it takes minutes, so keep room for a few pods.
- After the last request a pod stays for 5 minutes, so that the next one is fast. `scale_to_zero_after` changes that.
- An open SSE stream keeps an app awake.
- A schedule wakes its app every time. One that runs every minute means that the app never sleeps, and `preview` says so.
- Expired documents are deleted once a minute while a pod is awake. An app that sleeps is only woken for that when they have been expired for a day.
  Nobody can read them before that either.
- An app that must answer at once, or while an AZ fails, uses `always_on(2)` or more.

### One Postgres for all apps

Each app and environment has a database and a user of its own on the shared cluster. CloudNativePG creates both from
resources, and lets only the owner connect. What one app can take from the others needs limits:

- **Connections.** All apps together must stay below Postgres's limit, so they connect through PgBouncer in transaction
  mode, with a limit per user. Sleeping apps hold none.
- **Load.** A slow query of one app slows down all. A statement timeout helps; an app that needs more gets
  `.postgres(dedicated())`, a Postgres cluster of its own.
- **Upgrades and failovers** affect all apps at the same time.

### Rules for the Postgres adapter

- **Order of changes.** The contract asks for order per partition, but sequence numbers don't follow commit order. Each
  write takes `pg_advisory_xact_lock` on a hash of `(table, partition)` before it takes a number. Writes to one
  partition then run one after the other.
- **Who delivers a partition.** A table has one row for each partition with changes waiting, with the lease on it. Finding work
  doesn't depend on how many changes wait. Whoever removes the row takes the lock above first, so a change that is being written isn't
  forgotten. A change that failed 5 times is set aside, and the later ones go on.
- **Only changes that somebody wants** are kept: those of tables with an `#[on_change]` handler. The database knows which ones,
  because every process names its handlers when it starts. So an old version also keeps changes that only the new one handles.
- **Two versions work side by side** during a deploy. Each takes only messages and schedules it has a handler for. Several handlers can
  want the same change or new file, so a version leaves those of a table, or all new files, alone if it lacks a handler that any
  other version has for them. They wait for the other version or for the end of the deploy.
- **Every deploy ends with `settle`,** also one that changed nothing, and one that failed: then the version that stays calls it.
  It makes that version the only one that counts. Schedules get their new times, and changes that it has no handler for are deleted.
  Without it, changes and new files can wait forever, and a schedule keeps its old time. Messages that no version
  has taken for 7 days become dead letters.
- **If both versions know a queue,** `max_attempts` of the one that takes the message counts.
- **A change handler that hangs** keeps the later handlers of its table from getting that change, because they run one after the other.
- **Partitions are hashes.** An index entry has at most 2704 bytes, and the keys of an index entry and its document up to 4092.
  So indexes use a SHA-256 of the table and the partition key, and only sort keys as they are.
- **Sort order.** Declare key columns `COLLATE "C"`. A language's collation would sort keys differently from the other targets.
- **Documents as text, not `jsonb`.** Postgres [refuses `\u0000` in `jsonb`](https://www.postgresql.org/docs/current/datatype-json.html).
  Queries only use keys and declared indexes, so nothing needs it. Patches read the
  document after taking the lock of its partition, then use `WriteOp::resolve`.
- **No open transaction while a handler runs.** Take a lease with an expiry, run the handler, then delete the row, as
  `rondine-gcp/src/outbox.rs` does. Renew leases for long handlers, in
  a task of its own, because a handler that computes keeps its own task from running. A handler has as long as on the clouds: 9
  minutes, and 14 for a schedule. Then it is ended, and that counts as a failed attempt. One that can't be ended, because it never waits for
  anything, loses its lease. A failed renewal is tried again after 2 s, and a handler ends 5 s before its lease does.
- **Count an attempt when the message is taken**, so one that crashes the pod still reaches the dead letters.
- **Nothing that lasts longer than a transaction**, because of PgBouncer: no session-level locks, no `LISTEN` and no prepared
  statements. `pg_advisory_xact_lock` is fine.
- **The database's clock decides** what is due and which lease has ended, so the nodes' clocks don't have to agree. Use
  `statement_timestamp()`: with `clock_timestamp()`, Postgres reads all waiting work to find what is due.
- **Connections are encrypted,** and PgBouncer refuses others. The app checks the server's name against the authority of CloudNativePG. That
  one is renewed every 90 days but keeps its key, so an app's copy of it stays valid.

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

**Knative, its gateway and the dispatcher** need at least two replicas each, in different AZs. Without them no app wakes.

**Pods** of apps with `always_on(2)` or more, and those of the shared parts, spread over zones with
`topologySpreadConstraints` and `nodeTaintsPolicy: Honor`. The default, `Ignore`, still counts the nodes of a dead
zone and can keep replacement pods waiting. Pods also stay 300 s on an unreachable node by default, so lower
`tolerationSeconds`. Add PodDisruptionBudgets for maintenance.

**Nodes** need a pool in each AZ, sized so that two AZs carry the full load.

A sleeping app isn't affected: it wakes in an AZ that is left. One with a single instance in the lost AZ doesn't answer
until Knative has replaced it.

### Restore

CloudNativePG [restores into a new cluster](https://github.com/cloudnative-pg/cloudnative-pg/blob/main/docs/src/recovery.md),
never in place, and always all databases of a cluster. Restoring one app must not take the others back, so
`rondine restore`:

1. restores the backup into a temporary cluster
2. copies only this app's database into the shared cluster, under the name of the copy, such as `r2612281400`
3. clears the queues, changes and schedule records in the copy, so work isn't done twice
4. deletes the temporary cluster

`rondine repoint` then moves the app to the copy. The time and disk space this takes depend on the data of all apps, not
only of this one. Backups can go to S3, Azure Blob or Google Cloud Storage.

### What a cluster must offer

`preview` checks for these, and nothing else is assumed:

- a Kubernetes version that the chosen releases of Knative and CloudNativePG support: 1.35 or newer for the first ones
- the right to install cluster-wide resources, for `rondine cluster up` only
- a storage class with persistent volumes
- a working `LoadBalancer` service
- `topology.kubernetes.io/zone` labels on nodes, for more than one AZ
- file storage, as above

### Creating the cluster

Nobody should have to learn a provider's console before the first deployment. So Rondine can also create the cluster, where the
provider offers **managed Kubernetes** and runs the control plane itself:

```rust
k8s::cluster("own").on(infomaniak("dc4-a")).zones(["az-1", "az-2", "az-3"])
k8s::cluster("own").on(digitalocean("fra1").machine("s-4vcpu-8gb").nodes(3..=10))
k8s::cluster("own").context("our-data-center")       // bring your own: Rondine only installs into it
```

`rondine cluster up` creates the cluster if there is none, then installs the shared parts. `rondine cluster up --local` creates a test
cluster on a laptop, with [kind](https://kind.sigs.k8s.io) in Docker. It needs no deploy crate, has one node, and its apps answer at
`http://<app>.localhost:8080`. In your own data centre you bring the cluster, and so does everyone whose provider has no managed Kubernetes:
running a control plane on bare machines is out of scope.

**Rules**

- **It costs money from the first hour.** `preview` shows the price per month, or says that it doesn't know it. `cluster up` asks before it
  creates anything.
- **Sizes and numbers of nodes have defaults:** 2 CPUs and 4 GB, and 3 to 6 nodes in all. `.machine(..)` and `.nodes(..)` change them, the second
  for each zone. The provider adds and removes nodes between the two numbers.
- **The control plane is highly available** unless `.single_control_plane()` says otherwise. Without a spare, no app starts and Postgres can't fail
  over while it is down. On DigitalOcean the spare costs $40 a month.
- **What a provider can't change, Rondine refuses to change:** the size of the machines, the region, and an older version of Kubernetes. The way
  there is a second cluster. An upgrade of Kubernetes goes up by one minor version at a time. Without `.kubernetes(..)` a cluster keeps its version, and the provider
  installs patches.
- **A zone goes last and comes first.** `up` adds the nodes of a new zone before it moves the shared parts, and deletes those of an old zone after.
- **Names.** The cluster is `rondine-<name>`, its nodes `rondine` or `rondine-<zone>`. That is how an interrupted `up` or `down` goes on, and two
  clusters with the same name are an error. Groups of nodes with other names belong to somebody else, and stay until the cluster goes.
- **An order that got no answer isn't sent again,** because it might create a second cluster. The next `up` finds the first one.
- **The API token** comes from `DIGITALOCEAN_TOKEN` or `INFOMANIAK_TOKEN`, and is never saved.
- **`cluster down` refuses** while there are apps or data, or load balancers and disks that Rondine didn't order. It waits until the provider has
  taken back its own before it deletes the cluster: afterwards, nothing would.
- **If there is no cluster yet,** `rondine up` names the command that is missing, so that an agent can go on by itself.
- **`preview` says what the cluster survives.** With a provider without zones, `.zones(..)` is an error, and the sentence is "Survives the loss
  of one node, not of the data centre". It then suggests keeping backups in another one.

**What a provider's adapter does**

| Task | |
|---|---|
| Options | Regions, zones, Kubernetes versions, machine sizes, and prices if the API has them |
| Find | The cluster by its name, as there is no state file. Labels where they exist |
| Create | Name, version, region, highly available control plane if it is an option |
| Node groups | One per zone, with a minimum and a maximum of nodes |
| Storage | Buckets and keys in the provider's own object storage, [if it has one](#storage-of-a-new-cluster) |
| Access | A new kubeconfig each time, never saved. Some expire |
| Delete | With the disks and load balancers that Kubernetes created, which otherwise go on costing money |

#### Storage of a new cluster

If Rondine creates the cluster, it sets up the files too. Without `.storage(..)` it uses **the provider's own S3**, because files and
Postgres's backups are then still there when the cluster is lost. `.storage(s3(..))` chooses another one, and `in_cluster()` is only
for places that have none. Deleting a cluster never deletes buckets, unless asked to with `--delete-data`.

`cluster up` creates the bucket for Postgres's backups, `rondine-<name>-<hash>-<region>`, and a key for it, which only the cluster has. The hash is
needed because all customers share the names of buckets. The bucket is found again by what holds its key, whose name is the bucket's: a key at
DigitalOcean, a user at Infomaniak. `down` takes the key away and keeps the bucket. The backups themselves come with
[the restore](#restore), and the buckets of the apps with their `up`.

Read in the documentation on 2027-01-01, not tried:

| | Infomaniak | DigitalOcean |
|---|---|---|
| Keys by API | Yes, [EC2 credentials](https://docs.infomaniak.cloud/object_storage/s3/) of OpenStack, which [Infomaniak's own API](https://developer.infomaniak.com/docs/api) creates too | Yes, [`/v2/spaces/keys`](https://github.com/digitalocean/openapi/blob/main/specification/resources/spaces/key_create.yml) |
| A key for only one bucket | No. All users of a project are the same to the storage, so a bucket policy can't tell them apart | Yes, `read` or `readwrite` per bucket |
| Changing what a key may do | – | No, only its name. Rondine makes a new key and deletes the old one |
| Presigned links, uploads in parts, versioning | [Yes](https://docs.infomaniak.cloud/s3aas/features/) | [Yes](https://docs.digitalocean.com/products/spaces/reference/s3-compatibility/) |
| CORS, deleting unfinished uploads | Yes | Yes |
| Events for new files | No, "not configured" | None found |

- **No events on either,** so `#[on_upload]` [polls](#file-storage) there.
- **One app must not read another one's files.** At Infomaniak a key can't be limited to buckets, neither by itself nor by a policy. So each app gets
  a project of its own there, which the API can create. Until then `preview` says what the key for the backups reaches: every bucket of
  the cluster's project.
- **Infomaniak has two generations.** The one on Swift (`s3.pub1`) is being replaced; use the one on Ceph, with an address per region such as
  `s3.gva2.infomaniak.cloud`.
- **One sign-in is enough.** This design first assumed a second one at Infomaniak, for OpenStack. Its own API also creates the users and S3 keys of a
  project.
- **Backups go to another region** if the provider has one, such as `gva1` for a cluster in `gva2`. `.backups_in(..)` chooses it.

#### The providers

**Ten providers compared,** on 2027-01-01. Read in the API descriptions of DigitalOcean, OVH and Exoscale and in the Terraform
documentation of all ten; no API was called. All of them create, find, change and delete clusters and node groups, and hand out a kubeconfig.

| | Nodes in several zones | To note |
|---|---|---|
| Infomaniak | Yes, one zone per node group | No labels for clusters. The API has prices, but its documentation doesn't say in which form |
| Scaleway | Yes, one zone per node group | Can delete disks and load balancers with the cluster |
| STACKIT | Yes, a list per node group | |
| OVH | Yes, one zone per node group | Only with the `standard` plan, in some regions, and with a private network and gateway |
| IONOS | To check whether its zones are separate buildings | Needs a data centre first. Cores and memory instead of a machine size |
| DigitalOcean | No: [all nodes are in one data centre](https://docs.digitalocean.com/products/kubernetes/details/limits/) | The kubeconfig expires after 7 days by default, so Rondine asks for 4 hours. Can delete disks and load balancers too, if asked to |
| Exoscale | No, one zone per cluster | |
| Akamai, Vultr, UpCloud | No field for it found | On Vultr, a highly available control plane is an option |

**Infomaniak and DigitalOcean come first,** because they are opposites: one has zones, the other doesn't. If the same tasks fit both,
they should fit most others, which can come as extensions. AWS, Azure and Google Cloud aren't a goal, since Rondine runs
there without a cluster.

**Not known until it is tried on real accounts:** whether nodes at Infomaniak have the label `topology.kubernetes.io/zone` with the same names as in the
API (`up` stops if not), what Infomaniak does with disks and load balancers when a cluster goes, and how soon a new key works. The fake APIs of the
tests are made from the documentation, and are only as right as that.

OpenTofu knows all these providers, but it keeps a state file, which Rondine avoids.

### Without outside services

Some rules don't allow a cloud, or any connection to the outside. This is what an app then uses:

| Rondine | In your own cluster | State |
|---|---|---|
| Files | [`in_cluster()`](#files-in-the-cluster) | Works today |
| Sign-in | Any OpenID Connect service, such as Keycloak | Works today |
| Language models | `openai:<model>@https://…` with a server of your own that offers OpenAI's API | Works. Tested with a stand-in for the server, not with a real model |
| Email | Your own mail server by SMTP: `.var("EMAIL_SMTP", "smtp://shop@mail.acme.com:587")` | Works |
| Images | Your own registry: `.registry(..)` for apps, `.images_from(..)` for the shared parts | Works, for nodes with amd64 |
| Certificates | Your own authority: `.authority(..)` and `.certificate(..)` | Works |
| Logs and metrics | Your own OpenTelemetry collector: `otlp("https://…")` | Works. Tested with a stand-in for the collector |

SMTP is only for `k8s` and `server`. The clouds keep their own ways to send, and a local target never sends an email. It can't be seen in the
DNS whether a mail server of one's own delivers, so `preview` doesn't check that.

The test of this runs in a cluster whose nodes and pods can't reach the internet, which it checks first.

#### Images

`.images_from("registry.acme.com/mirror")` names every image of Knative, its gateway, CloudNativePG, PostgreSQL, PgBouncer and the
storage with its whole address behind that one, such as `registry.acme.com/mirror/ghcr.io/cloudnative-pg/postgresql:18.7-…`.

- **`cluster up` copies** what is missing, from registry to registry. Only the computer that runs it needs the internet, with the sign-in of `docker
  login` for the own registry. `preview` lists the copies. If it can't reach the origin either, the error says what to copy where.
- **Only the version for amd64** is copied, as the images of apps are also only for that. So an image whose release names it by its digest gets a tag made from
  that digest: one version alone has another digest than all together.
- **One secret** of `.pull_secret(..)` is enough. Apps without one of their own pull with it too, because a container of Knative runs in
  each of their pods.

#### An authority of one's own

`.authority(include_str!("../ca.pem"))` is trusted by `rondine` itself, for the registry and the storage, and by every app, for its sign-in service, models,
mail server, storage and telemetry. Apps get it in a variable with their next `up`.

- It is trusted **besides** the public ones, so nothing has to change for other addresses.
- A request with `public_only()` goes to an address that a user typed in. That never trusts it.
- **The nodes** pull images on their own, so whoever runs the cluster has to make them trust the registry.
- **Other programs** on the base image of a [job](#long-jobs) don't know it. Only what goes through `ctx` does.

#### Certificates

Rondine issues none. It takes one wildcard certificate for `*.<domain>` from a secret, because one is enough for all apps, and nothing has to be
issued when an app is created.

- Make the secret with `kubectl create secret tls`, or let cert-manager make it. A public authority asks for a proof in the DNS zone for a wildcard, and cert-manager can
  do that with many DNS providers. Rondine then needs no right to the DNS.
- **A new certificate in the same secret** is in use as soon as an app or its pods change, and after ten hours at the latest: the gateway doesn't watch
  the secret. That is enough for a renewal, which comes days before the old one ends. `rondine cluster up` has it read at once, and `preview`
  shows when it would.
- Requests by HTTP are redirected to HTTPS, also for links to files.
- With a Knative that somebody else installed, the certificate belongs there, and `.certificate(..)` is refused.

## Infomaniak

Only what links to Infomaniak's own documentation comes from there. The rest is from excerpts of third-party pages, which should be read in full
or replaced by an answer from support.

| Question | What was found |
|---|---|
| Does managed Kubernetes offer several AZs? | Yes, [its API](https://developer.infomaniak.com/docs/api) lists them for each region. A [public configuration](https://github.com/brawer/production/pull/20) names `az-1` to `az-3` in `dc4-a` |
| Are the AZs separate sites? | [One review](https://c9group.dev/en/articles/infomaniak-european-cloud-review) suggests they may share a data centre |
| Do the control plane and load balancer survive losing an AZ? | Unknown |
| Can a volume move between AZs? | Unknown. The design works if it can't |
| Does S3 storage send events and support CORS and lifecycle rules? | [Its documentation](https://docs.infomaniak.cloud/s3aas/features/) says no to events, yes to the others. `preview` will test it |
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
| 1. Fix the local runtime: attempts, schedules, growth, purging, partitions | Done in 0.0.12 |
| 2. Graceful shutdown | Done: a server stopped under load fails no request within the time limit |
| 3. `rondine-s3` | The conformance checks for files pass on LocalStack, SeaweedFS and RustFS in CI (done), then once on AWS and two other providers (not done: needs accounts) |
| 4. Postgres documents, changes, queues | Done: conformance passes, and concurrent writers see changes in order |
| 5. Shared parts: `rondine cluster up`, with Knative and Postgres, and `--local` | Done: it works on a new cluster and on one that has Knative, and can be repeated. Each row of the table for `zones` gives the stated copies. Only on kind; not yet with a provider's load balancer and disks |
| 6. Creating clusters with their storage: Infomaniak and DigitalOcean | Against fake APIs in CI, then once on real accounts: created, changed, found again without a state file, and deleted with nothing left that costs money |
| 7. Files in the cluster | Done: the conformance checks for files pass, and losing a node loses no file. Only on kind |
| 8. `k8s` target | Done, on kind: `up`, `preview`, `down` work on a real cluster, changes and schedules go on after a failed `up`, and two apps can't read each other's data |
| 9. Settings | Every option appears in `preview`, can be removed again, and a patch can't take over what Rondine owns |
| 10. Dispatcher and sleeping | Done, on kind: a sleeping app wakes for a request, a delayed message and a schedule. Killing the dispatcher loses nothing |
| 11. Calls and long jobs | Done, on kind: one app calls another private one, others are refused, and a job survives a deploy of its app |
| 12. Without outside services: SMTP, own registry and certificates | Done, on kind: an app with files, sign-in, a model and email works in a cluster that can't reach the internet |
| 13. Restore of one app | Its data goes back, and the other apps notice nothing |
| 14. Loss of an AZ | One AZ is cut off under load: no acknowledged write lost, no change out of order |
| 15. `server` target, with calls and long jobs | `up`, `preview`, `down` work, and a lost machine is recovered from S3 |

Steps 7 to 14 don't need step 6, so it can be built at the same time.

Step 2 is useful on its own. Step 4 carries the most risk, and needs only a plain Postgres.

## Open questions

- Should `server` and `k8s` share the Postgres adapter, with SQLite only for local use? This design says no, because
  SQLite needs no second service and Litestream makes backup simple.
- Should a whole cluster also be able to use an existing Postgres, not only a single app? Managed
  databases would remove the hardest part to operate, where a provider has them.
- How many apps can one dispatcher and one Postgres carry? Asking every database once a minute is cheap for hundreds of
  apps, but has to be measured.
- How long does a sleeping app take to answer, and is that good enough as the default? On kind, with the image on the node, a small app took
  0.9 s. With a provider's nodes, disks and load balancer it isn't measured yet.
