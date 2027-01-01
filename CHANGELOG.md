# Changelog

All notable changes to this project are documented in this file. All crates share one version.

## [Unreleased]

## [0.0.16](https://github.com/aaaristo/rondine/compare/v0.0.15...v0.0.16) - 2027-01-01

### Added

- custom domains ([#47](https://github.com/aaaristo/rondine/pull/47))
- *(email)* send email ([#44](https://github.com/aaaristo/rondine/pull/44))
- *(mcp)* connect to MCP servers ([#42](https://github.com/aaaristo/rondine/pull/42))
- user sign-in with OpenID Connect ([#43](https://github.com/aaaristo/rondine/pull/43))
- *(sandbox)* run Python code that a language model wrote ([#45](https://github.com/aaaristo/rondine/pull/45))
- [**breaking**] batches of up to 100 operations and 2 MB ([#40](https://github.com/aaaristo/rondine/pull/40))
- *(jobs)* messages to a running job ([#38](https://github.com/aaaristo/rondine/pull/38))
- base images and secrets for jobs, and a result for each operation with wf.all(..).each() ([#37](https://github.com/aaaristo/rondine/pull/37))
- *(gcp)* CPU settings for Cloud Run, with request-based billing by default ([#34](https://github.com/aaaristo/rondine/pull/34))
- run a handler for many inputs at the same time, with ctx.fan_out ([#32](https://github.com/aaaristo/rondine/pull/32))
- long jobs in containers, with the new crate rondine-jobs ([#29](https://github.com/aaaristo/rondine/pull/29))
- run a handler for every new file in a bucket, with #[on_upload] ([#28](https://github.com/aaaristo/rondine/pull/28))
- upload large files in parts, and go on after an interruption ([#27](https://github.com/aaaristo/rondine/pull/27))
- atomic patches and deletes in a batch, several kinds of documents in one table, encrypted fields ([#25](https://github.com/aaaristo/rondine/pull/25))
- *(models)* images, PDFs and text files as input ([#23](https://github.com/aaaristo/rondine/pull/23))
- *(models)* language and embedding models, with a key or hosted by each cloud ([#21](https://github.com/aaaristo/rondine/pull/21))
- *(workflows)* steps that run at most once, and a limit for parallel work ([#19](https://github.com/aaaristo/rondine/pull/19))
- rondine workflows commands, memory and scaling per target, and longer requests ([#11](https://github.com/aaaristo/rondine/pull/11))
- *(cloudflare)* rondine login signs in with cf, Cloudflare's new CLI ([#9](https://github.com/aaaristo/rondine/pull/9))
- durable workflows, and Cloudflare deployments with a Wrangler login ([#8](https://github.com/aaaristo/rondine/pull/8))
- rondine logs and metrics, and OpenTelemetry export ([#7](https://github.com/aaaristo/rondine/pull/7))
- protect production data, CORS, static files, extensions and calls between apps ([#6](https://github.com/aaaristo/rondine/pull/6))
- *(cli)* build once and deploy saved releases ([#3](https://github.com/aaaristo/rondine/pull/3))

### Fixed

- *(aws)* update custom domains, and explain why aws login can't create them ([#53](https://github.com/aaaristo/rondine/pull/53))
- custom domains and streams, after tests on real accounts ([#48](https://github.com/aaaristo/rondine/pull/48))
- ask a busy cloud service again, with exponential backoff, on every cloud ([#33](https://github.com/aaaristo/rondine/pull/33))
- deploy to real AWS accounts, including with aws login ([#2](https://github.com/aaaristo/rondine/pull/2))

### Other

- why Rondine exists, and a roadmap that matches what is built
- why Cloud Run on Google Cloud, and what requests in one instance share
- add static files and prebuilt downloads to the roadmap
- Google Cloud works on a real account
- Azure works on a real account
- Cloudflare works on a real account
- explain portable limits with a diagram
- Install from crates.io; absolute links in the README
- one Rust backend for AWS, Azure, Google Cloud, Cloudflare and local

## [0.0.15](https://github.com/aaaristo/rondine/compare/v0.0.14...v0.0.15) - 2026-12-31

### Added

- a batch can have up to 100 operations instead of 25 ([#40](https://github.com/aaaristo/rondine/pull/40))

### Changed

- **breaking:** all documents of one batch can have at most 2 MB together, with their keys, index entries and metadata. A larger batch is `LimitExceeded` on every target; before, it could work on some clouds and fail on Azure ([#40](https://github.com/aaaristo/rondine/pull/40))

### Fixed

- *(cloudflare)* a write applies all of its index changes right away, not only the first 50 ([#40](https://github.com/aaaristo/rondine/pull/40))

## [0.0.14](https://github.com/aaaristo/rondine/compare/v0.0.13...v0.0.14) - 2026-12-31

### Added

- *(jobs)* messages to a running job, for sessions such as a browser that an agent controls: `ctx.job(..).ask(id, key, &message)` sends one and waits for its answer, and the job reads it with `job.next_message(idle)` and answers with `reply(..)`. The same key is never delivered twice and always gets the same answer ([#38](https://github.com/aaaristo/rondine/pull/38))
- *(jobs)* `start_once(id, plan)` starts a run only if there isn't one with this ID ([#38](https://github.com/aaaristo/rondine/pull/38))

## [0.0.13](https://github.com/aaaristo/rondine/compare/v0.0.12...v0.0.13) - 2026-12-31

### Added

- *(jobs)* jobs that run other programs, such as a browser: `#[job(base = "image@sha256:...")]` puts the app's program on a public container image, without Docker. `rondine jobs image <name>` shows the digest to use ([#37](https://github.com/aaaristo/rondine/pull/37))
- *(jobs)* secrets for a job: `app_secret(..)` passes on one of the app, `secret(..)` and `secret_from(..)` any other value, and `job.secret(..)` reads it. They are encrypted for the one container that runs the attempt ([#37](https://github.com/aaaristo/rondine/pull/37))
- *(workflows)* `wf.all(..).each()` waits for all operations and returns a result for each ([#37](https://github.com/aaaristo/rondine/pull/37))
- *(gcp)* `.cpu_idle(false)` and `.startup_cpu_boost(false)` on a target change when instances get CPU ([#34](https://github.com/aaaristo/rondine/pull/34))

### Changed

- *(gcp)* instances get CPU only while they work on requests, which also ends the charge for idle time, and more of it while they start. The next `rondine up` changes services that are already deployed ([#34](https://github.com/aaaristo/rondine/pull/34))

### Fixed

- *(gcp)* the first deployment with jobs waits until their new service account is visible, instead of failing ([#37](https://github.com/aaaristo/rondine/pull/37))
- *(jobs)* the report of a container that seemed not to have started no longer stays in the bucket ([#37](https://github.com/aaaristo/rondine/pull/37))

## [0.0.12](https://github.com/aaaristo/rondine/compare/v0.0.11...v0.0.12) - 2026-12-31

### Added

- long jobs: work that runs in a container of its own for up to hours, with several attempts, checkpoints and `on_end`, in the new crate `rondine-jobs` ([#29](https://github.com/aaaristo/rondine/pull/29))
- *(cli)* `rondine jobs` lists, shows, restarts, cancels and cleans up runs, and `rondine logs --run <id>` shows the log of one ([#29](https://github.com/aaaristo/rondine/pull/29))
- *(workflows)* `wf.job(..)` runs a job in a workflow and waits for it ([#29](https://github.com/aaaristo/rondine/pull/29))
- `ctx.fan_out(piece, inputs)` runs one of the app's own handlers for many inputs at the same time, on every cloud ([#32](https://github.com/aaaristo/rondine/pull/32))

### Changed

- a request that a busy cloud service refuses (HTTP 429) is tried up to 6 times within about 3 seconds, on every cloud; `ctx.fetch` still never repeats a request ([#33](https://github.com/aaaristo/rondine/pull/33))
- *(local)* a scheduled run that fails is tried again, up to 4 times in all ([#31](https://github.com/aaaristo/rondine/pull/31))

### Fixed

- *(local)* a crash no longer loses a scheduled run, and a slow one no longer holds up changes and other schedules ([#31](https://github.com/aaaristo/rondine/pull/31))
- *(local)* a message that ends the process goes to the dead letters after its last attempt, instead of coming back forever ([#31](https://github.com/aaaristo/rondine/pull/31))
- *(azure)* `down --delete-data` no longer stops at one resource that takes long to delete ([#29](https://github.com/aaaristo/rondine/pull/29))

## [0.0.11](https://github.com/aaaristo/rondine/compare/v0.0.10...v0.0.11) - 2026-12-30

### Added

- `#[on_upload]` runs a handler for every new file in a bucket, on every cloud ([#28](https://github.com/aaaristo/rondine/pull/28))
- large files in parts: straight to the bucket with `upload(..)`, which goes on after an interruption, or from a handler with `writer(..)` ([#27](https://github.com/aaaristo/rondine/pull/27))
- `Encrypted<T>` for fields that only the app can read. `rondine up` creates the key; without it the values are lost, also those in backups ([#25](https://github.com/aaaristo/rondine/pull/25))
- `patch` and `delete_unchanged` in a batch ([#25](https://github.com/aaaristo/rondine/pull/25))
- several kinds of documents in one table, with `#[derive(Entity)]` on an enum ([#25](https://github.com/aaaristo/rondine/pull/25))
- *(models)* images, PDFs and text files as input ([#23](https://github.com/aaaristo/rondine/pull/23))

### Changed

- a document can be in a batch only once; twice is now an error on every target ([#25](https://github.com/aaaristo/rondine/pull/25))
- *(local)* `rondine start` takes up to 100 MB through a presigned link, like the clouds ([#27](https://github.com/aaaristo/rondine/pull/27))

## [0.0.10](https://github.com/aaaristo/rondine/compare/v0.0.9...v0.0.10) - 2026-12-30

### Added

- *(models)* language and embedding models, with a key or hosted by each cloud, in the new crate `rondine-models` ([#21](https://github.com/aaaristo/rondine/pull/21))
- `ctx.fetch(..).stream()` gives an answer while it arrives ([#21](https://github.com/aaaristo/rondine/pull/21))
- *(deploy)* `.var(..)` on a single target ([#21](https://github.com/aaaristo/rondine/pull/21))

## [0.0.9](https://github.com/aaaristo/rondine/compare/v0.0.8...v0.0.9) - 2026-12-29

### Added

- *(workflows)* steps that run at most once, and a limit for parallel work ([#19](https://github.com/aaaristo/rondine/pull/19))

### Fixed

- a slow message no longer holds up the others delivered with it ([#19](https://github.com/aaaristo/rondine/pull/19))
- *(aws, azure)* compress the package, so that large programs can be uploaded ([#19](https://github.com/aaaristo/rondine/pull/19))
- *(workflows)* a run no longer pauses wrongly after a crash during a `select` ([#19](https://github.com/aaaristo/rondine/pull/19))

## [0.0.8](https://github.com/aaaristo/rondine/compare/v0.0.7...v0.0.8) - 2026-12-29

### Fixed

- *(aws)* writes try again when another transaction holds the item ([#16](https://github.com/aaaristo/rondine/pull/16))

## [0.0.7](https://github.com/aaaristo/rondine/compare/v0.0.6...v0.0.7) - 2026-12-29

### Fixed

- *(cloudflare)* the first deployment of a small app finds wasm-bindgen ([#13](https://github.com/aaaristo/rondine/pull/13))

## [0.0.6](https://github.com/aaaristo/rondine/compare/v0.0.5...v0.0.6) - 2026-12-29

### Added

- `rondine workflows` lists, shows, pauses, resumes, retries and cancels the runs of a deployed app ([#11](https://github.com/aaaristo/rondine/pull/11))
- *(workflows)* a failed run can go on from the failed step, runs can be paused by hand and report a status, and a step can take 9 minutes ([#11](https://github.com/aaaristo/rondine/pull/11))
- `memory_mb`, `max_instances`, `requests_per_instance` and `always_on` per target. On AWS, `max_instances` and `always_on` are not tested on a real account yet ([#11](https://github.com/aaaristo/rondine/pull/11))
- an endpoint can take up to 225 seconds: `#[endpoint(GET "/report", timeout = 120)]` ([#11](https://github.com/aaaristo/rondine/pull/11))
- *(cloudflare)* rondine login signs in with cf, Cloudflare's new CLI ([#9](https://github.com/aaaristo/rondine/pull/9))

### Security

- *(azure)* only the Functions host can invoke triggers. In earlier versions anyone who knew a trigger's name could send queue messages, table changes and schedule runs to a public app: deploy public Azure apps again with this version ([#11](https://github.com/aaaristo/rondine/pull/11))

### Fixed

- *(workflows)* database reads that fail for a while no longer pause a run ([#11](https://github.com/aaaristo/rondine/pull/11))
- *(gcp)* `rondine up` says what to do when the name of a deleted tasks queue is still reserved ([#11](https://github.com/aaaristo/rondine/pull/11))

## [0.0.5](https://github.com/aaaristo/rondine/compare/v0.0.4...v0.0.5) - 2026-12-29

### Added

- durable workflows, in the new crate `rondine-workflows` ([#8](https://github.com/aaaristo/rondine/pull/8))
- *(cloudflare)* deploy with a Wrangler login when `CLOUDFLARE_API_TOKEN` is not set ([#8](https://github.com/aaaristo/rondine/pull/8))
- `rondine logs` and `rondine metrics`, structured logs with a trace ID, and OpenTelemetry export ([#7](https://github.com/aaaristo/rondine/pull/7))

### Fixed

- *(aws)* `rondine down --delete-data` also deletes the app's secrets ([#8](https://github.com/aaaristo/rondine/pull/8))
- *(azure)* a lost connection no longer ends a deployment or deletion ([#8](https://github.com/aaaristo/rondine/pull/8))
- *(deploy)* `30.days()` works in deploy crates, as documented ([#8](https://github.com/aaaristo/rondine/pull/8))

## [0.0.4](https://github.com/aaaristo/rondine/compare/v0.0.3...v0.0.4) - 2026-12-28

### Added

- protect production data, CORS, static files, extensions and calls between apps ([#6](https://github.com/aaaristo/rondine/pull/6))

### Other

- add static files and prebuilt downloads to the roadmap

## [0.0.3](https://github.com/aaaristo/rondine/compare/v0.0.2...v0.0.3) - 2026-12-28

### Added

- *(cli)* add a guide for coding agents to new apps

### Fixed

- *(azure)* deploy to a new subscription and over an unsteady connection
- *(azure)* deliver table changes and queue messages
- *(gcp)* deploy to a real project, and keep other apps' indexes on down
- *(gcp)* accept change events from Eventarc
- *(cloudflare)* say when R2 is not enabled

### Other

- Google Cloud works on a real account
- Azure works on a real account
- Cloudflare works on a real account
- add keywords and categories for crates.io

## [0.0.2](https://github.com/aaaristo/rondine/compare/v0.0.1...v0.0.2) - 2026-12-27

### Added

- *(cli)* build once and deploy saved releases ([#3](https://github.com/aaaristo/rondine/pull/3))

### Fixed

- deploy to real AWS accounts, including with aws login ([#2](https://github.com/aaaristo/rondine/pull/2))

### Other

- explain portable limits with a diagram

## [0.0.1] - 2026-12-27

First release: the core API, the local runtime, the `rondine` command, and adapters for AWS, Azure,
Google Cloud and Cloudflare that pass the conformance suite on emulators.
