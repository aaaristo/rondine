# Changelog

All notable changes to this project are documented in this file. All crates share one version.

## [Unreleased]

## [0.0.17](https://github.com/aaaristo/rondine/compare/v0.0.16...v0.0.17) - 2027-01-01

### Added

- defaults of variables per cloud ([#62](https://github.com/aaaristo/rondine/pull/62))
- several apps in one project ([#59](https://github.com/aaaristo/rondine/pull/59))
- *(cli)* preview checks the DNS records for email ([#58](https://github.com/aaaristo/rondine/pull/58))
- *(mcp)* endpoints of an app as MCP tools ([#56](https://github.com/aaaristo/rondine/pull/56))
- *(mcp)* call a server on behalf of a user ([#55](https://github.com/aaaristo/rondine/pull/55))
- call another app on behalf of a user ([#51](https://github.com/aaaristo/rondine/pull/51))
- *(mcp)* servers added while the app runs ([#50](https://github.com/aaaristo/rondine/pull/50))
- graceful shutdown ([#49](https://github.com/aaaristo/rondine/pull/49))

### Fixed

- renew aws login credentials, and let Workers call each other by address ([#60](https://github.com/aaaristo/rondine/pull/60))
- *(gcp)* wait for the name of a deleted database ([#64](https://github.com/aaaristo/rondine/pull/64))
- *(gcp)* renew the sign-in of gcloud in time during a long deployment ([#61](https://github.com/aaaristo/rondine/pull/61))

### Other

- a headline for the README

## [0.0.16](https://github.com/aaaristo/rondine/compare/v0.0.15...v0.0.16) - 2027-01-01

### Added

- custom domains: `.domain("app.example.com")` on a target sets up what its cloud offers, with the certificate. `.behind_cloudflare()` puts Cloudflare in front of an app on Azure or Google Cloud. Tested on real accounts on all four clouds. On AWS, `aws login` can't request the certificate: use a profile with a role that you assume ([#47](https://github.com/aaaristo/rondine/pull/47), [#48](https://github.com/aaaristo/rondine/pull/48), [#53](https://github.com/aaaristo/rondine/pull/53))
- email, in the new crate `rondine-email`: `ctx.email(RECEIPTS).to(..).subject(..).text(..).send()`. Amazon SES sends on AWS, Cloudflare Email Sending everywhere else; locally nothing is sent, and `rondine start` shows the emails. Tested on real accounts on all four clouds ([#44](https://github.com/aaaristo/rondine/pull/44))
- user sign-in with OpenID Connect: a handler takes a `User`, and `.sign_in(oidc("https://issuer").audience("shop-api"))` names the service. Accounts and passwords stay there. Tested with Keycloak on one computer, not yet on real cloud accounts ([#43](https://github.com/aaaristo/rondine/pull/43))
- MCP servers, in the new crate `rondine-mcp`: the app or a language model calls their tools over HTTP. Tested against a public server from one computer, not yet on real cloud accounts ([#42](https://github.com/aaaristo/rondine/pull/42))
- a sandbox for Python code that a language model wrote, in the new crate `rondine-sandbox`. The code reaches only the tools that the app hands it. This crate needs Rust 1.98, the others still 1.94.1 ([#45](https://github.com/aaaristo/rondine/pull/45))
- *(cli)* `rondine preview` names endpoints that are too slow for Cloudflare, where an answer has to start within about 100 seconds ([#48](https://github.com/aaaristo/rondine/pull/48))

### Changed

- **breaking:** structs of the deploy settings and the manifest have new fields, for example `AwsTarget.domain` and `EndpointInfo.user`. Code that only uses the builder methods doesn't notice
- an answer without `cache-control` gets `no-store`, and event streams send `no-store` instead of `no-cache`, so that no CDN keeps them by accident ([#47](https://github.com/aaaristo/rondine/pull/47))
- *(cloudflare)* presigned downloads are no longer cached ([#47](https://github.com/aaaristo/rondine/pull/47))
- *(cloudflare)* visitors who come over HTTP are sent to HTTPS, and the app no longer sees an `x-forwarded-host` that a visitor made up ([#48](https://github.com/aaaristo/rondine/pull/48))
- the deploy protocol is now 7: update the `rondine` command together with `rondine-deploy`, because an older command refuses it

### Fixed

- *(cloudflare)* in a stream that was quiet for more than 15 seconds, the next event arrived up to 15 seconds late ([#48](https://github.com/aaaristo/rondine/pull/48))
- *(cloudflare)* two `rondine` commands at the same time no longer break each other's installation of the Cloudflare tools ([#48](https://github.com/aaaristo/rondine/pull/48))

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
