# Changelog

All notable changes to this project are documented in this file. All crates share one version.

## [Unreleased]

## [0.0.19](https://github.com/aaaristo/rondine/compare/v0.0.18...v0.0.19) - 2027-01-02

### Fixed

- read decimal numbers exactly ([#88](https://github.com/aaaristo/rondine/pull/88))
- *(cloudflare)* set the alarms of partitions for the right time ([#87](https://github.com/aaaristo/rondine/pull/87))

### Other

- update Cargo.toml dependencies

## [0.0.18](https://github.com/aaaristo/rondine/compare/v0.0.17...v0.0.18) - 2027-01-02

### Added

- ready-made programs of the `rondine` command for macOS, Linux and Windows, with an install script: `curl -fsSL https://github.com/aaaristo/rondine/releases/latest/download/install.sh | sh`. `cargo binstall rondine-cli` works too ([#67](https://github.com/aaaristo/rondine/pull/67))
- *(cli)* building for AWS, Azure and Google Cloud works without Docker. `rondine` compiles with `rustup`, and downloads Zig once for C and C++ in dependencies. Docker is still used without `rustup`, with `RONDINE_BUILD=docker`, and with an image of your own in `RONDINE_BUILD_IMAGE`. Tested on real accounts on all three clouds ([#74](https://github.com/aaaristo/rondine/pull/74))
- *(cli)* an app that somebody published on crates.io or in a git repository can be deployed as a normal dependency of the deploy crate: `cargo add gheppio`, then `.app(gheppio::app().private())` ([#73](https://github.com/aaaristo/rondine/pull/73))
- *(gcp)* `.keep_logs(..)` ([#71](https://github.com/aaaristo/rondine/pull/71))
- *(models)* lists of models that an environment sets: `ModelList`, `.model_list(TEAM)` and `ctx.models(TEAM)`, for apps in which somebody picks a model for each purpose ([#77](https://github.com/aaaristo/rondine/pull/77))
- *(models)* `testing::model(|question| ..)` answers in tests and sees the question, whichever provider the app uses; `Say::usage` sets the tokens. The setting `fake:any` answers without a model and a key on local targets ([#76](https://github.com/aaaristo/rondine/pull/76))
- *(mcp)* `rondine_mcp::testing::server(..)` plays an MCP server in tests ([#76](https://github.com/aaaristo/rondine/pull/76))
- *(local)* `.fetch_handler_at(address, ..)` plays several services in one test ([#76](https://github.com/aaaristo/rondine/pull/76))
- *(mcp)* `local::target().allow_local_servers()`: with `rondine start`, users of the app can add an MCP server on your own computer ([#76](https://github.com/aaaristo/rondine/pull/76))
- *(mcp)* `Client::call_exactly(&tool, input)` refuses to run a tool that changed since you got it ([#75](https://github.com/aaaristo/rondine/pull/75))
- *(cli)* `rondine start` and `rondine describe` name the secrets that have no value on your computer ([#76](https://github.com/aaaristo/rondine/pull/76))
- `AGENTS.md` has sections on language models and on common mistakes in workflows, and a new app gets a better guide for coding agents ([#72](https://github.com/aaaristo/rondine/pull/72))
- a documentation website: https://aaaristo.github.io/rondine/. It can also be read by coding agents, as Markdown and with `llms.txt` ([#69](https://github.com/aaaristo/rondine/pull/69))
- cold starts, measured on all four clouds: a median of 0.01 to 1.25 s more for a small app, and 0.2 to 1.7 s with sign-in and a document. [Figures, method and script](https://aaaristo.github.io/rondine/look-up/cold-starts/) ([#69](https://github.com/aaaristo/rondine/pull/69))

### Changed

- **logs are kept for 7 days by default on every cloud.** Until now AWS kept them forever, Azure for 90 days and Google Cloud for 30. **The next `rondine up` of an existing app deletes older logs**; `.keep_logs(..)` sets another period, and `rondine preview` shows the change. Google Cloud has one period for all logs of a project, so it also applies to other programs there ([#71](https://github.com/aaaristo/rondine/pull/71))
- the first `rondine preview` after the update shows new code for every app, because programs are no longer built in Docker ([#74](https://github.com/aaaristo/rondine/pull/74))
- *(cli)* features of the app that the deploy crate's dependency switches on or off now count in the cloud too; until now they were ignored there ([#73](https://github.com/aaaristo/rondine/pull/73))
- in tests with a manual clock, `rondine-models` and `rondine-mcp` try again without waiting ([#76](https://github.com/aaaristo/rondine/pull/76))
- **breaking:** `LocalTarget`, `GcpTarget` and `ModelInfo` have new fields, the traits `AppModels` and `ModelCtx` have new methods, and `ctx.model(..)` and `ctx.embed(..)` take `impl Into<AnyModel>`. Code that passes a `Model` doesn't notice
- the deploy protocol is now 11: update the `rondine` command together with `rondine-deploy`

### Fixed

- *(mcp)* a toolbox no longer runs a tool that the server changed after a filter or a person had accepted it. It is a `Conflict` now ([#75](https://github.com/aaaristo/rondine/pull/75))
- *(aws, gcp)* `rondine down --delete-data` also finds tables, buckets, queues and secrets that the code no longer declares. It names them before you confirm. On Cloudflare, and for collections in a shared Firestore database, it only lists them, because a name doesn't prove whose data it is. Tested on real accounts ([#70](https://github.com/aaaristo/rondine/pull/70))
- *(mcp)* if the server that a user added can't be reached and the system has a proxy, the error says that the proxy is ignored, and why ([#76](https://github.com/aaaristo/rondine/pull/76))
- *(local)* a file is replaced as a whole, so that a request that reads it at the same time never sees a half-written one ([#66](https://github.com/aaaristo/rondine/pull/66))

## [0.0.17](https://github.com/aaaristo/rondine/compare/v0.0.16...v0.0.17) - 2027-01-01

### Added

- several apps in one project: `rondine_deploy::run(Project::new().app(shop::app()).app(billing::app().private()), environments())`. `rondine start` runs all of them, and `rondine up` deploys all of them, called apps first. Apps can call each other in a circle, a failed `up` continues where it stopped, and `--app` limits a command to one app. On Google Cloud, each new app of such a project gets its own Firestore database, because access can't be limited to single tables there; `.shared_database()` keeps an app in `(default)`, the only one with a free quota. Tested on real accounts on all four clouds ([#59](https://github.com/aaaristo/rondine/pull/59))
- default values of variables for single clouds: `.var_or("GROUP_MB", "300").var_on(Cloud::Cloudflare, "GROUP_MB", "32")`, for apps that others deploy too. `rondine describe` shows which value a target gets, and why. Not yet tested on real accounts ([#62](https://github.com/aaaristo/rondine/pull/62))
- calling another app on behalf of a user: `ctx.app("billing").on_behalf_of(&user).post("/invoices")`. The called app takes a `User` as usual, and has to be `.private()`. The user's own token is never forwarded: the sign-in service exchanges it, with `token_exchange(..)` (RFC 8693) or `entra_on_behalf_of(..)` (Entra ID). Tested on real accounts on all four clouds with Entra ID ([#51](https://github.com/aaaristo/rondine/pull/51))
- *(mcp)* an app as an MCP server: `#[endpoint(.., mcp)]` makes an endpoint a tool, and `App::mcp_server("/mcp")` serves them, with sign-in. Tested on real accounts on all four clouds, and with Claude Code ([#56](https://github.com/aaaristo/rondine/pull/56))
- *(mcp)* calling an MCP server on behalf of a user: `ctx.mcp(CRM).on_behalf_of(&user)`, also in a toolbox ([#55](https://github.com/aaaristo/rondine/pull/55))
- *(mcp)* servers that are added while the app runs, for example by a customer: `AddedServer::new(owner, name, url).key(..)`. Their addresses have to be on the public internet ([#50](https://github.com/aaaristo/rondine/pull/50))
- `ctx.fetch(..).public_only()` refuses private and local addresses, for addresses that come from users, such as webhooks. On Cloudflare only the address itself is checked, not what its name leads to ([#50](https://github.com/aaaristo/rondine/pull/50))
- graceful shutdown in the local runtime and on Google Cloud: running requests and handlers finish, for up to 6 seconds on Cloud Run, and event streams close between two events, so that clients continue elsewhere ([#49](https://github.com/aaaristo/rondine/pull/49))
- *(cli)* `rondine preview` and `up` look up the DNS records for email and the sandbox of Amazon SES, and show what is missing, with the record to add ([#58](https://github.com/aaaristo/rondine/pull/58))

### Changed

- **breaking:** structs of the manifest, the sign-in settings and `FetchRequest` have new fields, and `RecordState` has the new variant `Recommended`. Code that only uses the builder methods doesn't notice
- **breaking:** *(mcp)* `Client::server()` is now `Client::name()` ([#50](https://github.com/aaaristo/rondine/pull/50))
- the deploy protocol is now 8, 9 for projects with several apps, and 10 for apps with `var_on`: update the `rondine` command together with `rondine-deploy`

### Fixed

- *(aws)* a deployment that takes longer than 15 minutes no longer ends with "Missing Region" when you signed in with `aws login` ([#60](https://github.com/aaaristo/rondine/pull/60))
- *(gcp)* a long deployment no longer ends with "not signed in to Google Cloud" when gcloud's stored token runs out ([#61](https://github.com/aaaristo/rondine/pull/61))
- *(gcp)* `rondine up` right after `rondine down --delete-data` waits until Firestore releases the name of the deleted database, instead of failing. Apps with queues or calls to other apps still need another environment name for about 7 days, because Google Cloud keeps the names of deleted tasks queues that long ([#64](https://github.com/aaaristo/rondine/pull/64))
- *(cloudflare)* an app can call another Worker of the same account by its address, for example an MCP server; before, it got a 404 ([#60](https://github.com/aaaristo/rondine/pull/60))
- with `RONDINE_LOG_PAYLOADS_UNTIL`, an answer that repeats the credentials of its request no longer puts them into the log ([#55](https://github.com/aaaristo/rondine/pull/55))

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
