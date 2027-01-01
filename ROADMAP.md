# Roadmap

What we plan to work on, in order. There are no dates, and the order can change with what users need:
if something here matters to you, or is missing, please
[open an issue](https://github.com/aaaristo/rondine/issues).

## Done

- **Production data is protected:** `.production()` refuses to delete data, turns on deletion protection
  and keeps backups. `rondine restore` and `rondine repoint` bring tables back on AWS, Azure and Google
  Cloud, `rondine rollback` does on Cloudflare. All of it is tested on real accounts.
- **CORS:** websites on other addresses can call the API and use presigned links.
- **Static files:** a web app's files at the same address as its API.
- **Extensions:** an app can set up something Rondine doesn't know about.
- **Calls between apps:** one app calls another in the same account, which can stay private.
- **Several apps in one project:** they start and deploy together, called apps first. Each keeps its own tables and rights.
- **Logs, metrics and tracing:** `rondine logs` and `rondine metrics` for a deployed app, and one trace ID
  that follows a request through queues, change handlers and calls to other apps. OpenTelemetry export is
  optional.
- **Durable workflows:** functions that save their progress step by step, survive crashes and can wait
  for days without running, in the separate crate `rondine-workflows`.
- **Language and embedding models:** hosted by each cloud, with the app's own identity instead of a key, or
  from a provider with a key, in the separate crate `rondine-models`. Tested on all four clouds.
- **Persistence enhancements:** conditional updates and deletes in an atomic batch, several kinds of documents
  in one table, and encrypted fields with the key in the cloud's own secret store.
- **Large files:** uploads in parts that go on after an interruption, and `#[on_upload]` to run a handler for
  every new file in a bucket.
- **Long jobs:** work that takes hours, or needs a program such as ffmpeg, in a container
  that only runs, and costs, while there is something to do. Files in, files out, started by a workflow, in the
  separate crate `rondine-jobs`.
- **Fan-out:** `ctx.fan_out` runs a handler for many inputs at the same time and returns all results.
- **Sandboxes** (in the next release): Python code that a language model wrote runs without internet and without access to
  the app's data, and can only call the tools that the app hands it. It runs inside the app with
  [Monty](https://github.com/pydantic/monty), in the separate crate `rondine-sandbox`. Tested on all four clouds. The
  [design](docs/design/sandboxes.md) has the details.
- **User sign-in** (in the next release): handlers know who is calling. Rondine checks the tokens of any OpenID Connect service,
  the same way on every cloud. Passwords and accounts stay with that service. Tested with Keycloak. The
  [design](docs/design/sign-in.md) has the details.
- **Email** (in the next release): an app sends email with Amazon SES on AWS, and with Cloudflare Email Sending everywhere else, in
  the separate crate `rondine-email`. A real email arrived from each of the four clouds. Next, `rondine preview` could check the
  DNS records of the sender's domain. The [design](docs/design/email.md) has the details.

## 1. Prove it on every cloud (almost done)

The example app has been deployed to a real account on AWS, Azure, Google Cloud and Cloudflare. Still
to do: measure costs and cold starts, and run the conformance suite against real accounts as well as
emulators.

Alongside it, a smaller task: prebuilt downloads of the `rondine` command for macOS and Linux, so
installing it no longer means compiling it.

## 2. MCP: access per user

The crate `rondine-mcp` connects an app or an agent to MCP servers with the app's key, and finds the right tool among
hundreds. Still missing: signing in to a server as the user, so that each user has only their own access. The
[design](docs/design/mcp.md) has the details.

## 3. Custom domains: the last tests

Your own domain and certificate for an app, using what each cloud offers, with Cloudflare in front of
another cloud as an option. In the next release, and tested on real accounts on Azure, Google Cloud and Cloudflare. Still missing:
the test on AWS, and [some details on the others](docs/design/custom-domains.md#to-test-on-a-real-account), such as the renewal of a
certificate. Open is also [a decision about production on Google Cloud](docs/design/custom-domains.md#open-google-cloud-in-production).

## 4. Easier to start with

A website with the documentation, and better guidance for coding agents.

## 5. Kubernetes or your own server

Serverless on your own cluster, with the same app code: for almost any provider, or your own data centre if rules
require it. Apps sleep when nobody uses them and start again when there is work, with [Knative](https://knative.dev). Everything can
run without an outside service: documents, queues, files, sign-in, language models and email.

Where a provider offers managed Kubernetes, Rondine can create the cluster too, first at Infomaniak and DigitalOcean.

After that, a single server, for the lowest cost, with continuous backup.

Unlike on the clouds, the machines themselves cost money while idle, and you look after them.
The [design](docs/design/server-and-kubernetes.md) has the details.

## Not planned

- **SQL databases.** Rondine offers only what is serverless on every cloud: nothing to size, and no
  compute cost while idle. No SQL database meets that on all of them today.
- **A shared memory cache** like Redis, for the same reason.
- **Search.** That is what [Gheppio](https://github.com/aaaristo/gheppio) is for, a separate app built on
  Rondine: by words and by meaning.
- **Registering domains.**
