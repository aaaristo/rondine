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
- **Logs, metrics and tracing:** `rondine logs` and `rondine metrics` for a deployed app, and one trace ID
  that follows a request through queues, change handlers and calls to other apps. OpenTelemetry export is
  optional.
- **Durable workflows:** functions that save their progress step by step, survive crashes and can wait
  for days without running, in the separate crate `rondine-workflows`.
- **Language and embedding models:** hosted by each cloud, with the app's own identity instead of a key, or
  from a provider with a key, in the separate crate `rondine-models`. Tested on all four clouds.

## 1. Prove it on every cloud (almost done)

The example app has been deployed to a real account on AWS, Azure, Google Cloud and Cloudflare. Still
to do: measure costs and cold starts, and run the conformance suite against real accounts as well as
emulators.

Alongside it, a smaller task: prebuilt downloads of the `rondine` command for macOS and Linux, so
installing it no longer means compiling it.

## 2. Persistence enhancements

More changes in one atomic step: conditional updates and deletes in a batch, and several kinds of documents
in one table. And encrypted fields, for example for a customer's access token, with the key in the cloud's own
secret store.

## 3. Long jobs

Work that takes hours, or needs a program such as ffmpeg, in a container that only runs, and costs, while
there is something to do. Files in, files out, started by a workflow.

It starts with a feature that is useful on its own: uploading huge files in parts, and going on after an
interruption instead of starting again.

## 4. Sandboxes

Run code that a language model wrote, without internet and without access to the app's data, on each cloud's
own service for this.

## 5. User sign-in

Handlers that know who is calling. Rondine checks the tokens of any OpenID Connect service, the same way on
every cloud. Passwords and accounts stay with that service.

## 6. MCP

Connect an app or an agent to MCP servers, with the app's key or a user's own access, and find the right tool
among hundreds.

## 7. React to new files

A handler that runs when a new file has arrived in a bucket.

## 8. Email

One way to send email, with the provider chosen per environment: the cloud's own service, or another one.

## 9. Custom domains

Your own domain and certificate for an app, using what each cloud offers. Cloudflare in front of
another cloud will be optional.

## 10. Easier to start with

A website with the documentation, and better guidance for coding agents.

## Not planned

- **SQL databases.** Rondine offers only what is serverless on every cloud: nothing to size, and no
  compute cost while idle. No SQL database meets that on all of them today.
- **A shared memory cache** like Redis, for the same reason.
- **Search.** That is what [Gheppio](https://github.com/aaaristo/gheppio) is for, a separate app built on
  Rondine: by words today, and by meaning later.
- **Registering domains.**
