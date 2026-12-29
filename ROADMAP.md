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

## 1. Prove it on every cloud (almost done)

The example app has been deployed to a real account on AWS, Azure, Google Cloud and Cloudflare. Still
to do: measure costs and cold starts, and run the conformance suite against real accounts as well as
emulators.

Alongside it, a smaller task: prebuilt downloads of the `rondine` command for macOS and Linux, so
installing it no longer means compiling it.

## 2. Logs, metrics and tracing

`rondine logs` for an environment on any cloud, basic metrics without setup, and one trace ID that
follows a request through queues, change handlers and calls to other apps.

## 3. Durable workflows

Functions that save their progress step by step, survive crashes and can wait for days without
running. A separate crate on top of Rondine, with the same behavior on every cloud.

## 4. Hosted models

Call a language or embedding model hosted by the cloud, with the cloud's own identity instead of an
API key.

## 5. Custom domains

Your own domain and certificate for an app, using what each cloud offers. Cloudflare in front of
another cloud will be optional.

## 6. Easier to start with

A website with the documentation, and better guidance for coding agents.

## Not planned

- **SQL databases.** Rondine offers only what is serverless on every cloud: nothing to size, and no
  compute cost while idle. No SQL database meets that on all of them today.
- **A shared memory cache** like Redis, for the same reason.
- **Search.** That is what [Gheppio](https://github.com/aaaristo/gheppio) is for, a separate app built on
  Rondine: by words today, and by meaning later.
- **Registering domains.**
