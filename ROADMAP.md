# Roadmap

What we plan to work on, in order. There are no dates, and the order can change with what users need:
if something here matters to you, or is missing, please
[open an issue](https://github.com/aaaristo/rondine/issues).

## 1. Prove it on every cloud (almost done)

The example app has been deployed to a real account on AWS, Azure, Google Cloud and Cloudflare. Still
to do: measure costs and cold starts, and run the conformance suite against real accounts as well as
emulators.

## 2. Protect production data

> **Until this is done:** Rondine doesn't set up backups or deletion protection, and
> `rondine down <env> --delete-data` deletes production data too. With `--yes` it doesn't ask first. If you
> store data you can't lose, turn on your cloud's own backups and deletion protection.

For environments marked `.production()`: refuse to delete data, turn on the cloud's deletion protection
where it exists, and keep point-in-time backups, with a restore that is tested on every cloud.

Alongside it, a smaller task: prebuilt downloads of the `rondine` command for macOS and Linux, so
installing it no longer means compiling it.

## 3. CORS

Let a website on another address call the API from a browser, and use presigned links to upload and
download files.

## 4. Static files for web apps

Serve a web app's files at the same address as its API, uploaded with the same `rondine up`. One
address means the web app needs no CORS.

## 5. Extensions

Let an app fill a gap in Rondine itself: set up something Rondine doesn't know about, as part of
`preview`, `up` and `down`, and give the app access to it.

## 6. Calls between apps

Let one app call another, such as orders calling billing, using the cloud's own identity: no shared
secrets, and the called app can stay private. Either wait for the answer, or send the call and let
Rondine retry it until it works.

## 7. Durable workflows

Functions that save their progress step by step, survive crashes and can wait for days without
running. A separate crate on top of Rondine, with the same behavior on every cloud.

## 8. Custom domains

Your own domain and certificate for an app, using what each cloud offers. Cloudflare in front of
another cloud will be optional.

## 9. Easier to start with

A website with the documentation, and better guidance for coding agents.

## Not planned

- **SQL databases.** Rondine offers only what is serverless on every cloud: nothing to size, and no
  compute cost while idle. No SQL database meets that on all of them today.
- **A shared memory cache** like Redis, for the same reason.
- **Registering domains.**
