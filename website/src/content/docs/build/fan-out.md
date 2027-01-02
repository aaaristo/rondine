---
title: Fan-out
description: "Run one handler for many inputs at the same time."
---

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

These are on the [costs page](/run/costs/) too.
