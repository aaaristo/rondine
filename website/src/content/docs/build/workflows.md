---
title: Workflows
description: "Durable workflows for work that takes many steps, or days."
---

Add the crate `rondine-workflows` for work that takes many steps, or days:

```rust
use rondine_workflows::prelude::*;

#[workflow]
async fn checkout(wf: Wf, order: Order) -> Result<Receipt> {
    let o = order.clone();
    let receipt = wf.step("charge", move |s| charge(s, o.clone())).await?;
    if wf.event::<Shipped>("shipped").timeout(7.days()).await?.is_none() {
        wf.step("refund", move |s| refund(s, order.clone())).await?;
    }
    Ok(receipt)
}

App::new("shop").workflows(workflows![checkout])

// in any handler
ctx.workflow(checkout).start(&order.id, &order).await?;
ctx.workflow(checkout).send(&order.id, "shipped", &Shipped {}).await?;
```

## How it runs

Every finished step is saved. After a crash, a deployment or a week of waiting, the function runs again
from the start, finished steps return their saved result, and it goes on where it was. While it waits,
nothing runs. It needs no extra service: only Rondine's tables, queues and schedules, so it works the
same on every target and in tests, where you control the clock.

- `wf.step(name, ..)` tries again after temporary errors: 8 times by default, or `.attempts(3)`,
  `.backoff(first, longest)`, `.timeout(d)`. `wf.all(steps)` runs several at the same time,
  and `wf.all(steps).at_once(20)` no more than 20 of them. Children work too. The first error ends the waiting;
  `wf.all(steps).each()` waits for all and returns a `Vec` with a `Result` for each.
- `wf.step(name, ..).at_most_once()` is for what must never be repeated silently: see below.
- `wf.sleep(name, 30.days())`, `wf.event::<T>(name)`, and `wf.child(other_workflow, id, &input)`.
- `return wf.restart(&state)` starts again with an empty history, for workflows that run for years.
- `wf.status(&"3 of 8 shipped")?` says how far it is.
- `ctx.workflow(w)` also has `get`, `list`, `cancel`, `pause`, `resume`, `retry`, `remove` and `history`.

## Retry and pause

`retry(id)` lets a failed run go on from the step that failed, together with a child that failed. What was
done before that step is kept; what was done after it, such as cleaning up, is done again if the code gets
there. If it isn't clear which step was the reason, it says so, and `retry_from(id, "ship")` names it.
`pause(id, reason)` lets the steps under way finish and starts no new ones until `resume(id)`.

## From the terminal

The same works from the terminal, for an app that is deployed:

```sh
rondine workflows list prod --state failed
rondine workflows show prod checkout order-17     # add --contents to see inputs and results
rondine workflows retry prod checkout order-17    # or pause, resume, cancel
```

Only people with access to the cloud account can do this. On AWS the command invokes the function; on the
other clouds it stores a key in the app's own database or key vault that is valid for two minutes.

## Code outside of steps

**Outside of steps the code must always decide the same,** because it runs again: use `wf.now()` and
`wf.ulid()`, and read or change anything else in a step. If the process stops in the middle of a step,
that step runs again; give `s.key()` to services that can recognise repeats.

## Steps that must not repeat

**Some things must never be repeated silently,** such as an email, a comment, or a payment to a service that
doesn't recognise repeats:

```rust
wf.step("email", move |s| send_email(s, to.clone())).at_most_once().await?;
```

The run saves that the step is about to start, and never starts it a second time by itself. If the process
stops in the middle, or the step takes too long, nobody can know whether the email was sent: the step ends
with an error that says so. With `?` the run fails and a person can check. To decide in the code instead,
`.at_most_once().if_known().await?` returns `None` in that case. An error the step returns isn't tried again
either. `retry` refuses to repeat such a step, and keeps its result when it tries something before it again;
only naming the step, `retry_from(id, "email")`, runs it again.

## Heavy or long work

**Heavy or long work.** The steps of a run share one function instance, and a step ends after 9 minutes.
There are three ways to work outside of it:

- **A child workflow** gets its own instance: `wf.all(ids.iter().map(|id| wf.child(render, id, &()))).at_once(20)`.
- **Another app**, for example a PDF service, called in a step. The run waits for the answer, up to 225 s:
  `wf.step("pdf", |s| async move { s.app("pdf").post("/render").json(&doc).timeout(..).await?.. })`.
- **A message to a handler of your own**, or `.send_later()` to another app, which reports back with an event.
  Nothing runs while the workflow waits:

```rust
let done = format!("rendered/{report}");           // a name of its own, as the work may be done twice
let job = Render { report, run: wf.id(), done: done.clone() };
wf.step("render", move |s| { let job = job.clone(); async move { s.send(job).await } }).await?;
let pdf = wf.event::<PdfKey>(&done).timeout(1.hours()).await?;   // `None` if it never came

#[on_message]
async fn render(ctx: Ctx, job: Render) -> Result<()> {
    let key = make_pdf(&ctx, &job.report).await?;
    ctx.workflow(reports).send(&job.run, &job.done, &key).await
}
```

A run reads its whole history each time it goes on. After 2000 finished operations it logs a warning: go on
with `wf.restart(&state)`, or move parts to children.

## Changing a workflow

**Changing a workflow while runs are under way:** if new code doesn't fit what a run has saved, the run is
paused with the reason, and `resume` continues it once that is fixed. `wf.since("new-check")` is `false` for
runs that were already past that place, and `testing::replay` checks new code against a saved history in
your tests.

Inputs and results can have 128 KB, results of steps 350 KB, events 64 KB; a step can take 9 minutes. Finished
runs are kept for 30 days. A run stays in the region that started it.
