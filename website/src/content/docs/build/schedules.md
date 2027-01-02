---
title: Schedules
description: "Cron jobs in UTC, once globally or in every region."
---

A schedule is a handler with a cron expression. Register it with `.schedule(..)`.

```rust
/// UTC cron. `run = once_globally` (default) or `every_region`.
#[schedule(cron = "0 3 * * *", run = once_globally)]
pub async fn close_stale(ctx: Ctx, tick: Tick) -> Result<()> {
    let tasks = ctx.table::<Task>();
    let mut stale = tasks
        .query(Task::by_status(&Status::Open))
        .sort_key(SortKey::lt(&(tick.scheduled_at - 30.days())))
        .stream();
    while let Some(t) = stale.try_next().await? {
        tasks.update(&t.key(), |t| t.status = Status::Done).await?;
    }
    Ok(())
}
```

- The expression has 5 fields and is in UTC.
- `run = once_globally` (the default) or `every_region`. With several targets, `once_globally` runs on the leader target.
- A scheduled run has 14 minutes on every target: see `tick.deadline` and `tick.time_left(ctx.now())`.
- A schedule can run more than once. Make it idempotent.
- There is no `User` in a schedule.

In tests, move the clock with `rt.advance(..)` and run a schedule by its function name with `rt.tick("close_stale")`.
See [Test](/start/test/).
