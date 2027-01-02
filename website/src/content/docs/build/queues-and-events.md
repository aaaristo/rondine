---
title: Queues and events
description: "Messages on queues, and handlers that run after a document changes."
---

Send slow work to a queue. A message is a type that derives `Message` and names its queue.

```rust
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "write-report", max_attempts = 5)]
pub struct WriteReport {
    pub user_id: UserId,
    pub id: Ulid,
}
```

Handle it with `#[on_message]`, register it with `.on_message(..)`, and send one with `ctx.send(msg)`. The types are
declared on the [tables page](/build/tables/).

```rust
/// An error makes the message retry, then go to the dead-letter queue.
#[on_message]
pub async fn write_report(ctx: Ctx, msg: WriteReport) -> Result<()> {
    let key = Task::key(&msg.user_id, &msg.id);
    let Some(task) = ctx.table::<Task>().get(&key).await? else { return Ok(()) };
    if task.report.is_some() {
        return Ok(()); // delivered twice
    }
    let blob = ctx
        .bucket::<Reports>()
        .put(format!("{}/{}.txt", msg.user_id.0, msg.id), format!("Done: {}", task.title))
        .content_type("text/plain; charset=utf-8")
        .await?;
    ctx.table::<Task>().update(&key, |t| t.report = Some(blob.clone())).await?;
    Ok(())
}
```

## Delivery

- Messages can be delivered more than once. Make handlers idempotent.
- An error makes the message retry, then go to the dead-letter queue.
- `ctx.send_delayed(msg, 5.minutes())` delays a message, by up to 15 minutes.
- A message can have up to 64 KB.
- An instance can handle several messages of a queue at the same time (up to 10 on AWS and Cloudflare, 16 on Azure and
  locally), so handlers share its memory.

## After a document changes

A change handler runs after a document changes. Register it with `.on_change(..)`.

```rust
/// Runs after a document changes. Send slow work to a queue.
#[on_change(Task)]
pub async fn task_changed(ctx: Ctx, change: Change<Task>) -> Result<()> {
    if let Change::Upsert(t) = change {
        if t.status == Status::Done && t.report.is_none() {
            ctx.send(WriteReport { user_id: t.user_id.clone(), id: t.id }).await?;
        }
    }
    Ok(())
}
```

- It gets the latest version of the document, not the old one, and quick intermediate versions can be skipped. Act on
  the current state.
- It can run more than once.
- A change handler that writes to its own table triggers itself. Guard it with a condition.
- It only sees writes of its own region unless it opts in with `origin = any`.

For new files there is [`#[on_upload]`](/build/files/#when-a-file-arrives). For work of many steps there are
[workflows](/build/workflows/).

`rondine start --chaos` adds duplicate and delayed deliveries, to find handlers that aren't idempotent.
