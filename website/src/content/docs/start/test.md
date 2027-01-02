---
title: Test
description: "Tests run in-process, with no cloud account and no network."
---

```sh
rondine test
```

It runs `cargo test --workspace`. The app's tests call it in memory with `LocalRuntime`, from the dev-dependencies
`rondine-local` and `tokio`.

## A test

This is `app/tests/notes.rs` from `rondine init`, for an app called `my-app`:

```rust
use rondine::prelude::*;
use rondine_local::LocalRuntime;

#[tokio::test]
async fn add_and_list() {
    let rt = LocalRuntime::in_memory(my_app::app()).unwrap();
    let res = rt.call(RawRequest::post("/users/ada/notes").json(&serde_json::json!({"text": "hello"}))).await;
    assert_eq!(res.status, StatusCode::CREATED, "{}", res.body_text());
    let res = rt.call(RawRequest::get("/users/ada/notes")).await;
    let page: Page<my_app::Note> = res.body_json().unwrap();
    assert_eq!(page.items.len(), 1);
}
```

## Time, queues and schedules

With a manual clock a test can wait for days in no time. This one is for the app in
[`AGENTS.md`](/agents/agents-md/):

```rust
#[tokio::test]
async fn stale_tasks_are_closed() {
    let rt = LocalRuntime::builder(tasks::app())
        .manual_clock(Timestamp::from_millis(1_800_000_000_000))
        .build()
        .unwrap();
    let res = rt.call(RawRequest::post("/users/ada/tasks").json(&serde_json::json!({"title": "old"}))).await;
    let task: Task = res.body_json().unwrap();

    rt.advance(31.days());
    rt.tick("close_stale").await.unwrap(); // the schedule's function name

    let task: Task = rt.call(RawRequest::get(&format!("/users/ada/tasks/{}", task.id))).await.body_json().unwrap();
    assert_eq!(task.status, Status::Done);
}
```

`rt.drain().await` delivers changes and messages until nothing is left.

## Other test tools

| Need | Use |
|---|---|
| Variables and secrets | `.var(..)` and `.secret(..)` on the builder |
| Outbound HTTP | `.fetch_handler(..)` answers instead of the network |
| Another app | `.called_app("billing", other)` |
| Log lines | `.on_log(\|line\| ..)` |
| Signed-in users | `rt.test_token("ada")` |
| Long jobs | `rt.drain_jobs().await?`, `rt.kill_jobs()` |
| Fan-out | `.on_piece(..)`, `.pieces_at_once(10)` |
| Emails | `rt.emails()?` |
| Models | `.fetch_handler(rondine_models::testing::model(\|q\| Say::text("Hello!")))` |
| MCP servers | `.fetch_handler_at("https://desk.example/mcp", rondine_mcp::testing::server([tool("get_ticket", ..)]))` |
| Other services | `.fetch_handler_at("https://api.acme.com/", \|req\| ..)` for each address |

`rondine start --chaos` adds duplicate and delayed deliveries to a local run.

Next: [deploy it](/start/deploy/).
