---
title: First app
description: "Create an app, run it locally and call it."
---

```sh
rondine init my-app
cd my-app
rondine start          # http://127.0.0.1:8700, rebuilds when files change
```

In another terminal:

```sh
curl -X POST localhost:8700/users/ada/notes -H 'content-type: application/json' -d '{"text":"hello"}'
curl localhost:8700/users/ada/notes
```

## What `init` made

`rondine init` creates two crates:

- **`app`** says *what* exists: endpoints, tables, buckets, queues, schedules. It depends only on `rondine` and `serde`.
- **`deploy`** says *where* it runs: environments, accounts and regions, also in Rust.

It also writes `AGENTS.md`, a short guide for [coding agents](/agents/).

## The app

`app/src/lib.rs` has one table and two endpoints:

```rust
//! A rondine app. Everything here is logical; where it runs lives in the deploy crate.

use rondine::prelude::*;

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "notes", partition_key = owner, sort_key = id)]
pub struct Note {
    pub owner: String,
    pub id: Ulid,
    pub text: String,
    pub created_at: Timestamp,
}

#[derive(Debug, Deserialize)]
pub struct NewNote {
    pub text: String,
}

#[endpoint(POST "/users/{owner}/notes")]
pub async fn add_note(ctx: Ctx, Path(owner): Path<String>, Json(req): Json<NewNote>) -> ApiResult<Created<Note>> {
    let note = Note { owner, id: ctx.ulid(), text: req.text, created_at: ctx.now() };
    ctx.table::<Note>().insert(&note).await?;
    Ok(Created(note))
}

#[endpoint(GET "/users/{owner}/notes")]
pub async fn list_notes(ctx: Ctx, Path(owner): Path<String>, Query(p): Query<PageParams>) -> ApiResult<Json<Page<Note>>> {
    let page = ctx.table::<Note>().query(Note::partition(&owner)).desc().page(p).await?;
    Ok(Json(page.map(Doc::into_inner)))
}

pub fn app() -> App {
    App::new("my-app").endpoints(endpoints![add_note, list_notes]).tables(tables![Note])
}
```

## The deploy crate

`deploy/src/main.rs` has two local environments:

```rust
//! Where the app runs. The rondine CLI builds and asks this binary.

use rondine_deploy::{local, prelude::*};

fn main() {
    rondine_deploy::run(my_app::app(), environments())
}

fn environments() -> Environments {
    Environments::new()
        .env("dev", Env::new().target(local::target()))
        // two local regions replicating with each other: `rondine start --env dev-multi`
        .env("dev-multi", Env::new().target(local::target().regions(2)))
        .default_env("dev")
}
```

`rondine describe` shows the resources, the environments and any problems.

## Examples in the repository

[`examples/orders`](https://github.com/aaaristo/rondine/blob/main/examples/orders) has customers, orders, invoices, a
queue consumer, a change handler and a cron job. Run `rondine start --deploy orders-deploy` in a clone of the repository.
[`examples/chat`](https://github.com/aaaristo/rondine/blob/main/examples/chat) is a web page to chat with a
[language model](/connect/models/); it needs an API key from Anthropic.

Next: [test it](/start/test/).
