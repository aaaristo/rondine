---
title: Endpoints
description: "HTTP endpoints, their extractors, responses and errors, and streaming."
---

An endpoint is an `async fn` with `#[endpoint(METHOD "/path")]`. Register it in `app()` with
`.endpoints(endpoints![..])`: a handler that isn't registered does nothing.

```rust
#[endpoint(POST "/users/{user_id}/tasks")]
pub async fn create_task(ctx: Ctx, Path(user_id): Path<UserId>, Json(req): Json<NewTask>) -> ApiResult<Created<Task>> {
    if req.title.is_empty() {
        return Err(ApiError::bad_request("title is empty"));
    }
    let task = Task {
        user_id,
        id: ctx.ulid(),
        title: req.title,
        status: Status::Open,
        created_at: ctx.now(),
        views: 0,
        report: None,
    };
    ctx.table::<Task>().insert(&task).await?; // Conflict if the key exists
    Ok(Created(task))
}
```

The types in these examples are declared on the [tables page](/build/tables/).

## Path parameters and pages

Newtypes and unit enums that derive `KeyPart` can be path parameters. `PageParams` reads `?limit=&cursor=`,
and the returned page carries the next cursor. Several path parameters are a tuple, in route order.

```rust
// `PageParams` reads ?limit=&cursor=, and the returned page carries the next cursor.
#[endpoint(GET "/users/{user_id}/tasks")]
pub async fn list_tasks(ctx: Ctx, Path(user_id): Path<UserId>, Query(p): Query<PageParams>) -> ApiResult<Json<Page<Task>>> {
    let page = ctx.table::<Task>().query(Task::partition(&user_id)).desc().page(p).await?;
    Ok(Json(page.map(Doc::into_inner)))
}

// Several path parameters are a tuple, in route order.
#[endpoint(GET "/users/{user_id}/tasks/{id}")]
pub async fn get_task(ctx: Ctx, Path((user_id, id)): Path<(UserId, Ulid)>) -> ApiResult<Json<Task>> {
    let task = ctx.table::<Task>().get(&Task::key(&user_id, &id)).await?.or_not_found()?;
    Ok(Json(task.into_inner()))
}
```

## What a handler can take and return

- **Extractors:** `Ctx`, `Path`, `Query`, `Json`, `HeaderMap`, `LastEventId`, `RawRequest`, `User`, `Option<User>`.
- **Responses:** `Json`, `Created`, `NoContent`, `Redirect`, `Sse`, `RawResponse`.
- **Errors:** endpoints return `ApiResult<T>`, other handlers `Result<T>`; `?` converts one into the other. The kinds are
  `NotFound`, `Conflict`, `PreconditionFailed`, `Invalid`, `LimitExceeded`, `Unavailable`, `Internal`, and
  `NotStarted` for a piece of a [fan-out](/build/fan-out/) that never ran.

There is no middleware. To know who calls, take a [`User`](/connect/sign-in/); check other credentials in the handler.

## Get everything from `Ctx`

Use `ctx.now()`, `ctx.ulid()`, `ctx.sleep()`, `ctx.fetch()`, `ctx.var()` and `ctx.secret()`. Don't use the system clock,
random numbers, threads, environment variables, the filesystem or global state: they break tests or some targets.

## Time and size

A response must start within 25 seconds, or within up to 225 with a `timeout`:
`#[endpoint(GET "/report", timeout = 120)]`. Request and buffered response bodies can have 6 MB. An answer without
`cache-control` gets `no-store`. All values are on the [limits page](/look-up/limits/).

## Streaming responses

An endpoint can return Server-Sent Events, or any body as a stream of chunks. Each target
delivers chunks to the client as they're written: Lambda function URLs in streaming mode,
the Azure Functions host as a reverse proxy, Cloud Run, Workers, and the local server.

```rust
#[endpoint(GET "/ticks")]
pub async fn ticks(ctx: Ctx, last: LastEventId) -> Sse<impl Stream<Item = Event>> {
    let start = last.0.and_then(|id| id.parse().ok()).unwrap_or(0u64);
    Sse::new(rondine::stream::unfold(start, move |n| {
        let ctx = ctx.clone();
        async move {
            ctx.sleep(std::time::Duration::from_secs(1)).await;
            Some((Event::data(format!("tick {n}")).id(n.to_string()), n + 1))
        }
    }))
}
```

The response must start within the 25 s deadline; the body can then keep flowing. A stream
ends after 14 minutes, and SSE clients reconnect on their own with `Last-Event-ID`. Idle SSE
streams get a keep-alive comment every 15 s. For raw chunks, return
`RawResponse::new(StatusCode::OK).with_body(Body::stream(chunks))`.

## Outbound HTTP

`ctx.fetch(Method::POST, url).json(&body).await?` also works on Workers. Add `.bearer(&token)` for a token, then
`.error_for_status()?` and `.json::<T>()?` on the answer. Add `.public_only()` if a user entered the address, so that it
can't lead into the cloud's own network. `ctx.fetch` never repeats a request: only you know whether that is safe.
In tests, `LocalRuntime::builder(app).fetch_handler(..)` answers instead of the network.
