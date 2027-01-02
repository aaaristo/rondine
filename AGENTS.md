# Rondine for coding agents

Rondine is a Rust framework: one app runs on AWS, Azure, Google Cloud, Cloudflare and locally.
Read this before writing code for an app that uses it. If you are changing Rondine itself, see
the last section too.

## Rules

1. The app crate depends on `rondine` and `serde`, `rondine-workflows`, `rondine-jobs`, `rondine-models`, `rondine-sandbox`,
   `rondine-mcp` or `rondine-email` if it uses those, plus pure-logic crates if needed. Never add a
   cloud SDK, a web framework, an HTTP client or `tokio` to it. `tokio` and `rondine-local` are
   dev-dependencies, for tests.
2. Register everything in `app()`. A handler or table that isn't registered does nothing.
3. Get everything from `Ctx`: `ctx.now()`, `ctx.ulid()`, `ctx.sleep()`, `ctx.fetch()`, `ctx.var()`,
   `ctx.secret()`. Don't use the system clock, random numbers, threads, environment variables, the
   filesystem or global state: they break tests or some targets.
4. Message, change, upload and schedule handlers can run more than once. Make them idempotent.
5. Where the app runs belongs in the deploy crate. Provider names never appear in the app crate (one exception: `.var_on(..)`, see
   Configuration).
6. Never put a secret value in code. Declare its name with `.secret("NAME")`.
7. Don't run `rondine up`, `rondine down` or `rondine secret set` unless the user asks: they change
   real cloud accounts. `rondine down --delete-data` destroys data.
   For production it refuses until `.allow_data_deletion()` is added and deployed: never add that
   unless the user asks for the data to be deleted.
   An environment that only has local targets is different: `rondine secret set dev NAME` only writes a file under `.rondine`, which
   Git ignores. But the value is the user's: ask for it to be entered, never for it to be told to you.

## Work loop

```sh
cargo check            # keys, routes, extractors and field names are checked here
rondine test           # cargo test --workspace, in-process
rondine describe       # exits non-zero if the app or its environments have problems
rondine start          # http://127.0.0.1:8700 (runs until stopped; use --no-watch in scripts)
```

`rondine describe --json` always exits 0; check that its `errors` array is empty.

Install the command with `cargo install rondine-cli --locked`.
Create an app with `rondine init my-app`.

## A complete app

`app/src/lib.rs`:

<!-- example:lib -->
```rust
use rondine::prelude::*;

// Newtypes and unit enums can be key parts and path parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, KeyPart)]
#[serde(transparent)]
pub struct UserId(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, KeyPart)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Open,
    Done,
}

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(
    table = "tasks",
    partition_key = user_id,
    sort_key = id,
    index(name = by_status, partition_key = status, sort_key = created_at),
    replicate = lww,
)]
pub struct Task {
    pub user_id: UserId,
    pub id: Ulid,
    pub title: String,
    pub status: Status,
    pub created_at: Timestamp,
    #[serde(default)]
    pub views: i64,
    pub report: Option<BlobRef>,
}

#[derive(Bucket)]
#[bucket(name = "reports", replicate = true)]
pub struct Reports;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "write-report", max_attempts = 5)]
pub struct WriteReport {
    pub user_id: UserId,
    pub id: Ulid,
}

#[derive(Debug, Deserialize)]
pub struct NewTask {
    pub title: String,
}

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

#[endpoint(POST "/users/{user_id}/tasks/{id}/done")]
pub async fn finish_task(ctx: Ctx, Path((user_id, id)): Path<(UserId, Ulid)>) -> ApiResult<Json<Task>> {
    // read, change, write; retried if someone else wrote in between, so the closure can run again
    let task = ctx.table::<Task>().update(&Task::key(&user_id, &id), |t| t.status = Status::Done).await?;
    Ok(Json(task.into_inner()))
}

#[endpoint(POST "/users/{user_id}/tasks/{id}/view")]
pub async fn view_task(ctx: Ctx, Path((user_id, id)): Path<(UserId, Ulid)>) -> ApiResult<NoContent> {
    // atomic, no read: use it for counters
    ctx.table::<Task>()
        .patch(&Task::key(&user_id, &id))
        .when(field!(Task::status).eq(&Status::Open)) // else PreconditionFailed
        .add(field!(Task::views), 1)
        .await?;
    Ok(NoContent)
}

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

pub fn app() -> App {
    App::new("tasks")
        .endpoints(endpoints![create_task, list_tasks, get_task, finish_task, view_task])
        .tables(tables![Task])
        .bucket::<Reports>()
        .on_change(task_changed)
        .on_message(write_report)
        .schedule(close_stale)
}
```

`app/tests/tasks.rs`:

<!-- example:test -->
```rust
use rondine::prelude::*;
use rondine_local::LocalRuntime;
use tasks::{Status, Task};

#[tokio::test]
async fn finished_tasks_get_a_report() {
    let rt = LocalRuntime::builder(tasks::app())
        .manual_clock(Timestamp::from_millis(1_800_000_000_000))
        .build()
        .unwrap();

    let res = rt.call(RawRequest::post("/users/ada/tasks").json(&serde_json::json!({"title": "ship it"}))).await;
    assert_eq!(res.status, StatusCode::CREATED, "{}", res.body_text());
    let task: Task = res.body_json().unwrap();

    let url = format!("/users/ada/tasks/{}", task.id);
    assert_eq!(rt.call(RawRequest::post(&format!("{url}/view"))).await.status, StatusCode::NO_CONTENT);
    assert_eq!(rt.call(RawRequest::post(&format!("{url}/done"))).await.status, StatusCode::OK);

    rt.drain().await.unwrap(); // deliver changes and messages until nothing is left

    let task: Task = rt.call(RawRequest::get(&url)).await.body_json().unwrap();
    assert_eq!(task.views, 1);
    assert!(task.report.is_some());
}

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

## API reference

**Entity attributes:** `table`, `partition_key`, `sort_key` (optional), `index(name, partition_key,
sort_key)` (repeatable), `ttl = field`, `replicate = lww | none`. The derive generates
`T::key(&pk, &sk)`, `T::partition(&pk)` and one function per index, such as `T::by_status(&v)`.
Key parts: `String`, `Ulid`, `Timestamp`, `bool`, `u32`, `u64`, `i32`, `i64`, and types that derive
`KeyPart`.

| Table call | Notes |
|---|---|
| `get(&key)` | `Option<Doc<T>>`; `.or_not_found()?` turns `None` into a 404 |
| `get_many(&keys)` | up to 100 keys, results in the same order |
| `insert(&v)` / `put(&v)` | `insert` fails with `Conflict` if it exists; `put` overwrites |
| `update(&key, closure)` | read-modify-write with retries; the closure may return `()` or `Result<()>` |
| `replace(&doc)` | writes only if the document hasn't changed since you read it |
| `patch(&key)` | `.when(..)`, `.set(field, &v)`, `.add(field, n)`, `.or_insert(&v)`; up to 8 changes |
| `delete(&key)` | |
| `query(partition or index)` | `.sort_key(..)`, `.desc()`, `.limit(n)`, `.cursor(c)`, `.page(p)`; `.await` for one page, `.stream()` for all |
| `batch(T::partition(&pk))` | `.insert`, `.put`, `.replace`, `.patch(&key, \|p\| p.add(..))`, `.delete`, `.delete_unchanged(&doc)`, then `.commit()`; atomic, one partition, up to 100 documents and 2 MB in all (a patch counts with its whole document) |

Sort key conditions: `SortKey::{eq, lt, le, gt, ge, between, begins_with}`.

**Several kinds in one table:** derive `Entity` on an enum with `#[serde(tag = "kind")]`, so that one batch can
change them together. Every kind has a key function, `Bank::account_key(&bank, &id)`, and
`.sort_key(Bank::account_keys())` lists one kind. Fields are `field!(Bank::Account.balance)`.

**Encrypted fields:** `token: Encrypted<String>` for values that only the app may read; `.into()` encrypts,
`.expose()` reads. Not in keys, indexes, conditions or responses.

**Buckets:** `put(key, bytes)`, `get`, `try_get`, `head`, `get_range`, `get_last`, `list`, `delete`,
`presign_get(key, 5.minutes())` (a URL) and `presign_put(key, ..)` (method, URL and headers: send
all of them to the client). Use presigned requests for anything that may exceed 6 MB.

**Queues:** `ctx.send(msg)`, `ctx.send_delayed(msg, 5.minutes())` (up to 15 minutes).

**Outbound HTTP:** `ctx.fetch(Method::POST, url).bearer(&token).json(&body).await?`, then
`.error_for_status()?` and `.json::<T>()?`. For an address that a user entered (a webhook, an image), always add
`.public_only()`: otherwise it can lead into the cloud's own network. In tests, `LocalRuntime::builder(app).fetch_handler(..)`
answers instead of the network.

**Websites:** to serve a web app from the API's own address, add `.assets("web/dist")` to
`Environments::new()` in the deploy crate (path from the workspace root). Put endpoints under `/api`:
they win over files, and unknown pages show `index.html`. Build the web app before `rondine up`.
Everything in the folder except hidden files becomes public. The bucket name `web-assets` is reserved.

**Logs:** `info!(ctx, "order paid", order = id)`, also `debug!`, `warn!`, `error!`; field values are
anything that serializes. Never log secrets or personal data. Rondine already logs every request,
message, change and scheduled run with its duration and error, so don't add lines for those. In tests,
`LocalRuntime::builder(app).on_log(|line| ..)` gets the lines. `rondine logs <env> --trace <id>` follows
one trace; it is read-only. `keep_logs(30.days())` on an AWS, Azure or Google Cloud target sets how long logs are kept (7 days otherwise);
`.log_level(Level::Debug)` adds a line per table, bucket, queue and outbound operation. To see contents, use
`rondine start --payloads` locally. In the cloud, `.log_payloads_until("<UTC time>")` puts personal data in the
logs, so never add it unless the user asked; name confidential fields with `App::sensitive([..])`.
On an Azure target you can also use `.application_insights("<resource ID>")` or `.no_logs()`.
`rondine metrics <env>` shows runs, failures, durations and queues as the cloud measures them; it is read-only.
`Env::telemetry(otlp("https://..").header_secret("api-key", "NAME"))` also sends logs, traces and metrics to an
OpenTelemetry service. The secret belongs to the environment, so don't declare it in the app.

**Memory and scaling:** on a target in the deploy crate: `.memory_mb(1024)`, `.max_instances(20)`,
`.requests_per_instance(10)` (Azure and Google Cloud) and `.always_on(1)`; Cloudflare
has none of them. `always_on` costs money all the time, so only add it if the user asked. Prefer the defaults:
more than 128 MB of memory means the app may not fit on Cloudflare. Google Cloud also has `.cpu_idle(false)` (instances
are billed for as long as they run) and `.startup_cpu_boost(false)`; use them only if the user asked.

**Backups and restore:** `.production()` turns on 7 days of backups; `.backups(30.days())` changes it.
`rondine restore <env> --to "<UTC time>"` makes a copy of the tables and changes nothing else;
`rondine repoint <env> --data <copy>` makes the app use it. Never run either for production unless the
user asked for exactly that. Cloudflare has `rondine rollback <env> --to "<UTC time>"` instead: it changes
the live tables in place and pauses the app, so the same rule applies.

**Calling another Rondine app:** declare it with `App::new("orders").calls("billing")`, then
`ctx.app("billing").post("/invoices").json(&x).await?` waits for the answer (an error status is still
`Ok`; use `.error_for_status()?`), and `.send_later().await?` queues it with retries. A call sent later
can arrive twice: the called endpoint must be idempotent, for example by storing the
`rondine-call-id` header. Don't use `ctx.fetch` or a shared secret between Rondine apps. Where the
other app runs belongs in the deploy crate (`Env::callee`). `Env::private()` closes an app to
everyone but its callers (on Azure with function keys, or `azure::target(..).app_registration("name")`). In tests use `LocalRuntime::builder(app).called_app("billing", other)`.
For a user: `ctx.app("billing").on_behalf_of(&user).post("/invoices")`, and the endpoint there takes `user: User`. Never forward a token
or send a user's ID instead. Billing must be `Env::private()`, and the caller's `oidc(..)` needs
`.exchange(token_exchange("client-id", "SECRET_NAME").app("billing", "billing-api"))`, or `entra_on_behalf_of(..)` for Entra ID: ask for the
values. It is refused with `.send_later()`, and it isn't possible in workflows, queues and schedules, where there is no `User`.

**Several apps in one project:** one crate per app, all listed in the deploy crate:
`rondine_deploy::run(Project::new().app(shop::app()).app(billing::app().private()), environments())`. Calls between them need no
`.callee(..)`. Settings of one app go on it: `.set_var("CURRENCY", "EUR")`, `.memory_mb(..)`, `.in_env("prod", |b| ..)`,
`.on_target("aws-eu", |b| ..)`. Commands take `--app <name>`. See `examples/shop-deploy`.

**Many pieces at the same time:** `#[piece(timeout = 10)] async fn part(ctx: Ctx, input: In) -> Result<Out>`, registered with
`App::piece(part)`; `ctx.fan_out(part, inputs).concurrency(32).await` gives a `Vec<Result<Out>>` in the order of the
inputs. Use it to split work that needs more processors, memory or connections than one request has; for a few calls
that only wait, use `futures::future::join_all`. At most 500 inputs, 32 at once (8 by default, for each fan-out and not
for the app), 1 MiB per input and answer as JSON: put more in a bucket. Refused pieces are repeated by Rondine, failed
ones never: only `ErrorKind::NotStarted` means that a piece certainly didn't run. No fan-out inside a piece. Memory is
only a cache. In tests: `LocalRuntime::builder(app).on_piece(..)` and `.pieces_at_once(10)`.

**Durable workflows:** for several steps that must all happen, or for waiting longer than 15 minutes, use the
crate `rondine-workflows` (`use rondine_workflows::prelude::*;`) instead of status fields and schedules.
`#[workflow] async fn checkout(wf: Wf, input: Order) -> Result<Receipt>`, registered with
`.workflows(workflows![checkout])`, all in one call; started with `ctx.workflow(checkout).start(id, &input).await?`
(`start_once` in handlers that can run twice). The function runs again from the start each time it goes on, so:
- everything with an effect, and every read of a table, bucket or service, goes into
  `wf.step("name", move |s| async move { .. }).await?`; `s` is a `Ctx`, and `s.key()` an idempotency key;
- outside of steps use `wf.now()` and `wf.ulid()`, never `ctx`, and iterate only over things with a fixed order;
- wait with `wf.sleep("name", d)`, `wf.event::<T>("name").timeout(d)` or `wf.child(w, id, &input)`, never with
  `ctx.sleep` or by polling;
- don't rename, remove or reorder operations of a workflow that is deployed: put changes behind
  `if wf.since("what-changed") { new } else { old }`;
- `wf.status(&value)?` reports progress; a failed run goes on from its failed step with
  `ctx.workflow(checkout).retry(id)`, so return the error of a step as it is (`?`), not a new one;
- `rondine workflows list <env>` and `show <env> <workflow> <id>` are read-only; `--contents` can show personal
  data. `pause`, `resume`, `retry` and `cancel` change a live run: only do it if the user asked;
- a loop without end finishes each round with `return wf.restart(&state)`. An error that leaves such a run with `?` ends it, and
  `start_once` doesn't start it again: handle errors inside the round, and give its steps enough attempts;
- a step that chooses something and then writes it can choose differently when it is tried again, and the first write stays. Make
  two steps: one returns the choice, the next writes it;
- `#[workflow] async fn checkout` takes the name `checkout` away from variables wherever it is imported, and the compiler then says
  "expected `String`, found `checkout`". Choose a name that no variable has, such as `run_checkout`. The same goes for `#[job]`.
In tests: `rt.advance(d)`, `rt.tick(rondine_workflows::SCHEDULE).await?`, `rt.drain().await?`. After a crash in the middle of a step, a
run goes on when its lease of 60 seconds is over, so it isn't lost if nothing happens for a minute; a test advances the clock
by 65 seconds and ticks.

**Long jobs:** for work that can't be split into pieces of 9 minutes, or needs up to 8 GB of memory, use the crate
`rondine-jobs` (`use rondine_jobs::prelude::*;`). `#[job(size = "large")] async fn clean(job: Job, input: Options) ->
Result<Summary>`, registered with `.jobs(jobs![clean.on_end(cleaned)])`, all in one call; `cleaned` is
`async fn(Ctx, Info<Summary>) -> Result<()>`, runs in the app at the end of every run and must be idempotent.
Start it with `ctx.job(clean).start_plan(id, clean.input(&options).file_in("in.csv", &blob_ref)).await?`.
- A job has no `ctx`: prepare its files before, and write to tables in `on_end`. In the job: `job.open(name)` with
  `line()`, `chunk()`, `read_at(start, len)`; `job.create(name)` with `write(..)` and `finish()`.
- Save progress with `job.save_checkpoint(&x)` after a file is finished, and begin with `job.checkpoint::<T>()?`. Only
  finished files survive an interruption, so write several if the work is long.
- `Interrupted` is normal: use `clean.input(&options).attempts(3)`. A job without it is tried once.
- In a workflow use `let done = wf.job("clean", clean.input(&options).attempts(3)).await?` instead of `on_end`, then steps
  that use `done.output` and `done.file("rows.jsonl")?`, and a last step with `s.job(clean).clean_up(&id)`.
- Delete working files with `clean_up(id)` when they are no longer needed; nothing else does.
- For a browser, ffmpeg and the like: `#[job(base = "docker.io/<name>@sha256:<digest>")]`, a public image that Rondine puts
  the program on; start the other program with `std::process::Command`. Get the digest from `rondine jobs image <name>:<tag>`,
  never invent one. Locally the program has to be installed.
- Secrets: never in the input, a checkpoint, a result, a file or a log. `clean.input(&x).app_secret("SMTP_PASSWORD")` passes on a
  secret of the app, `.secret("login", value)` any other one, which needs `#[job(secrets)]`; read both with
  `job.secret("login").await?`. In a workflow use `.secret_from("login", |ctx| async move { .. })`, never the result of a step.
  After the end, only `ctx.job(clean).again_with(id, plan)` starts such a run again.
- To talk to a running job (a session, such as a browser for an agent): `impl JobMessage for Command { type Reply = View; }`, in
  the job `while let Some(m) = job.next_message::<Command>(5.minutes()).await? { m.reply(run(m.message()).await).await?; }`, in
  the app `ctx.job(browse).start_once(id, browse.input(&x)).await?` and `ctx.job(browse).ask(id, "step-1", &command).await?`.
  Use a new key for every message and the same one to repeat it; it takes effect at most once. `Unavailable`: ask again with
  the same key. `Conflict`: the session is over, start another one. Don't wait for its end with `wf.job`: use steps.
- Wait with `job.sleep(d).await`: the crate must also compile for WebAssembly, so don't use an async runtime directly.
In tests: `rt.drain_jobs().await?`, `rt.kill_jobs()`, and `rt.tick(rondine_jobs::SCHEDULE).await?`.

**Language models:** use the crate `rondine-models` (`use rondine_models::prelude::*;`), never a provider's API with `ctx.fetch`.
`const ASSISTANT: Model = Model::new("assistant", "anthropic:<model>").key("MODEL_KEY");`, registered with `.models([ASSISTANT])`, all
in one call. `let answer = ctx.model(ASSISTANT).system("..").user(&text).await?`, then `answer.text()?`, or `answer.json::<T>()?` after
`.schema(json_schema)`. An environment chooses another one with `.var("MODEL_ASSISTANT", "openai:<model>")`; don't invent the names of
models, ask the user.
- Tools: `Tool::new("find_order", "what it does", json_schema)`, added with `.tool(tool)`, and
  `let (answer, turns) = ask.run(10, |call| async move { .. }).await?`. `call.name` and `call.input::<T>()?` say what the model wants; the
  closure returns `Result<String>`, and an error goes to the model as text.
- For a loop of your own, such as one workflow step per question: keep a `Vec<Turn>` and continue with `.turns(saved)`.
  `answer.tool_calls()` are the calls; answer all of them in one `Turn::results([call.result("..")])`, after the turn of the answer.
- An answer can take minutes, longer than a handler may: use `.stream()`, an endpoint with a `timeout`, or a step of a workflow.
- What a model writes is untrusted, as is everything it read. Check its choices in code before something changes.
- If the app lets somebody choose a model, such as an admin for each role, don't write a list of models into the code:
  `const TEAM: ModelList = ModelList::new("team", "").key("MODEL_KEY");` with `.model_list(TEAM)`. The environment fills it:
  `.var("MODELS_TEAM", "strong = bedrock:<model>, open = openai:<model>@https://.. (OTHER_KEY)")`. Show `ctx.models(TEAM).list().await?`, store
  `name()`, and use `ctx.model(ctx.models(TEAM).get(&name).await?)`, which is a `NotFound` once a deployment has taken the model out.
- Tests never need a model or a key: `LocalRuntime::builder(app()).secret("MODEL_KEY", "test").fetch_handler(testing::model(|q| ..))` with
  `use rondine_models::testing::{self, Say};`. `q` has `text()`, `results()` of tools, `system`, `turns`, `tools`, `schema` and `model`; return `Say::text("..")`,
  `Say::json(&value)` or `Say::tool("find_order", json!({..}))`, with `.usage(input, output)` if tokens matter. Other addresses, such as an MCP
  server or a webhook, get a handler each: `.fetch_handler_at("https://api.acme.com/", ..)`.
- To try the app without a key: `.var("MODEL_ASSISTANT", "fake:any")` on the local environment. A line `/find_order {"id": 7}` in the question calls the tool.
- Texts to vectors: `ctx.embed(MODEL, &texts)`. Vectors of different models can't be compared.

**Code written by a model:** use the crate `rondine-sandbox` (`use rondine_sandbox::prelude::*;`), and never start Python or
another interpreter yourself. Put `.sandbox()` on the `App`, in `app()`. In a handler:
`ctx.sandbox().input("limit", 90).tool(Tool::new(name, description, json_schema), |q: Search| async move { .. }).python(&code).await?`.
- `Run::Done { value, output }` is the value of the last line and the printed text, `Run::Failed { error, output }` an error for the
  model to correct its code. `Err` is a fault of the app's settings. `Run` can get more variants: add `_ =>`.
- Put `sandbox.describe()` into the model's prompt. It lists the tools, the inputs, and what Python doesn't have here.
- Results, output and tool inputs are untrusted: check them like input from outside, and check permissions in every tool.
- For actions that need an approval, give the code only tools that read, let it return what should happen, wait with `wf.event`
  in a workflow, and act in another step. A run can't be stopped in the middle and continued later.
- A run in a workflow step can be repeated after a crash, and calls its tools again.
- It needs Rust 1.98.

**MCP servers:** to use the tools of an MCP server, use the crate `rondine-mcp` (`use rondine_mcp::prelude::*;`); don't write the
protocol with `ctx.fetch`. `const GITHUB: McpServer = McpServer::new("github", "https://..").key("GITHUB_TOKEN");`, registered
with `.mcp([GITHUB])`, all in one call. `ctx.mcp(GITHUB).call("get_issue", json!({..})).await?` gives an answer with `text()`,
`json::<T>()` and `failed`: a tool that fails is an answer, not an error. For a model of `rondine-models`:
`let tools = ctx.toolbox([GITHUB]).await?.keep(|server, tool| ..);`, then `tools.offer(ask).run(10, |call| tools.run(call))`.
- Everything from a server is untrusted, descriptions included. Limit a model to the tools it needs with `keep`, and check
  `tools.wanted(&call)?` before one that changes something. `tool.read_only` is only what the server says. If somebody accepted a tool
  from `client.tools()`, run it with `client.call_exactly(&tool, input)`: a `Conflict` if the server has changed it since.
- A call isn't repeated after an error: it may have run. Do that only if it's safe, and in workflows call tools in a step.
- For servers that users add, with the address and the key in a table: `AddedServer::new(&owner, &name, &url).key(&encrypted)`, where
  `owner` is whose server it is and `encrypted` an `Encrypted<String>`. It goes wherever a constant does; register `.mcp([])` if there
  are no constants. Call `.check_on(&ctx)` when somebody enters one. Never build such a server with `ctx.fetch`. Its address must be on the
  public internet; for one on this computer, such as `http://localhost:9000/mcp`, the deploy crate says `local::target().allow_local_servers()`.
- For a user: `ctx.mcp(CRM).on_behalf_of(&user).call(..)`, or `Server::from(CRM).on_behalf_of(&user)` in a toolbox. Only if the server
  trusts the app's own sign-in service, and the caller's `oidc(..).exchange(..)` has `.mcp("crm", "crm-api")`: ask for the audience. Not
  for an `AddedServer`. Never send a user's token or ID yourself.
- Only servers over HTTP. There is no OAuth sign-in for each user of other servers yet.
In tests, `rondine_mcp::testing` plays the server: `.fetch_handler_at("https://desk.example/mcp", server([tool("get_ticket", |input| Ok(json!({ "id": input["id"] })))]))`.
It goes together with a fake model, `.fetch_handler(rondine_models::testing::model(|q| ..))`.

**The app as an MCP server:** `rondine-mcp` with the feature `server`, and `schemars = "1"`. Add `mcp` to each endpoint that should be a tool,
and only to those: `#[endpoint(POST "/tickets", mcp(title = "..", destructive = false))]`; on the app `.mcp_server("/mcp")`.
- Such an endpoint takes a `User`, and checks by itself what this user may do. Its `Query<T>` and `Json<T>` are structs with
  `#[derive(JsonSchema)]` and named fields, without two inputs of the same name.
- The doc comment of the function is what a model reads; write in it when to use the tool. `description = ".."` replaces it,
  `inputs(id = "..")` describes parameters of the path, and the doc comments of fields describe the rest.
- Hints: `read_only` (default for `GET`), `destructive`, `idempotent` (default for `PUT` and `DELETE`), `open_world`. Set what is known.
- Never write the protocol or the document below `/.well-known/` by hand.

**Email:** use the crate `rondine-email` (`use rondine_email::prelude::*;`), never an SMTP library or a provider's API.
`const RECEIPTS: Mailer = Mailer::new("receipts");`, registered with `.mailers([RECEIPTS])`, all in one call;
`ctx.email(RECEIPTS).to((name, address)).subject(..).text(..).html(..).attach(Attachment::new("a.pdf", "application/pdf", bytes))
.send().await?`. The sender's address belongs in the deploy crate:
`Env::new().var("EMAIL_RECEIPTS", "Acme <orders@acme.com>")`. AWS then sends with Amazon SES and Cloudflare with its own service, both
without a key; Azure, Google Cloud and servers with Cloudflare too, which needs `.var("EMAIL_CLOUDFLARE_ACCOUNT", id).secret("EMAIL_KEY")`.
A local target needs nothing and sends nothing: see `/_rondine/emails`, and `rt.emails()?` in tests.
- An email can arrive twice if a handler runs again. For one that must not, use a workflow step with `.at_most_once()`.
- Send from a message handler or a workflow step, not from an endpoint: a provider can take 20 seconds.
- Escape users' input in the HTML. Don't log addresses.

**Receiving email:** `const SUPPORT: Mailbox = Mailbox::new("support");`, `#[on_email(SUPPORT)] async fn ticket(ctx: Ctx, mail: Received) -> Result<()>`, registered
with `.on_email(ticket)`. `mail` has `from()` (an `Option`), `to()`, `tag()`, `subject()`, `text()`, `html()`, `attachments()` (each `name()`, `media_type()`,
`bytes()?`), `id()` (the same when the handler runs again), `sender_checked()` and `is_automatic()`. The deploy crate sets
`.var("MAILBOX_SUPPORT", "support@in.acme.com")`, or `"none"`; only one target of an environment can receive. In tests:
`rt.receive(&email, Checks::default()).await?`, then `rt.drain().await?`.
- Everything in an email is untrusted, also the sender unless `sender_checked()` is `SenderCheck::Passed`. Never use a file's name as a key or path.
- Check `is_automatic()` before the app answers by itself.
- Keep what the app needs: Rondine deletes the stored email after 14 days.

**Browsers (CORS):** if a website on another address calls the API, list it per environment in the
deploy crate: `Env::new().allow_origins(["https://app.acme.com"])` (scheme, host and port only, no
trailing `/`; `"*"` allows every website). Preflights, error responses and presigned URLs are covered:
don't write `OPTIONS` endpoints or CORS headers. Cookies aren't sent across websites; use an
`Authorization` header.

**Something Rondine doesn't set up** (a topic, an alarm, an extra permission): write an `Extension` in
the deploy crate and attach it with `.extension(..)` on the target; never create it by hand or from the
app. `plan` must not change anything, `apply` must accept what already exists, and `down` must keep
data unless `delete_data` is set. Get names from `cx` (`cx.table::<T>()?`, `cx.function()?`,
`cx.identity()?`, `cx.name("topic")` for your own resources), and call the cloud with
`cx.cloud(&["sns", "create-topic", ..])`. For a value the app needs, declare `.var("TOPIC_ARN")` in the
app and return it from `vars`. Remove an extension's resources with `down` before deleting its code:
afterwards Rondine no longer knows about them. On AWS, remove extra policies you put on the app's role
in `down`, or the role can't be deleted.

**Files:** `#[on_upload(Photos, prefix = "raw/")] async fn shrink(ctx: Ctx, file: BlobRef) -> Result<()>`,
registered with `.on_upload(shrink)`, runs for every new file in a bucket, however it got there. The prefix is
optional, and the prefixes of two handlers must not overlap. Large files are uploaded in parts:
`ctx.bucket::<Videos>().upload(key).size(n).start().await?`, then `presign_part(n, 1.hours())` for the client and
`complete()`; keep `upload.reference()` in a document and go on with `resume_upload(&reference)`. A handler
writes a large file with `ctx.bucket::<Exports>().writer(key)`, `write(..)` and `finish()`.

**Configuration:** `.var("NAME")`, `.var_or("NAME", "default")` and `.secret("NAME")` on `App`; read
them with `ctx.var("NAME")` and `ctx.secret("NAME").await?`. Every environment in the deploy crate
must provide them: `Env::new().var("NAME", "value").secret("NAME")`. In tests, use `.var(..)` and
`.secret(..)` on the `LocalRuntime` builder. Only in an app that is published for other projects to deploy:
`.var_or("GROUP_MB", "300").var_on(rondine::app::Cloud::Cloudflare, "GROUP_MB", "32")` gives one cloud another default.

**User sign-in:** an endpoint that takes `user: User` answers 401 without a valid token; `Option<User>` is `None` without
a token, and still a 401 for an invalid one. `user.id()` is the ID to store, `user.claim::<String>("email")` reads another claim.
Always take the ID from the `User`, never from the path or body, and check in the handler what this user may do.
Every cloud environment needs `Env::sign_in(oidc("https://issuer").audience("shop-api"))` with the issuer and audience of the
user's OpenID Connect service: ask for them, don't make them up. Local environments without it have test users: in tests
`RawRequest::get("/me").bearer(&rt.test_token("ada"))`, or `rt.test_token_with("ada", json!({ "email": "a@example.com" }))`;
with `rondine start`, `curl -X POST localhost:8700/_rondine/test-token -d '{"sub":"ada"}'`, which answers with the token as plain text.

**Extractors:** `Ctx`, `Path`, `Query`, `Json`, `HeaderMap`, `LastEventId`, `RawRequest`, `User`, `Option<User>`.
**Responses:** `Json`, `Created`, `NoContent`, `Redirect`, `Sse`, `RawResponse`.
**Errors:** endpoints return `ApiResult<T>`, other handlers `Result<T>`; `?` converts one into the
other. Kinds: `NotFound`, `Conflict`, `PreconditionFailed`, `Invalid`, `LimitExceeded`,
`Unavailable`, `Internal`, and `NotStarted` for a piece of a fan-out that never ran.

Don't write retry loops around tables, buckets and queues: Rondine already asks a busy service again (HTTP 429), with
exponential backoff. `ctx.fetch` doesn't: repeat it yourself, in a queue handler or a workflow step, if that's safe.

## Limits, enforced locally too

6 MB bodies, 25 s to start a response (up to 225 s with `#[endpoint(GET "/report", timeout = 120)]`), 400 KB documents, 1023-byte keys, 64 KB messages, 15 minutes
of message delay, 14 minutes for a schedule or stream. All of them:
[`limits.rs`](https://github.com/aaaristo/rondine/blob/main/crates/rondine/src/limits.rs).

An answer without `cache-control` gets `no-store`. With `.domain("app.example.com")` on a target, a CDN may keep what
the app allows, for everyone: use `private` for an answer that depends on a cookie. On AWS with a domain, an answer must
start within 120 s.

## What doesn't exist, so don't invent it

- **Filters, scans, joins, aggregates and full-text search.** Every query needs a partition key, on
  the table or on an index. Add an index for each access pattern; keep counts with `patch().add()`.
  A small table that is always listed completely, such as members or settings, gets a partition key with a single value:
  `#[derive(.., KeyPart)] #[serde(rename_all = "snake_case")] pub enum Every { Member }`, a field `every: Every`, and
  `query(Member::partition(&Every::Member)).stream()`. That is fine for some thousand entries with few writes per second.
- **Transactions across partitions or tables.** Use `batch` within one partition; otherwise use
  change handlers and queues with idempotent steps.
- **Old values in change handlers.** You get the latest version, and quick intermediate versions can
  be skipped. Act on the current state.
- **WebSockets.** Use `Sse` for server-to-client updates.
- **Receiving email, email templates and newsletters.**
- **Middleware.** To know the user, take a `User` (see "User sign-in"). Check other credentials in the handler;
  `examples/orders` has a webhook that does.
- **Roles, sign-in pages, accounts, passwords and session cookies.** The OpenID Connect service has the accounts and the
  pages; the client sends its token in the `Authorization` header. A call to another app passes the user on only
  with `.on_behalf_of(&user)`.
- **One domain for several clouds, buying domains, WAF rules.** `.domain(..)` is for one target.
- **Data replication between clouds.** Only local regions replicate today.

## Common mistakes

- An index with few distinct partition values, like a status, concentrates traffic. Fine for
  moderate volume; otherwise put something more selective in the key.
- `patch` can't change fields used by a key, an index or the TTL. Use `update`.
- A new field on a stored entity needs `#[serde(default)]` or `Option`, or old documents won't load.
- A change handler that writes to its own table triggers itself. Guard it with a condition.
- An upload handler that writes under the prefix it watches triggers itself. Write under another one.

## Changing Rondine itself

- `crates/rondine` must stay free of provider SDKs, web frameworks and async runtimes.
- Every core feature needs a check in `crates/rondine-conformance` that all adapters pass.
- Run `cargo test --workspace --all-features`. The conformance suites need emulators; the top of each
  `crates/rondine-*/tests/conformance.rs` says how to start them.
- The code isn't formatted with `rustfmt`. Don't reformat files you aren't changing.
- Commit messages and pull request titles follow Conventional Commits, such as `fix(aws): retry throttled
  writes`. They decide the next version; see `RELEASING.md`. Don't change versions or `CHANGELOG.md`.
