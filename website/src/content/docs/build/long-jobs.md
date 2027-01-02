---
title: Long jobs
description: "Work that needs hours or 8 GB of memory, in a container of its own."
---

A function has minutes and little memory. For work that needs hours, or 8 GB of it, add the crate
`rondine-jobs`. A job runs in a container of its own until it is finished, and nothing runs in between:

```rust
use rondine_jobs::prelude::*;

#[job(size = "large")]
async fn clean(job: Job, options: Options) -> Result<Summary> {
    let mut rows = job.open("export.csv").await?;
    let mut out = job.create("rows.jsonl").await?;
    let mut count = 0;
    while let Some(line) = rows.line().await? {
        out.write(convert(&line, &options)?).await?;
        count += 1;
    }
    out.finish().await?;
    Ok(Summary { count })
}

async fn cleaned(ctx: Ctx, run: Info<Summary>) -> Result<()> { .. }   // in the app, when a run has ended

App::new("shop").jobs(jobs![clean.on_end(cleaned)])

// in any handler
ctx.job(clean).start_plan("import-2026-12", clean.input(&options).file_in("export.csv", &upload)).await?;
```

**Files in, files out.** A job has no access to tables, queues or buckets. The app names the files it reads,
and uses what it writes. So half-finished work never reaches the tables, and a second try does the same work.

- Another program next to yours, such as a browser: see [Other programs](/build/long-jobs/#other-programs-in-a-job).
- Questions to a job while it runs: see [Messages](/build/long-jobs/#messages-to-a-running-job).
- Sizes: `small` (1 processor, 2 GB, the default), `medium` (2 and 4 GB) and `large` (4 and 8 GB).
- An output file appears when it is finished: in the place given with `.file_out(name, &file)`, or else in the
  bucket `jobs` until `ctx.job(clean).clean_up(id)` deletes it.
- Input, result and checkpoints are JSON of up to 350 KB. Everything larger is a file.
- A run ends as `Completed`, `Failed`, `Interrupted`, `TimedOut` or `Cancelled`. `Interrupted` means that the
  container disappeared, which can happen on every cloud and says nothing about the job.
- `clean.input(&options).attempts(3)` starts again after an interruption or a temporary error, and
  `ctx.job(clean).again(id)` whenever you want. The next attempt gets the last `job.save_checkpoint(&position)`
  and the files that are finished.
- There is no time limit unless you set one with `.timeout(d)`. Only Google Cloud has one of its own, 7 days.
- `ctx.job(clean)` also has `start`, `get` and `cancel`. `job.stopping().await` lets a job tidy up in its last seconds.

`rondine up` creates what the jobs need, the image included, and `rondine down` deletes it. `rondine logs` shows the
lines of the containers too, with `--run <id>` only those of one run. Some things to know:

- **AWS**: the containers run in the default VPC of the region, with a public address for requests to the internet
  and no open ports.
- **Azure**: the registry for the image costs a few dollars a month, also while no job runs. The first deployment
  with jobs takes some minutes longer.
- **Google Cloud**: for some minutes after the first deployment, jobs can start late, because new permissions take
  time to work everywhere.
- **Cloudflare**: needs the Workers Paid plan. The first deployment with jobs can take some minutes longer. An API
  token of your own needs the permission "Workers Containers Write".

## Other programs in a job

A browser, ffmpeg or LibreOffice comes from a public container image that has it. Rondine adds your program to that
image and copies it into your cloud's registry; you need no Docker:

```rust
#[job(size = "medium", base = "docker.io/chromedp/headless-shell@sha256:4e0b...")]
async fn screenshot(job: Job, page: Page) -> Result<()> {
    let mut chrome = std::process::Command::new("headless-shell")
        .args(["--no-sandbox", "--remote-debugging-port=9222"])
        .spawn()
        .map_err(|e| Error::internal(format!("start Chrome: {e}")))?;
    ..
}
```

- `rondine jobs image docker.io/chromedp/headless-shell:latest` shows the digest to write there. An image never
  changes by itself, so security updates need a new digest: `rondine preview` says so when an image is older than 30 days.
- Use the digest that this command shows: it stands for the versions for both kinds of processors. AWS runs arm64,
  the other clouds amd64, and an image without the version for your cloud is refused before anything changes.
- The environment, the folder and the user of the image stay as they are. Many images run as root.
- Jobs with the same image have to name the same digest. Different images are fine, also in one app.
- The first deployment copies the whole image from the internet through your computer, later ones only your program.
- `rondine start` and tests don't use the image, but the programs that are installed on your computer.
- On Google Cloud, files that the other program writes count towards the memory of the job.

## Secrets in a job

```rust
#[job(secrets)]
async fn sign_in(job: Job, shop: Shop) -> Result<()> {
    let password = job.secret("login").await?;
    let smtp = job.secret("SMTP_PASSWORD").await?;
    ..
}

let plan = sign_in.input(&shop).secret("login", customer.password.expose()).app_secret("SMTP_PASSWORD");
ctx.job(sign_in).start_plan(id, plan).await?;
```

- `.app_secret(name)` passes on a secret of the app, declared with `App::secret`. `.secret(name, value)` is for anything else,
  such as a password of a customer. The job has to be marked with `#[job(secrets)]` for that, because the value is stored,
  [encrypted](/build/tables/#encrypted-fields), until the run is over.
- In a workflow use `.secret_from(name, |ctx| async move { .. })`, which reads the value when the job starts. A workflow saves
  the results of its steps as they are, so a secret must never be one.
- The app encrypts the values for the one container that asks. They are never in its settings, in a file or a log as plain
  text, and the container gets no access to your secret store.
- A run that has ended has no secrets any more: start it again with `ctx.job(sign_in).again_with(id, plan)`.
- What the job does with a secret is up to you: don't log it, and don't put it into a checkpoint, a result or a file.
- Who can read the settings of a starting container in your cloud account, or write to the bucket `jobs`, could ask in
  its place. If they are faster than the container, they get the secrets; the job then fails and the app logs an error.

## Messages to a running job

A job can be a session that keeps its state and does what it is told, such as a browser that an agent controls:

```rust
#[derive(Serialize, Deserialize)]
enum Command { Look, Click(u32), Close }
impl JobMessage for Command {
    type Reply = View;
}

#[job(size = "medium", base = "docker.io/chromedp/headless-shell@sha256:4e0b...")]
async fn browse(job: Job, page: Page) -> Result<()> {
    let mut browser = Browser::open(&page).await?;
    // ends when nothing has come for 5 minutes
    while let Some(m) = job.next_message::<Command>(5.minutes()).await? {
        m.reply(browser.run(m.message()).await).await?;
    }
    Ok(())
}

// in any handler or workflow step
ctx.job(browse).start_once("session-7", browse.input(&page)).await?;
let view = ctx.job(browse).ask("session-7", "step-1", &Command::Look).await?;
```

- The key, here `step-1`, names one message of the run. The same key is never delivered twice and always gets the same
  answer, so a workflow step or a handler can repeat it safely.
- An error in `reply` reaches whoever asked, and the job goes on.
- An answer takes longer than the work itself: about 0.3 seconds on AWS and Azure, 0.6 on Google Cloud and 1.4 on
  Cloudflare (measured in December 2026), and a little more after a quiet minute, when the job looks less often. So send
  several small steps in one message. This isn't for live video or a mouse.
- `ask` waits 20 seconds, or what you set with `.wait(d)`, and is `Unavailable` then. Ask again with the same key to go on
  waiting. The first answer takes longer, because the container has to start.
- If the container disappears, the open page and everything else in its memory is gone. `ask` is a `Conflict` then, and
  the message isn't sent again, because it may have had an effect.
- A container costs money while it waits, so choose a short idle time and close sessions that are done.
- Messages and answers are JSON of up to 350 KB and are stored for 30 days: no secrets. For a screenshot, write
  a file with `job.create(name)`, `finish()` it and answer with its name; the app finds it in `get(id)` under `files`.

In a workflow, one line runs a job and waits for it, for hours if needed, while the workflow itself doesn't run:

```rust
let done = wf.job("clean", clean.input(&options).file_in("export.csv", &upload).attempts(3)).await?;
let rows = done.file("rows.jsonl")?.clone();
wf.step("save", move |s| save_rows(s, rows.clone())).await?;
wf.step("clean up", move |s| { let id = done.id.clone(); async move { s.job(clean).clean_up(&id).await } }).await?;
```

A workflow that ends or is cancelled cancels its jobs, and `retry` lets a failed job go on from its checkpoint.

In tests, `rt.drain_jobs().await?` waits for the jobs, and `rt.kill_jobs()` ends them like a broken machine.
