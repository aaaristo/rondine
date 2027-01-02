//! Writes down everything that happens to it. These variables choose what is built: `NOTES_APP`, its name, `NOTES_VERSION`,
//! `NOTES_SLEEPS`, with which its schedule leaves it time to sleep, `NOTES_CALLS`, with which it calls the app `bills`, `NOTES_JOBS`, with
//! which it has a long job, `NOTES_TOOL`, with which that job uses a program from a base image, and `NOTES_RECEIPTS`, with which it needs
//! a sign-in service, a model and a mail server.

use rondine_email::prelude::*;
use rondine_jobs::prelude::*;
use rondine_models::prelude::*;

const NAME: &str = match option_env!("NOTES_APP") {
    Some(n) => n,
    None => "notes",
};
const VERSION: &str = match option_env!("NOTES_VERSION") {
    Some(v) => v,
    None => "1",
};

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "notes", partition_key = id)]
struct Note {
    id: String,
}

/// Something that happened: a change, a message, a file or a schedule.
#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "events", partition_key = kind, sort_key = what)]
struct Event {
    kind: String,
    what: String,
    version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "print")]
struct Print {
    id: String,
}

#[derive(Bucket)]
#[bucket(name = "papers")]
struct Papers;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "slow")]
struct Slow {
    id: String,
    /// How long it takes, in seconds.
    takes: u64,
}

async fn write(ctx: &Ctx, kind: &str, what: String) -> Result<()> {
    ctx.table::<Event>().put(&Event { kind: kind.into(), what, version: VERSION.into() }).await.map(drop)
}

/// Starts all that can happen to a note.
#[endpoint(POST "/notes/{id}")]
async fn add(ctx: Ctx, Path(id): Path<String>) -> ApiResult<Created<Note>> {
    let note = Note { id };
    ctx.table::<Note>().put(&note).await?;
    ctx.send(Print { id: note.id.clone() }).await?;
    Ok(Created(note))
}

#[derive(Deserialize)]
struct Later {
    after: u64,
    takes: u64,
}

/// Something to do later. The answer is when, in milliseconds.
#[endpoint(POST "/later/{id}")]
async fn later(ctx: Ctx, Path(id): Path<String>, Json(l): Json<Later>) -> ApiResult<Json<i64>> {
    let after = std::time::Duration::from_secs(l.after);
    ctx.send_delayed(Slow { id, takes: l.takes }, after).await?;
    Ok(Json(ctx.now().as_millis() + after.as_millis() as i64))
}

#[endpoint(GET "/events/{kind}")]
async fn events(ctx: Ctx, Path(kind): Path<String>) -> ApiResult<Json<Vec<Event>>> {
    let (mut all, mut found) = (Vec::new(), ctx.table::<Event>().query(Event::partition(&kind)).stream());
    while let Some(e) = found.try_next().await? {
        all.push(e.into_inner());
    }
    Ok(Json(all))
}

#[derive(Serialize)]
struct About {
    app: &'static str,
    version: &'static str,
    cloud: String,
    secret: Option<String>,
}

#[endpoint(GET "/about")]
async fn about(ctx: Ctx) -> ApiResult<Json<About>> {
    Ok(Json(About { app: NAME, version: VERSION, cloud: ctx.var("CLOUD").unwrap_or_default(), secret: ctx.secret("PASSWORD").await.ok() }))
}

#[on_change(Note)]
async fn noted(ctx: Ctx, ev: Change<Note>) -> Result<()> {
    if let Change::Upsert(n) = ev {
        write(&ctx, "change", n.id.clone()).await?;
    }
    Ok(())
}

/// Only the broken version has it.
#[on_change(Note)]
async fn audited(ctx: Ctx, ev: Change<Note>) -> Result<()> {
    if let Change::Upsert(n) = ev {
        write(&ctx, "audit", n.id.clone()).await?;
    }
    Ok(())
}

#[on_message]
async fn print(ctx: Ctx, m: Print) -> Result<()> {
    ctx.bucket::<Papers>().put(format!("{}.txt", m.id), m.id.clone()).await?;
    write(&ctx, "message", m.id).await
}

#[on_message]
async fn slow(ctx: Ctx, m: Slow) -> Result<()> {
    write(&ctx, "begin", format!("{} {}", m.id, ctx.now().as_millis())).await?;
    tokio::time::sleep(std::time::Duration::from_secs(m.takes)).await;
    write(&ctx, "end", format!("{} {}", m.id, ctx.now().as_millis())).await
}

#[on_upload(Papers)]
async fn arrived(ctx: Ctx, file: BlobRef) -> Result<()> {
    write(&ctx, "file", file.key).await
}

#[schedule(cron = "* * * * *")]
async fn minute(ctx: Ctx, tick: Tick) -> Result<()> {
    write(&ctx, "schedule", tick.scheduled_at.to_string()).await
}

#[schedule(cron = "*/3 * * * *")]
async fn now_and_then(ctx: Ctx, tick: Tick) -> Result<()> {
    write(&ctx, "schedule", tick.scheduled_at.to_string()).await
}

#[derive(Deserialize)]
struct Where {
    path: String,
}

#[derive(Serialize)]
struct Answer {
    status: u16,
    body: String,
}

/// What `bills` answers.
#[endpoint(GET "/call")]
async fn call(ctx: Ctx, Query(w): Query<Where>) -> ApiResult<Json<Answer>> {
    let res = ctx.app("bills").get(w.path).await?;
    Ok(Json(Answer { status: res.status.as_u16(), body: String::from_utf8_lossy(&res.body).into_owned() }))
}

/// The same for somebody who only knows its address, as any pod does.
#[endpoint(GET "/reach")]
async fn reach(ctx: Ctx, Query(w): Query<Where>) -> ApiResult<Json<Answer>> {
    let res = ctx.fetch(rondine::http::Method::GET, format!("http://web.bills-test-here.svc.cluster.local{}", w.path)).await?;
    Ok(Json(Answer { status: res.status.as_u16(), body: String::from_utf8_lossy(&res.body).into_owned() }))
}

/// Adds a note there, later.
#[endpoint(POST "/call/{id}")]
async fn call_later(ctx: Ctx, Path(id): Path<String>) -> ApiResult<Json<()>> {
    ctx.app("bills").post(format!("/notes/{id}")).send_later().await?;
    Ok(Json(()))
}

#[derive(Serialize, Deserialize)]
struct Finish;
impl JobMessage for Finish {
    type Reply = String;
}

#[derive(Debug, Serialize, Deserialize)]
struct Scanned {
    version: String,
    bytes: u64,
    secret: String,
    /// The attempt that made the checkpoint.
    began: u32,
}

/// Copies its file, and then goes on until it is told to finish.
#[job]
async fn scan(job: Job, _: ()) -> Result<Scanned> {
    job.log(rondine::log::Level::Info, format!("scanning with version {VERSION}"));
    let began = match job.checkpoint::<u32>()? {
        Some(n) => n,
        None => {
            let (mut from, mut to) = (job.open("in").await?, job.create("copy").await?);
            while let Some(b) = from.chunk().await? {
                to.write(b).await?;
            }
            to.finish().await?;
            job.save_checkpoint(&job.attempt()).await?;
            job.attempt()
        }
    };
    if let Some(m) = job.next_message::<Finish>(std::time::Duration::from_secs(1200)).await? {
        m.reply(Ok(VERSION.into())).await?;
    }
    Ok(Scanned { version: VERSION.into(), bytes: job.open("copy").await?.size(), secret: job.secret("PASSWORD").await?, began })
}

/// What a program of its base image says.
#[job(size = "medium", base = "docker.io/library/busybox@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662")]
async fn tool(_: Job, text: String) -> Result<String> {
    let out = std::process::Command::new("/bin/rev").env("PATH", "/bin").arg("/etc/hostname").output();
    let said = |o: std::process::Output| String::from_utf8_lossy(&o.stdout).trim().chars().rev().collect::<String>();
    out.map(|o| format!("{text} {}", said(o))).map_err(|e| Error::internal(e.to_string()))
}

#[endpoint(POST "/tools/{id}")]
async fn start_tool(ctx: Ctx, Path(id): Path<String>) -> ApiResult<Json<()>> {
    ctx.job(tool).start(&id, &"on".to_owned()).await?;
    Ok(Json(()))
}

#[endpoint(GET "/tools/{id}")]
async fn get_tool(ctx: Ctx, Path(id): Path<String>) -> ApiResult<Json<Option<Info<String>>>> {
    Ok(Json(ctx.job(tool).get(&id).await?))
}

const ASSISTANT: Model = Model::new("assistant", "fake:any").key("MODEL_KEY");
const RECEIPTS: Mailer = Mailer::new("receipts");

#[derive(Serialize)]
struct Receipt {
    user: String,
    text: String,
    link: String,
}

/// Uses all at once: the user gets what the model says by email, with a file that is also kept.
#[endpoint(POST "/receipts/{id}")]
async fn receipt(ctx: Ctx, user: User, Path(id): Path<String>) -> ApiResult<Json<Receipt>> {
    let text = ctx.model(ASSISTANT).user(format!("thank you for {id}")).await?.text()?.trim().to_owned();
    let (papers, key) = (ctx.bucket::<Papers>(), format!("{id}.receipt"));
    papers.put(&key, text.clone()).await?;
    let link = papers.presign_get(&key, std::time::Duration::from_secs(600)).await?;
    let to = user.claim::<String>("email").unwrap_or_default();
    ctx.email(RECEIPTS).to(to).subject(format!("Receipt {id}")).text(&text).attach(Attachment::new("receipt.txt", "text/plain", text.clone())).send().await?;
    Ok(Json(Receipt { user: user.claim("preferred_username").unwrap_or_default(), text, link }))
}

async fn scanned(ctx: Ctx, run: Info<Scanned>) -> Result<()> {
    write(&ctx, "job", format!("{} {}", run.id, run.attempt)).await
}

#[endpoint(POST "/scans/{id}")]
async fn start_scan(ctx: Ctx, Path(id): Path<String>) -> ApiResult<Json<()>> {
    let file = ctx.bucket::<Papers>().put(format!("{id}.in"), vec![7u8; 100_000]).await?;
    let plan = scan.input(&()).file_in("in", &BlobRef { bucket: "papers".into(), key: file.key }).app_secret("PASSWORD");
    ctx.job(scan).start_plan(&id, plan).await?;
    Ok(Json(()))
}

#[endpoint(GET "/scans/{id}")]
async fn get_scan(ctx: Ctx, Path(id): Path<String>) -> ApiResult<Json<Option<Info<Scanned>>>> {
    Ok(Json(ctx.job(scan).get(&id).await?))
}

/// The answer of the job. `503` until there is one.
#[endpoint(POST "/scans/{id}/finish")]
async fn finish_scan(ctx: Ctx, Path(id): Path<String>) -> ApiResult<Json<String>> {
    Ok(Json(ctx.job(scan).ask(&id, "finish", &Finish).await?))
}

pub fn app() -> App {
    let app = App::new(NAME)
        .endpoints(endpoints![add, later, events, about, reach])
        .var_or("CLOUD", "none")
        .var_on(rondine::app::Cloud::K8s, "CLOUD", "k8s")
        .secret("PASSWORD")
        .tables(tables![Note, Event])
        .bucket::<Papers>()
        .on_change(noted)
        .on_message(print)
        .on_message(slow)
        .on_upload(arrived);
    let app = if option_env!("NOTES_CALLS").is_some() { app.calls("bills").endpoints(endpoints![call, call_later]) } else { app };
    let app = if option_env!("NOTES_JOBS").is_some() { app.jobs(jobs![scan.on_end(scanned)]).endpoints(endpoints![start_scan, get_scan, finish_scan]) } else { app };
    let app = if option_env!("NOTES_TOOL").is_some() { app.jobs(jobs![tool]).endpoints(endpoints![start_tool, get_tool]) } else { app };
    let app = if option_env!("NOTES_RECEIPTS").is_some() { app.models([ASSISTANT]).mailers([RECEIPTS]).endpoints(endpoints![receipt]) } else { app };
    let app = if option_env!("NOTES_SLEEPS").is_some() { app.schedule(now_and_then) } else { app.schedule(minute) };
    if VERSION != "broken" {
        return app;
    }
    // `work` starts, takes part, and says what it has handlers for; `web` never answers
    if std::env::var("RONDINE_ROLE").is_ok_and(|r| r == "web") {
        panic!("this version is broken");
    }
    app.on_change(audited)
}
