//! Writes down everything that happens to it. Three variables choose what is built: `NOTES_APP`, its name, `NOTES_VERSION`, and
//! `NOTES_SLEEPS`, with which its schedule leaves it time to sleep.

use rondine::prelude::*;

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

pub fn app() -> App {
    let app = App::new(NAME)
        .endpoints(endpoints![add, later, events, about])
        .var_or("CLOUD", "none")
        .var_on(rondine::app::Cloud::K8s, "CLOUD", "k8s")
        .secret("PASSWORD")
        .tables(tables![Note, Event])
        .bucket::<Papers>()
        .on_change(noted)
        .on_message(print)
        .on_message(slow)
        .on_upload(arrived);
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
