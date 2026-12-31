//! Long jobs, on adapters that can run containers.

use crate::*;
use rondine_jobs::State;

const PART: usize = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub(super) enum Say {
    Add(u32),
    Refuse,
    Bye,
}
impl JobMessage for Say {
    type Reply = u32;
}

/// Adds what it is told.
#[job]
pub(super) async fn rn_talk(job: Job, _: ()) -> Result<u32> {
    let mut sum = 0;
    while let Some(m) = job.next_message::<Say>(5.minutes()).await? {
        match m.message() {
            Say::Add(n) => {
                sum += n;
                m.reply(Ok(sum)).await?;
            }
            Say::Refuse => m.reply(Err(Error::not_found("nothing"))).await?,
            Say::Bye => {
                m.reply(Ok(sum)).await?;
                break;
            }
        }
    }
    Ok(sum)
}

/// Asks until there is an answer. The time of the app may stand still.
async fn ask(h: &Arc<dyn Harness>, key: &str, say: Say) -> std::result::Result<Result<u32>, String> {
    let ctx = h.ctx();
    let limit = ctx.now() + 10.minutes();
    loop {
        h.drain().await.map_err(e2s)?;
        match ctx.job(rn_talk).ask("talk", key, &say).wait(1.seconds()).await {
            Err(e) if e.kind() == ErrorKind::Unavailable && ctx.now() < limit => {}
            done => return Ok(done),
        }
    }
}

async fn messages(h: &Arc<dyn Harness>) -> std::result::Result<(), String> {
    let client = h.ctx().job(rn_talk);
    ensure!(client.start_once("talk", rn_talk.input(&())).await.map_err(e2s)?, "the run exists already");
    // the first one twice: it counts once
    for (key, say, sum) in [("a", Say::Add(2), 2), ("b", Say::Add(3), 5), ("a", Say::Add(2), 2), ("c", Say::Add(1), 6)] {
        let got = ask(h, key, say).await?.map_err(e2s)?;
        ensure!(got == sum, "the answer to `{key}` is {got} instead of {sum}");
    }
    kind(ask(h, "refuse", Say::Refuse).await?, ErrorKind::NotFound)?;
    ensure!(ask(h, "bye", Say::Bye).await?.map_err(e2s)? == 6, "the last answer");
    // the end is noticed later than the answer
    let limit = h.ctx().now() + 10.minutes();
    loop {
        h.drain().await.map_err(e2s)?;
        let i = client.get("talk").await.map_err(e2s)?.ok_or("the run is gone")?;
        if i.state.is_ended() {
            ensure!(i.state == State::Completed && i.output == Some(6), "after the last message: {i:?}");
            break;
        }
        ensure!(h.ctx().now() < limit, "the job does not end after the last message");
        h.ctx().sleep(Duration::from_millis(100)).await;
    }
    kind(client.ask("talk", "late", &Say::Bye).await, ErrorKind::Conflict)?;
    client.clean_up("talk").await.map_err(e2s)
}

/// Copies a file and adds one byte. Every attempt needs a secret. The first attempt fails after its checkpoint; `wait` waits to be stopped.
#[job(secrets)]
pub(super) async fn rn_job(job: Job, mode: String) -> Result<u64> {
    if mode == "wait" {
        job.stopping().await;
        return Ok(0);
    }
    if job.secret("pin").await? != "p\u{1f510}n" {
        return Err(Error::invalid("another secret"));
    }
    if job.checkpoint::<String>()?.is_none() {
        let (mut from, mut to) = (job.open("in").await?, job.create("copy").await?);
        while let Some(b) = from.chunk().await? {
            to.write(b).await?;
        }
        to.write("!").await?;
        to.finish().await?;
        job.save_checkpoint("copied").await?;
        return Err(Error::invalid("planned"));
    }
    let mut copy = job.open("copy").await?;
    let last = copy.read_at(copy.size() - 1, 10).await?;
    if &last[..] != b"!" {
        return Err(Error::internal(format!("the copy ends with {last:?}")));
    }
    Ok(copy.size())
}

async fn end(h: &Arc<dyn Harness>, id: &str, attempt: u32) -> std::result::Result<Info<u64>, String> {
    let ctx = h.ctx();
    // a container needs up to minutes to start
    let limit = ctx.now() + 10.minutes();
    loop {
        h.drain().await.map_err(e2s)?;
        let i = ctx.job(rn_job).get(id).await.map_err(e2s)?.ok_or("the run is gone")?;
        if i.state.is_ended() && i.attempt == attempt {
            return Ok(i);
        }
        ensure!(ctx.now() < limit, "{id} is still {:?}", i.state);
        ctx.sleep(Duration::from_millis(100)).await;
    }
}

pub(super) async fn jobs(h: Arc<dyn Harness>) -> std::result::Result<Outcome, String> {
    let ctx = h.ctx();
    if ctx.platform().jobs().is_none() {
        return Ok(Outcome::Skipped("no containers"));
    }
    let client = ctx.job(rn_job);
    let input = ctx.bucket::<Files>().put("job/in.bin", vec![7u8; PART]).await.map_err(e2s)?;
    let file = BlobRef { bucket: "rn-files".into(), key: input.key };
    let plan = || rn_job.input(&"copy".to_owned()).file_in("in", &file).secret("pin", "p\u{1f510}n");
    client.start_plan("copy", plan()).await.map_err(e2s)?;
    kind(client.start_plan("copy", plan()).await, ErrorKind::Conflict)?;
    client.start("wait", &"wait".to_owned()).await.map_err(e2s)?;

    let i = end(&h, "copy", 1).await?;
    let why = i.error.as_ref().map(|e| e.message.as_str());
    ensure!(i.state == State::Failed && why == Some("planned"), "the first attempt: {i:?}");
    ensure!(i.file("copy").is_ok(), "a finished file is not kept");
    // `on_end` may still be running
    for _ in 0..50 {
        match client.again_with("copy", plan()).await {
            Err(e) if e.kind() == ErrorKind::Unavailable => h.drain().await.map_err(e2s)?,
            done => {
                done.map_err(e2s)?;
                break;
            }
        }
    }
    let i = end(&h, "copy", 2).await?;
    ensure!(i.state == State::Completed && i.output == Some(PART as u64 + 1), "the second attempt: {i:?}");

    client.cancel("wait", "enough").await.map_err(e2s)?;
    // the container's end is only noticed when the app looks after it
    let limit = ctx.now() + 10.minutes();
    while !client.get("wait").await.map_err(e2s)?.is_some_and(|i| i.state.is_ended()) {
        h.advance(5.seconds());
        h.drain().await.map_err(e2s)?;
        ensure!(ctx.now() < limit, "a cancelled job does not end");
        ctx.sleep(Duration::from_millis(100)).await;
    }
    let i = end(&h, "wait", 1).await?;
    ensure!(i.state == State::Cancelled && i.output.is_none(), "after cancelling: {i:?}");

    messages(&h).await?;

    client.clean_up("copy").await.map_err(e2s)?;
    let left = ctx.bucket::<rondine_jobs::Files>().list("files/", None).await.map_err(e2s)?;
    ensure!(left.items.is_empty(), "files are left: {left:?}");
    Ok(Outcome::Passed)
}
