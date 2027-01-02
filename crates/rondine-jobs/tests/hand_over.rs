//! An app hands an upload over, and a job finishes it with nothing but the links.

use rondine::{ErrorKind, HandedUpload};
use rondine_jobs::prelude::*;
use rondine_local::LocalRuntime;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

const MIB: usize = 1 << 20;

#[derive(Bucket)]
#[bucket(name = "papers")]
struct Papers;

static ARRIVED: AtomicUsize = AtomicUsize::new(0);

#[on_upload(Papers, prefix = "scanned/")]
async fn approved(ctx: Ctx, file: BlobRef) -> Result<()> {
    assert_eq!(ctx.bucket::<Papers>().head(&file).await?.unwrap().size, 12 * MIB as u64);
    ARRIVED.fetch_add(1, SeqCst);
    Ok(())
}

/// Delivers 12 MiB. The first attempt fails when the file is finished, as if its end had got lost.
#[job]
async fn deliver(job: Job, to: HandedUpload) -> Result<u32> {
    let mut out = to.writer(&job)?;
    for _ in 0..12 {
        out.write(vec![7u8; MIB]).await?;
    }
    out.finish().await?;
    if job.attempt() == 1 {
        return Err(Error::invalid("planned"));
    }
    Ok(job.attempt())
}

async fn ended(rt: &LocalRuntime, attempt: u32) -> Info<u32> {
    for _ in 0..2000 {
        let i = rt.ctx().job(deliver).get("one").await.unwrap().unwrap();
        if i.state.is_ended() && i.attempt == attempt {
            return i;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the job does not end");
}

#[tokio::test]
async fn a_job_finishes_an_upload_of_an_app() {
    let app = App::new("papers").bucket::<Papers>().on_upload(approved).jobs(jobs![deliver]);
    let rt = LocalRuntime::builder(app).in_memory().on_log(|_| ()).build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (ctx, files) = (rt.ctx(), rt.ctx().bucket::<Papers>());
    let handed = files.upload("scanned/a.pdf").part_size(5 * MIB as u64).hand_over(20 * MIB as u64, Duration::from_secs(600)).await.unwrap();
    let client = ctx.job(deliver);
    client.start("one", &handed).await.unwrap();
    assert_eq!(ended(&rt, 1).await.error.unwrap().message, "planned");
    for _ in 0..200 {
        match client.again_with("one", deliver.input(&handed)).await {
            Err(e) if e.kind() == ErrorKind::Unavailable => tokio::time::sleep(Duration::from_millis(20)).await,
            done => {
                done.unwrap();
                break;
            }
        }
    }
    assert_eq!(ended(&rt, 2).await.output, Some(2), "the second attempt notices that the file is finished");
    for _ in 0..500 {
        if ARRIVED.load(SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(ARRIVED.load(SeqCst), 1);

    // links that lead into a private network are refused when the writer says so
    let mut out = handed.writer(ctx).unwrap().public_only();
    out.write("x").await.unwrap();
    assert_eq!(out.finish().await.unwrap_err().kind(), ErrorKind::Invalid);
    // a wrong size
    let exact = files.upload("scanned/b.pdf").size(3).hand_over(10, Duration::from_secs(600)).await.unwrap();
    let mut out = exact.writer(ctx).unwrap();
    out.write("ab").await.unwrap();
    assert_eq!(out.finish().await.unwrap_err().kind(), ErrorKind::Invalid);
    let mut out = exact.writer(ctx).unwrap();
    assert_eq!(out.write("abcd").await.unwrap_err().kind(), ErrorKind::LimitExceeded);
}
