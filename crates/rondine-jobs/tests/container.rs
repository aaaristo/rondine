//! The program of the container, as a process of its own that talks HTTP and gets signals. This test is that
//! program too, when `RONDINE_JOB` is set.

use rondine::jobs::{JobHost, JOB_VAR, LINK_VAR};
use rondine_jobs::prelude::*;
use rondine_jobs::{Files, IntoJob, State};
use rondine_local::LocalRuntime;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

const LARGE: usize = 20 * 1024 * 1024;

#[job(secrets)]
async fn work(job: Job, mode: String) -> Result<usize> {
    if mode == "secret" {
        return Ok(job.secret("login").await?.len());
    }
    if mode == "tidy" {
        job.create("started").await?.finish().await?;
        job.stopping().await;
        job.save_checkpoint(&"tidied up").await?;
        return Ok(1);
    }
    if let Some(text) = job.checkpoint::<String>()? {
        return Ok(text.len());
    }
    let mut out = job.create("large").await?;
    for n in 0..LARGE / 1024 {
        out.write(vec![n as u8; 1024]).await?;
    }
    out.finish().await?;
    if mode == "abort" {
        std::process::abort();
    }
    let mut file = job.open("large").await?;
    let mut size = 0;
    while let Some(b) = file.chunk().await? {
        size += b.len();
    }
    Ok(size)
}

fn app() -> App {
    App::new("container").jobs(jobs![work])
}

/// Starts this program again, as a cloud starts a container.
async fn container(host: Arc<dyn JobHost>) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.env_clear().stdout(Stdio::piped()).stderr(Stdio::piped());
    for name in [JOB_VAR, LINK_VAR] {
        command.env(name, host.env(name).unwrap());
    }
    let child = command.spawn().unwrap();
    let id = child.id().to_string();
    let ended = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap());
    let stop = async {
        host.stopping().await;
        assert!(Command::new("kill").args(["-TERM", &id]).status().unwrap().success());
        std::future::pending::<()>().await
    };
    let out = tokio::select! { out = ended => out.unwrap(), _ = stop => unreachable!() };
    let text = String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
    assert!(!text.contains("?"), "a link is in the log: {text}");
}

async fn ended(rt: &LocalRuntime, id: &str) -> Info<usize> {
    for _ in 0..1500 {
        let i = rt.ctx().job(work).get(id).await.unwrap().unwrap();
        if i.state.is_ended() {
            return i;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{id} does not end");
}

async fn test() {
    // the app as it is, but its job runs in processes
    let app = App::new("container").jobs(vec![work.into_job().run_by(|host| Box::pin(container(host)))]);
    let rt = LocalRuntime::builder(app).in_memory().on_log(|_| ()).build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    tokio::task::yield_now().await;

    let client = rt.ctx().job(work);
    client.start("copy", &"copy".to_owned()).await.unwrap();
    client.start_plan("secret", work.input(&"secret".to_owned()).secret("login", "12345")).await.unwrap();
    client.start("abort", &"abort".to_owned()).await.unwrap();
    client.start("tidy", &"tidy".to_owned()).await.unwrap();
    let i = ended(&rt, "copy").await;
    assert_eq!((i.state, i.output, i.error), (State::Completed, Some(LARGE), None));
    let i = ended(&rt, "secret").await;
    assert_eq!((i.output, i.error), (Some(5), None));
    let i = ended(&rt, "abort").await;
    assert_eq!((i.state, i.files.len()), (State::Interrupted, 1), "{:?}", i.error);

    client.cancel("tidy", "enough").await.unwrap();
    assert_eq!(ended(&rt, "tidy").await.state, State::Cancelled);
    while client.again("tidy").await.is_err_and(|e| e.kind() == rondine::ErrorKind::Unavailable) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    client.cancel("tidy", "enough").await.unwrap();
    ended(&rt, "tidy").await;
    let left = rt.ctx().bucket::<Files>().list("", None).await.unwrap().items;
    assert!(left.iter().all(|f| f.key.starts_with("files/")), "{left:?}");
}

fn main() {
    if std::env::var(JOB_VAR).is_ok() {
        return rondine_fetch::job::run(app());
    }
    tokio::runtime::Runtime::new().unwrap().block_on(test());
    println!("container ... ok");
}
