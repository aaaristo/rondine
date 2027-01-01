//! `rondine start` with several apps: real processes, real ports. It compiles a small project, so it only runs with
//! `RONDINE_TEST_START=1`.
#![cfg(unix)]

mod common;

use common::{app, TestProject};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::CommandExt;
use std::process::{Child, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

/// Stops the command and all it started.
struct Started(Child);

impl Drop for Started {
    fn drop(&mut self) {
        let _ = std::process::Command::new("kill").args(["-TERM", "--", &format!("-{}", self.0.id())]).status();
        let _ = self.0.wait();
    }
}

struct Lines {
    from: Receiver<String>,
    all: Vec<String>,
}

impl Lines {
    /// Waits for a line with `text`, and returns the lines since the last call.
    fn until(&mut self, text: &str) -> Vec<String> {
        self.until_one_of(&[text])
    }

    fn until_one_of(&mut self, texts: &[&str]) -> Vec<String> {
        let start = self.all.len();
        let end = Instant::now() + Duration::from_secs(240);
        while let Ok(line) = self.from.recv_timeout(end.saturating_duration_since(Instant::now())) {
            eprintln!("| {line}");
            self.all.push(line);
            if texts.iter().any(|t| self.all.last().unwrap().contains(t)) {
                return self.all[start..].to_vec();
            }
        }
        panic!("no line with one of {texts:?}:\n{}", self.all.join("\n"));
    }
}

/// An answer's status and body; waits until something listens.
fn ask(method: &str, port: u16, path: &str) -> (u16, String) {
    let end = Instant::now() + Duration::from_secs(20);
    let mut socket = loop {
        match TcpStream::connect(("127.0.0.1", port)) {
            Ok(s) => break s,
            Err(e) => assert!(Instant::now() < end, "port {port}: {e}"),
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    write!(socket, "{method} {path} HTTP/1.1\r\nhost: localhost\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").unwrap();
    let mut text = String::new();
    socket.read_to_string(&mut text).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    (head.split(' ').nth(1).unwrap().parse().unwrap(), body.to_owned())
}

/// The first of four ports in a row that nobody uses.
fn free_ports() -> u16 {
    (20_000..30_000).step_by(4).find(|p| (0..4).all(|i| TcpListener::bind(("127.0.0.1", p + i)).is_ok())).unwrap()
}

#[test]
fn several_apps_run_together_and_restart_alone() {
    if std::env::var("RONDINE_TEST_START").is_err() {
        eprintln!("skipped: set RONDINE_TEST_START=1");
        return;
    }
    let project = TestProject::new(
        "start",
        &[("shop", app("shop", "I am shop", &["billing"])), ("billing", app("billing", "first", &[]))],
        r#".env("dev", Env::new().target(local::target())).default_env("dev")"#,
    );
    let port = free_ports();
    let mut cmd = project.command(&["start", "--port", &port.to_string()]);
    let mut child = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).process_group(0).spawn().unwrap();
    let (to, from) = channel();
    for stream in [Box::new(child.stdout.take().unwrap()) as Box<dyn Read + Send>, Box::new(child.stderr.take().unwrap())] {
        let to = to.clone();
        std::thread::spawn(move || BufReader::new(stream).lines().map_while(Result::ok).for_each(|l| drop(to.send(l))));
    }
    // so that waiting for a line ends when the command does
    drop(to);
    let _started = Started(child);
    let mut lines = Lines { from, all: Vec::new() };
    let first = lines.until("rondine: watching");
    assert!(first.iter().any(|l| l.contains("shop") && l.contains(&format!("http://127.0.0.1:{port}"))), "{first:#?}");
    assert!(first.iter().any(|l| l.contains("billing") && l.contains(&format!("http://127.0.0.1:{}", port + 1))), "{first:#?}");

    // `billing` may need longer to start
    assert_eq!(ask("GET", port + 1, "/text").0, 200);
    // through both, without an address in the code
    assert_eq!(ask("GET", port, "/through"), (200, "\"first\"".to_owned()));
    // the same table name, but each app has its own data
    assert_eq!((ask("POST", port, "/visits").1, ask("POST", port, "/visits").1, ask("POST", port + 1, "/visits").1), ("1".into(), "2".into(), "1".into()));
    let data = project.root.join(".rondine/local/apps");
    assert!(data.join("shop/local").is_dir() && data.join("billing/local").is_dir());

    // only the app that changed
    project.write(&project.app_file("billing", "src/lib.rs"), &app("billing", "second", &[]));
    let done = lines.until("rondine: restarted");
    assert_eq!(done.last().unwrap(), "rondine: restarted `billing`");
    assert!(done.iter().any(|l| l.starts_with("[billing] ")) || lines.all.iter().any(|l| l.starts_with("[billing] ")), "{:#?}", lines.all);
    assert_eq!(ask("POST", port + 1, "/visits").1, "2", "its data is still there");
    assert_eq!(ask("GET", port, "/through"), (200, "\"second\"".to_owned()));

    // a mistake stops nothing
    project.write(&project.app_file("billing", "src/lib.rs"), "pub fn app() -> rondine::App { oops }\n");
    lines.until("still running the previous build");
    assert_eq!(ask("GET", port, "/through"), (200, "\"second\"".to_owned()));

    // another app
    project.write(&project.app_file("billing", "src/lib.rs"), &app("billing", "second", &[]));
    // on macOS, debug information has the time of the build, so the same source is another program
    lines.until_one_of(&["rondine: nothing that runs has changed", "rondine: restarted `billing`"]);
    project.write(&project.deploy_file("src/main.rs"), "use rondine_deploy::{local, prelude::*};\nfn main() {\n    rondine_deploy::run(Project::new().app(shop::app()), Environments::new().env(\"dev\", Env::new().target(local::target())).default_env(\"dev\"))\n}\n");
    lines.until("rondine: restarted");
    assert_eq!(ask("GET", port, "/text").1, "\"I am shop\"");
}
