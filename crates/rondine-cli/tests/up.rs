//! `rondine up`, `preview`, `status` and `down` for several apps on LocalStack. Runs with
//! `RONDINE_TEST_LOCALSTACK=http://localhost:4566`. The programs in the release are not real ones: they are deployed, but
//! never called.

mod common;

use common::{app, TestProject};
use sha2::{Digest, Sha256};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

fn sha(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

/// Forwards to LocalStack, but doesn't create functions whose name starts with `refused`.
fn proxy(upstream: String, refused: Arc<Mutex<Option<&'static str>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let (upstream, refused) = (upstream.clone(), refused.clone());
            std::thread::spawn(move || {
                let _ = forward(client, &upstream, *refused.lock().unwrap());
            });
        }
    });
    address
}

/// Reads up to the end of the headers, and returns them without that end, and what came after it.
fn head(from: &mut TcpStream) -> std::io::Result<(String, Vec<u8>)> {
    let (mut bytes, mut buf) = (Vec::new(), [0; 16 * 1024]);
    loop {
        if let Some(at) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            return Ok((String::from_utf8_lossy(&bytes[..at]).into_owned(), bytes[at + 4..].to_vec()));
        }
        match from.read(&mut buf)? {
            0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            n => bytes.extend(&buf[..n]),
        }
    }
}

/// One request per connection.
fn without_keep_alive(head: &str) -> String {
    let lines: Vec<&str> = head.lines().filter(|l| !l.to_ascii_lowercase().starts_with("connection:")).collect();
    format!("{}\r\nconnection: close\r\n\r\n", lines.join("\r\n"))
}

fn forward(mut client: TcpStream, upstream: &str, refused: Option<&str>) -> std::io::Result<()> {
    let (request, mut body) = head(&mut client)?;
    let header = |name: &str| request.lines().find_map(|l| l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.trim().to_owned()));
    let length: usize = header("content-length").and_then(|l| l.parse().ok()).unwrap_or(0);
    if header("expect").is_some() {
        client.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
    }
    while body.len() < length {
        let mut buf = vec![0; 64 * 1024];
        match client.read(&mut buf)? {
            0 => break,
            n => body.extend(&buf[..n]),
        }
    }
    let creates = refused.is_some_and(|app| {
        request.starts_with("POST ") && request.lines().next().unwrap_or_default().contains("/functions ") && String::from_utf8_lossy(&body).contains(&format!("\"FunctionName\":\"{app}-"))
    });
    if creates {
        let text = r#"{"Type":"User","Message":"refused by the test"}"#;
        return write!(client, "HTTP/1.1 403 Forbidden\r\nx-amzn-errortype: AccessDeniedException\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}", text.len());
    }
    let mut server = TcpStream::connect(upstream.trim_start_matches("http://"))?;
    server.write_all(without_keep_alive(&request).as_bytes())?;
    server.write_all(&body)?;
    let (answer, rest) = head(&mut server)?;
    client.write_all(without_keep_alive(&answer).as_bytes())?;
    client.write_all(&rest)?;
    std::io::copy(&mut server, &mut client).map(|_| ())
}

/// Writes the release that `rondine build test` would make, with programs that only look like ones.
fn fake_release(p: &TestProject) -> String {
    let out = p.run(&["describe", "--json"]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let d: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(d["protocol"], 10);
    let pretty = |v: &Value| serde_json::to_string_pretty(v).unwrap();
    let mut ids = serde_json::Map::new();
    let mut files = Vec::new();
    for a in d["apps"].as_array().unwrap() {
        let name = a["app"]["manifest"]["app"].as_str().unwrap();
        let program = format!("the program of {name}");
        let index = pretty(&json!({ "format": 1, "manifest": a["app"]["manifest"], "files": { "aws": { "app": sha(program.as_bytes()) } } }));
        ids.insert(name.to_owned(), json!(sha(index.as_bytes())[..16]));
        files.push((name.to_owned(), index, program));
    }
    let index = pretty(&json!({ "format": 1, "apps": ids }));
    let id = sha(index.as_bytes())[..16].to_owned();
    for (name, release, program) in files {
        p.write(&format!(".rondine/releases/{id}/{name}/release.json"), &release);
        p.write(&format!(".rondine/releases/{id}/{name}/aws/app"), &program);
    }
    p.write(&format!(".rondine/releases/{id}/project.json"), &index);
    id
}

/// The first of the texts that isn't after the one before it.
fn in_order(text: &str, wanted: &[&str]) {
    let mut from = 0;
    for w in wanted {
        from += text[from..].find(w).unwrap_or_else(|| panic!("no `{w}` after byte {from}:\n{text}")) + w.len();
    }
}

#[test]
fn several_apps_go_up_and_down() {
    let Ok(localstack) = std::env::var("RONDINE_TEST_LOCALSTACK") else {
        eprintln!("skipped: set RONDINE_TEST_LOCALSTACK");
        return;
    };
    let environments = r#".env("test", Env::new().target(aws::target("aws-ls").account("000000000000").region("us-east-1")))"#;
    let apps = |billing_calls: &[&str]| [("mail", app("mail", "", &["shop"])), ("shop", app("shop", "", &["billing"])), ("billing", app("billing", "", billing_calls))];
    let refused = Arc::new(Mutex::new(None));
    let endpoint = proxy(localstack, refused.clone());
    let project = TestProject::new("up", &apps(&[]), environments);
    let run = |args: &[&str], ok: bool| -> String {
        let out = project.command(args).env("RONDINE_AWS_ENDPOINT", &endpoint).env("AWS_ACCESS_KEY_ID", "test").env("AWS_SECRET_ACCESS_KEY", "test").output().unwrap();
        let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert_eq!(out.status.success(), ok, "rondine {}\n{text}", args.join(" "));
        text
    };
    // left from an earlier run that stopped
    run(&["down", "test", "--yes", "--delete-data"], true);

    // called apps first
    let id = fake_release(&project);
    let plan = run(&["preview", "test", "--artifact", &id], true);
    in_order(&plan, &["== billing ==", "== shop ==", "once `billing` is deployed", "== mail ==", "once `shop` is deployed", &format!("rondine up test --artifact {id}")]);

    // an app alone needs those it calls, and nothing happens without them
    let alone = run(&["up", "test", "--yes", "--app", "shop", "--artifact", &id], false);
    assert!(alone.contains("`shop` calls `billing`, which isn't deployed on aws-ls; nothing was changed") && !alone.contains("applying"), "{alone}");

    // shop fails: billing stays, and mail isn't started
    *refused.lock().unwrap() = Some("shop");
    let failed = run(&["up", "test", "--yes", "--artifact", &id], false);
    let squeezed = failed.split_whitespace().collect::<Vec<_>>().join(" ");
    in_order(&squeezed, &["applying billing on aws-ls", "applying shop on aws-ls", "billing aws-ls done (created)", "shop aws-ls failed: ", "refused by the test", "mail aws-ls not started"]);
    in_order(&failed, &["`test` has the new version of `billing`, but not (all of it) of `shop` and `mail`", &format!("continue with: rondine up test --artifact {id}")]);
    assert!(!failed.contains("applying mail"));

    // the next one continues, and does nothing twice
    *refused.lock().unwrap() = None;
    let continued = run(&["up", "test", "--yes", "--artifact", &id], true);
    in_order(&continued, &["applying shop on aws-ls", "applying mail on aws-ls"]);
    assert!(!continued.contains("applying billing"), "{continued}");
    let same = run(&["up", "test", "--yes", "--artifact", &id], true);
    assert!(same.contains("environment `test` is up to date"), "{same}");

    // whoever calls an app goes before it
    let warning = run(&["down", "test", "--yes", "--app", "billing"], true);
    assert!(warning.contains("`shop` still calls `billing` on aws-ls; those calls will fail"), "{warning}");
    let status = run(&["status", "test"], true);
    assert_eq!(status.matches("not deployed").count(), 1, "{status}");
    // it comes back, and so do the calls to it
    in_order(&run(&["up", "test", "--yes", "--artifact", &id], true), &["applying billing on aws-ls", "applying shop on aws-ls"]);
    in_order(&run(&["down", "test", "--yes", "--delete-data"], true), &["== mail ==", "== shop ==", "== billing =="]);
    assert_eq!(run(&["status", "test"], true).matches("not deployed").count(), 3);

    // apps that call each other
    for (name, source) in apps(&["shop"]) {
        project.write(&project.app_file(name, "src/lib.rs"), &source);
    }
    let id = fake_release(&project);
    let up = run(&["up", "test", "--yes", "--artifact", &id], true);
    in_order(
        &up,
        &["applying shop on aws-ls", "without its calls to `billing`", "applying billing on aws-ls", "applying shop on aws-ls", "now with its calls", "applying mail on aws-ls"],
    );
    let same = run(&["up", "test", "--yes", "--artifact", &id], true);
    assert!(same.contains("environment `test` is up to date"), "{same}");
    run(&["down", "test", "--yes", "--delete-data"], true);
}
