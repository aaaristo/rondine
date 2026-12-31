//! The sandbox in its real, second process. Without the test harness, as that process is this program started again.

use std::time::{Duration, Instant};

use rondine::App;
use rondine_sandbox::prelude::*;
use serde_json::{json, Value};

mod programs;

fn app() -> App {
    App::new("boxed").sandbox()
}

fn echo() -> Tool {
    Tool::new("echo", "Gives back x", json!({ "type": "object", "properties": { "x": {} }, "required": ["x"] }))
}

fn main() {
    // the second process ends in here
    let app = app();
    if std::env::args().any(|a| a == "--list") {
        return;
    }
    tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap().block_on(async {
        let t = rondine_local::LocalRuntime::in_memory(app).unwrap();
        let ctx = t.ctx().clone();
        let limited = || ctx.sandbox().time(Duration::from_secs(1)).tool(echo(), |v: Value| async move { Ok(v["x"].clone()) });
        let error = async |code: &str| match limited().python(code).await.unwrap() {
            Run::Failed { error, .. } => error,
            done => panic!("{code}: {done:?}"),
        };

        let run = limited().python("print('hi')\nsum([echo(i) for i in range(10)])").await.unwrap();
        assert_eq!(run, Run::Done { value: json!(45), output: "hi\n".into() });

        // the app's environment stays outside
        std::env::set_var("BOXED_KEY", "secret");
        for code in ["import os\nos.environ['BOXED_KEY']", "import os\nos.getenv('BOXED_KEY')", "open('/etc/hosts').read()", "import socket", "import subprocess"] {
            assert!(!error(code).await.contains("secret"), "{code}");
        }

        // limits
        for (code, expected) in [
            ("while True: pass", "TimeoutError"),
            ("a = []\nwhile True: a.append('x' * 1000)", "MemoryError"),
            ("[0] * 10**10", "MemoryError"),
            ("def f(n): return f(n + 1)\nf(0)", "RecursionError"),
            ("while True: echo(1)", "more than 100 times"),
            ("while True: print('x' * 1000)", "printed too much"),
            ("while True:\n    try: print('x' * 1000)\n    except BaseException: pass", "Error"),
        ] {
            let e = error(code).await;
            assert!(e.contains(expected), "{code}: {e}");
        }

        // nested values: up to 100 levels go in and out
        let nested = |levels: usize| format!("a = 1\nfor i in range({levels}): a = [a]\n");
        let run = limited().python(&(nested(100) + "echo(a) == a and echo({'k': a[0]})")).await.unwrap();
        assert!(matches!(run, Run::Done { .. }), "{run:?}");
        for levels in [101, 100_000] {
            for (last, expected) in [("a", "the result has more than 100 levels"), ("echo(a)", "argument 'x' has more than 100 levels")] {
                let e = error(&(nested(levels) + last)).await;
                assert!(e.contains(expected), "{levels} {last}: {e}");
            }
        }
        let deep = (0..101).fold(json!(1), |v, _| json!([v]));
        let run = ctx.sandbox().input("a", &deep).python("1").await;
        assert!(run.unwrap_err().to_string().contains("100 levels"));
        let give = Tool::new("give", "Gives something deep", json!({ "type": "object", "properties": {} }));
        let run = ctx.sandbox().tool(give, move |_: Value| std::future::ready(Ok(deep.clone()))).python("try: give()\nexcept RuntimeError as e: r = str(e)\nr").await.unwrap();
        assert!(matches!(&run, Run::Done { value, .. } if value.as_str().unwrap().contains("100 levels")), "{run:?}");

        // one calculation that the interpreter doesn't interrupt: the app ends the process
        let began = Instant::now();
        let e = error("x = 7**30000000\ny = 3**20000000\nz = x // y\n1").await;
        assert!(e.contains("TimeoutError") || e.contains("MemoryError"), "{e}");
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());

        // many at once: each has its own memory
        let big = "a = ['x' * 1000 for i in range(20000)]\nb = echo(len(a))\nlen(a) + b";
        let runs = futures::future::join_all((0..8).map(|_| limited().python(big))).await;
        for r in runs {
            assert_eq!(r.unwrap(), Run::Done { value: json!(40000), output: String::new() });
        }

        // hostile programs
        use futures::StreamExt;
        let names = programs::programs().into_iter().map(|p| p.0);
        let results: Vec<_> = futures::stream::iter(names).map(|n| programs::check(&ctx, n)).buffer_unordered(4).collect().await;
        let wrong: Vec<String> = results.into_iter().filter_map(std::result::Result::err).collect();
        assert!(wrong.is_empty(), "{wrong:#?}");

        // no process is left
        let me = std::process::id().to_string();
        let children = std::process::Command::new("pgrep").args(["-P", &me]).output().unwrap();
        // pgrep itself doesn't list itself
        assert_eq!(String::from_utf8_lossy(&children.stdout).trim(), "", "processes are left");

        let began = Instant::now();
        for _ in 0..20 {
            limited().python("1").await.unwrap();
        }
        println!("test process ... ok, one run takes {:?}", began.elapsed() / 20);
    });
}
