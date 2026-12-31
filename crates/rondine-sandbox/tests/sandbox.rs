use rondine::{App, Ctx, Error, ErrorKind};
use rondine_local::LocalRuntime;
use rondine_sandbox::prelude::*;
use serde::Deserialize;
use serde_json::{json, Value};

async fn ctx() -> (LocalRuntime, Ctx) {
    let t = LocalRuntime::in_memory(App::new("boxed").sandbox()).unwrap();
    let ctx = t.ctx().clone();
    (t, ctx)
}

#[derive(Deserialize)]
struct Search {
    query: String,
    #[serde(default)]
    limit: Option<u32>,
}

fn search() -> Tool {
    Tool::new(
        "search",
        "Finds issues",
        json!({
            "type": "object",
            "properties": { "limit": { "type": "integer", "description": "How many at most" }, "query": { "type": "string" } },
            "required": ["query"],
        }),
    )
}

fn with_search(ctx: &Ctx) -> Sandbox {
    ctx.sandbox().tool(search(), |s: Search| async move {
        match s.query.as_str() {
            "none" => Err(Error::not_found("no such project")),
            "broken" => Err(Error::internal("password=hunter2")),
            q => Ok((0..s.limit.unwrap_or(3)).map(|i| json!({ "id": i, "q": q, "age": i * 50 })).collect::<Vec<_>>()),
        }
    })
}

async fn value(s: Sandbox, code: &str) -> Value {
    match s.python(code).await.unwrap() {
        Run::Done { value, .. } => value,
        other => panic!("{code}: {other:?}"),
    }
}

async fn error(s: Sandbox, code: &str) -> String {
    match s.python(code).await.unwrap() {
        Run::Failed { error, .. } => error,
        other => panic!("{code}: {other:?}"),
    }
}

#[tokio::test]
async fn code_works_with_inputs_and_tools() {
    let (_t, ctx) = ctx().await;
    let code = "issues = search(query='bug', limit=5)\nold = [i['id'] for i in issues if i['age'] > limit]\nf'{len(old)} of {len(issues)}'";
    assert_eq!(value(with_search(&ctx).input("limit", 90), code).await, "3 of 5");
    // without names: the required input first
    assert_eq!(value(with_search(&ctx), "len(search('bug', 7))").await, 7);
}

#[tokio::test]
async fn values_go_in_and_out() {
    let (_t, ctx) = ctx().await;
    let v = json!({ "n": null, "b": true, "i": -7, "big": u64::MAX, "f": 1.5, "s": "è\n'", "l": [1, [2]], "o": { "k": {} } });
    assert_eq!(value(ctx.sandbox().input("v", &v), "v").await, v);
    assert_eq!(value(ctx.sandbox(), "(1, 'a')").await, json!([1, "a"]));
    assert_eq!(value(ctx.sandbox(), "{1: 2}").await, json!({ "1": 2 }));
    assert_eq!(value(ctx.sandbox(), "float('nan')").await, Value::Null);
    assert_eq!(value(ctx.sandbox(), "10**30").await, "1000000000000000000000000000000");
    assert_eq!(value(ctx.sandbox(), "x = 1").await, Value::Null);
    assert_eq!(value(ctx.sandbox(), "from datetime import date\nstr(date(2026, 3, 4))").await, "2026-03-04");
}

#[tokio::test]
async fn errors_are_for_the_model() {
    let (_t, ctx) = ctx().await;
    let e = error(ctx.sandbox(), "a = 1\na.b").await;
    assert!(e.contains("line 2") && e.contains("AttributeError"), "{e}");
    assert!(error(ctx.sandbox(), "def (").await.contains("SyntaxError"));

    // what is wrong with a call
    assert!(error(with_search(&ctx), "search()").await.contains("missing field `query`"));
    assert!(error(with_search(&ctx), "search(query=1)").await.contains("expected a string"));
    assert!(error(with_search(&ctx), "search(q='x')").await.contains("unexpected keyword argument 'q'"));
    assert!(error(with_search(&ctx), "search('a', 1, 2)").await.contains("takes 2 positional arguments but 3 were given"));
    assert!(error(with_search(&ctx), "search('a', query='b')").await.contains("multiple values for argument 'query'"));

    // the tool's own errors, which the code can catch; internal ones without details
    assert!(error(with_search(&ctx), "search('none')").await.contains("no such project"));
    let e = error(with_search(&ctx), "search('broken')").await;
    assert!(e.contains("search() failed") && !e.contains("hunter2"), "{e}");
    assert_eq!(value(with_search(&ctx), "try:\n    r = search('none')\nexcept Exception as e:\n    r = str(e)\nr").await, "search(): no such project");
}

#[tokio::test]
async fn output_has_a_limit() {
    let (_t, ctx) = ctx().await;
    let Run::Done { output, .. } = ctx.sandbox().output(100).python("print('a' * 80)\nprint('b' * 80)").await.unwrap() else { panic!() };
    assert!(output.starts_with("aaaa") && output.ends_with("bbb\n") && output.contains("[... 62 characters left out ...]"), "{output}");
    let Run::Failed { output, .. } = ctx.sandbox().python("print('before')\n1/0").await.unwrap() else { panic!() };
    assert_eq!(output, "before\n");
}

#[tokio::test]
async fn the_clock_stands_still() {
    let (_t, ctx) = ctx().await;
    let v = value(ctx.sandbox(), "import time\nfrom datetime import datetime\na = datetime.now()\ntime.sleep(1000)\n[a == datetime.now(), time.time()]").await;
    assert_eq!(v[0], true);
    assert!((v[1].as_f64().unwrap() * 1000.0 - ctx.now().as_millis() as f64).abs() < 60_000.0, "{v}");
    let v = value(ctx.sandbox(), "import random\nrandom.random()").await;
    assert_ne!(v, value(ctx.sandbox(), "import random\nrandom.random()").await);
}

#[tokio::test]
async fn wrong_settings_are_errors_of_the_app() {
    let (_t, ctx) = ctx().await;
    for s in [ctx.sandbox().input("not a name", 1), ctx.sandbox().input("class", 1), with_search(&ctx).input("search", 1)] {
        assert_eq!(s.python("1").await.unwrap_err().kind(), ErrorKind::Invalid);
    }
}

#[tokio::test]
async fn the_model_can_read_what_there_is() {
    let (_t, ctx) = ctx().await;
    let text = with_search(&ctx).input("limit", 1).describe();
    assert!(text.contains("def search(query: str, limit: int = ...):\n    Finds issues\n    limit: How many at most\n"), "{text}");
    assert!(text.contains("These variables exist: limit"));
}

/// Where Monty can't stop for a tool. If this fails after an update, the text of `describe` can be shorter.
#[tokio::test]
async fn where_tools_can_be_called() {
    let (_t, ctx) = ctx().await;
    let works = [
        "[len(search('a', i)) for i in range(3)]",
        "{i: len(search('a', i)) for i in range(3)}",
        "def f(i): return len(search('a', i))\n[f(i) for i in range(3)]",
        "f = lambda i: len(search('a', i))\nf(2)",
        "list(map(lambda i: len(search('a', i)), [1]))",
        "class A:\n    def f(self): return search('a')\nA().f()",
    ];
    let mut not = Vec::new();
    for code in works {
        if let Run::Failed { error, .. } = with_search(&ctx).python(code).await.unwrap() {
            not.push((code, error));
        }
    }
    assert!(not.is_empty(), "{not:#?}");
    for code in ["sum(len(search('a', i)) for i in range(3))", "sorted([2, 1], key=lambda i: len(search('a', i)))"] {
        let e = error(with_search(&ctx), code).await;
        assert!(e.contains("cannot suspend"), "{code}: {e}");
    }
}
