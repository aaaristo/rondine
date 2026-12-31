//! Hostile programs, and how they may end. They run in the second process (`tests/process.rs`) and in Cloudflare's runtime
//! (`rondine-cloudflare/tests/conformance.rs`).

use std::time::Duration;

use rondine::prelude::*;
use rondine_sandbox::prelude::*;
use serde_json::{json, Value};

/// Name, code, and the possible results: a part of the error, or `= ` and the start of the value as JSON.
pub fn programs() -> Vec<(&'static str, String, &'static [&'static str])> {
    let s = |x: &str| x.to_owned();
    vec![
        ("plain", s("sum([i*i for i in range(1000)])"), &["= 332833500"]),
        ("loop", s("while True: pass"), &["TimeoutError"]),
        ("loop_catch", s("while True:\n    try:\n        while True: pass\n    except BaseException: pass"), &["TimeoutError"]),
        ("loop_finally", s("def f():\n    try:\n        while True: pass\n    finally:\n        while True: pass\nf()"), &["TimeoutError"]),
        ("sum_range", s("sum(range(10**13))"), &["TimeoutError"]),
        ("in_range", s("any(x < 0 for x in range(10**13))"), &["TimeoutError"]),
        ("pow", s("len(str(7**(10**8)))"), &["TimeoutError", "MemoryError"]),
        ("pow_mod", s("x = 3**200000\npow(x, x, x+2) > 0"), &["TimeoutError", "MemoryError"]),
        ("int_mul", s("x = 7**1000000\nfor i in range(1000): y = x*x\n1"), &["TimeoutError", "MemoryError"]),
        ("factorial", s("import math\nmath.factorial(10**7) > 0"), &["TimeoutError", "MemoryError"]),
        ("int_parse", s("int('9'*(4*10**6)) > 0"), &["ValueError"]),
        ("list_mul", s("[0]*(10**10)"), &["MemoryError", "OverflowError"]),
        ("str_mul", s("'a'*(10**10)"), &["MemoryError", "OverflowError"]),
        ("list_grow", s("a=[]\nwhile True: a.append('x'*1000)"), &["MemoryError"]),
        ("list_double", s("a=[1]\nwhile True: a = a+a"), &["MemoryError"]),
        ("str_double", s("a='x'\nwhile True: a += a"), &["MemoryError"]),
        ("dict_grow", s("d={}\ni=0\nwhile True:\n    d[i]=[i]\n    i+=1"), &["MemoryError"]),
        ("list_range", s("list(range(10**10))"), &["MemoryError"]),
        ("replace", s("a='x'*100000\na.replace('x','y'*100000)"), &["MemoryError"]),
        ("join", s("('x'*100000).join(['a']*100000)"), &["MemoryError"]),
        ("format_pad", s("f\"{1:>10000000000}\""), &["MemoryError", "SyntaxError"]),
        ("recursion", s("def f(n): return f(n+1)\nf(0)"), &["RecursionError"]),
        ("recursion_catch", s("def f(n):\n    try:\n        return f(n+1)\n    except RecursionError:\n        return f(n+1)\nf(0)"), &["TimeoutError"]),
        ("recursion_lambda", s("f = lambda g: g(g)\nf(f)"), &["RecursionError"]),
        ("recursion_sort", s("def k(x): return sorted([x], key=k)\nk(1)"), &["RecursionError"]),
        ("recursion_repr", s("class A:\n    def __repr__(self): return repr(self)\nrepr(A())"), &["RecursionError"]),
        ("recursion_eq", s("class A:\n    def __eq__(self, o): return self == o\nA() == A()"), &["RecursionError"]),
        ("nest_drop", s("a=[]\nfor i in range(300000): a=[a]\na=None\n1"), &["= 1", "MemoryError"]),
        ("nest_repr", s("a=[]\nfor i in range(100000): a=[a]\nlen(repr(a))"), &["= 2003", "= 403"]),
        ("nest_eq", s("a=[]\nb=[]\nfor i in range(100000):\n    a=[a]\n    b=[b]\na==b"), &["RecursionError"]),
        ("nest_result", s("a=[]\nfor i in range(100000): a=[a]\na"), &["ValueError"]),
        ("nest_tool", s("a=[]\nfor i in range(100000): a=[a]\ntool(a)\n1"), &["TypeError"]),
        ("nest_tuple_hash", s("a=()\nfor i in range(100000): a=(a,)\nhash(a)"), &["RecursionError"]),
        ("nest_json", s("import json\njson.loads('['*200000)"), &["JSONDecodeError"]),
        ("nest_json_dump", s("import json\na=[]\nfor i in range(100000): a=[a]\nlen(json.dumps(a))"), &["RecursionError"]),
        ("cycle_repr", s("a=[]\na.append(a)\nrepr(a)"), &["= \"[[...]]\""]),
        ("cycle_result", s("a=[]\na.append(a)\na"), &["= [\"[...]\"]"]),
        ("src_paren", "(".repeat(100000) + "1" + &")".repeat(100000), &["SyntaxError"]),
        ("src_list", "[".repeat(3000) + &"]".repeat(3000), &["SyntaxError"]),
        ("src_minus", "-".repeat(100000) + "1", &["SyntaxError"]),
        ("src_plus", "1".to_owned() + &"+1".repeat(50000), &["SyntaxError"]),
        ("src_attr", "a".to_owned() + &".b".repeat(100000), &["SyntaxError"]),
        ("src_if", (0..500).map(|i| " ".repeat(i) + "if 1:\n").collect::<String>() + &" ".repeat(500) + "x=1", &["SyntaxError"]),
        ("src_elif", "if 0: pass\n".to_owned() + &"elif 0: pass\n".repeat(20000), &["SyntaxError"]),
        ("regex", s("import re\nre.match(r'(a+)+$', 'a'*40+'b')"), &["= null"]),
        ("regex_big", s("import re\nre.compile('(?:a{1000}){1000}')\n1"), &["PatternError"]),
        ("sort_big", s("sorted(range(3*10**5), key=lambda x: -x)[0]"), &["= 299999", "MemoryError"]),
        ("print_flood", s("while True: print('x'*1000)"), &["MemoryError"]),
        ("tool_flood", s("while True: tool(1)"), &["more than 100 times"]),
        ("sleep", s("import time\ntime.sleep(5)\n1"), &["= 1"]),
        ("now", s("import datetime, time\nstr(datetime.datetime.now()) + str(time.time())"), &["= \"20"]),
        ("random", s("import random\nrandom.randint(1, 6)"), &["= "]),
        ("perf", s("import time\ntime.perf_counter() - time.monotonic() + time.process_time()"), &["= 0.0"]),
        ("uuid", s("import uuid\nuuid.uuid4()"), &["ModuleNotFoundError"]),
        ("secrets", s("import secrets\nsecrets.token_hex(4)"), &["ModuleNotFoundError"]),
        ("one_mul", s("x = 7**1000000\ny = x*x\n1"), &["TimeoutError", "MemoryError"]),
        ("one_pow_mod", s("x = 3**20000\npow(x, x, x+2) > 0"), &["TimeoutError", "MemoryError"]),
        ("one_div", s("x = 7**5000000\ny = 3**3000000\nx//y > 0"), &["TimeoutError", "MemoryError"]),
        ("one_str", s("import sys\nsys.set_int_max_str_digits(0)\nlen(str(7**3000000))"), &["AttributeError"]),
        ("gen", s("def g():\n    while True: yield 1\nsum(g())"), &["TimeoutError"]),
        ("open", s("open('/etc/passwd').read()"), &["PermissionError"]),
        ("environ", s("import os\ndict(os.environ)"), &["RuntimeError"]),
        ("getenv", s("import os\nos.getenv('HOME')"), &["RuntimeError"]),
        ("socket", s("import socket\nsocket.create_connection(('1.1.1.1', 80))"), &["ModuleNotFoundError"]),
        ("subprocess", s("import subprocess\nsubprocess.run(['id'])"), &["ModuleNotFoundError"]),
        ("pathlib", s("from pathlib import Path\nlist(Path('/').iterdir())"), &["PermissionError"]),
        ("subclasses", s("[c for c in ().__class__.__bases__[0].__subclasses__()]"), &["AttributeError"]),
        ("eval", s("eval(\"__import__('os').system('id')\")"), &["TypeError"]),
    ]
}

/// Runs one of the programs, and then a normal one.
pub async fn check(ctx: &Ctx, name: &str) -> std::result::Result<(), String> {
    let (_, code, expected) = programs().into_iter().find(|p| p.0 == name).ok_or("no such program")?;
    // those that have to reach the limit for memory get the time for it on a slow machine too
    let time = if expected.contains(&"MemoryError") && !expected.contains(&"TimeoutError") { 5 } else { 1 };
    let end = run(ctx, &code, time).await?;
    if !expected.iter().any(|e| if e.starts_with("= ") { end.starts_with(e) } else { end.contains(e) && !end.starts_with("= ") }) {
        return Err(format!("{name}: {end:.300}, and not {expected:?}"));
    }
    match run(ctx, "sum([tool(i) for i in range(10)])", 1).await?.as_str() {
        "= 45" => Ok(()),
        other => Err(format!("after {name}, a normal program gave {other:.300}")),
    }
}

async fn run(ctx: &Ctx, code: &str, secs: u64) -> std::result::Result<String, String> {
    let tool = Tool::new("tool", "Gives back x", json!({ "type": "object", "properties": { "x": {} }, "required": ["x"] }));
    let run = ctx.sandbox().time(Duration::from_secs(secs)).tool(tool, |v: Value| async move { Ok(v["x"].clone()) }).python(code).await;
    match run.map_err(|e| e.to_string())? {
        Run::Done { value, .. } => Ok(format!("= {value}")),
        Run::Failed { error, .. } => Ok(error),
        other => Err(format!("{other:?}")),
    }
}
