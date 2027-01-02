---
title: Sandbox
description: "Run Python code that a language model wrote, with your tools and nothing else."
---

Add the crate `rondine-sandbox` to run Python code that a language model wrote. The code can calculate, filter, and call the tools
that you give it. It can't reach anything else: no internet, files, secrets or data of the app.

```rust
use rondine_sandbox::prelude::*;

App::new("tracker").sandbox()

// in any handler
let sandbox = ctx.sandbox().input("limit", 90).tool(list_issues, move |q: Search| search(ctx.clone(), q));
let prompt = sandbox.describe();   // tells the model which tools, inputs and parts of Python there are
// .. ask the model for the code ..
match sandbox.python(&code).await? {
    Run::Done { value, output } => ..,     // the value of the last line, and what the code printed
    Run::Failed { error, output } => ..,   // give it to the model, which can correct its code
    _ => ..,
}
```

So the model can write `[i["id"] for i in list_issues(state="open") if i["age_days"] > limit]` and read one short line, instead of 500
issues. `list_issues` is a `Tool`, the same type as in `rondine-models`.

- It works the same on every target, without a service to set up. The interpreter is
  [Monty](https://github.com/pydantic/monty), which has a subset of Python, and no packages.
- A program gets 5 s of computing time, 32 MB of memory and 100 calls of tools; change that with `.time(d)`, `.memory(bytes)`
  and `.calls(n)`. The time that tools take doesn't count.
- On Cloudflare, programs with very large numbers end earlier, and so do those that sort more than 100,000 values with a `key`.
- The clock shows when the run began and stands still.
- The crate needs Rust 1.98.

**What the code gives back, prints or passes to a tool is untrusted.** It can contain a script or instructions for a model. A tool is also a
way out: don't combine private data with tools that reach strangers. The interpreter is the only wall around the code. An app
that needs more can run the sandbox in a second, private app without tables, and [call](/build/calling-apps/) that.

**To let a person approve an action,** give the code only tools that read. It returns what should happen, a
[workflow](/build/workflows/) waits for the answer, and then the app does exactly that:

```rust
let ids: Vec<u32> = wf.step("choose", move |s| choose(s, code.clone())).await?;   // runs the code
wf.status(&ids)?;                                                                  // what the person sees
if wf.event::<Approved>("approved").timeout(7.days()).await?.is_some_and(|a| a.0) {
    wf.step("close", move |s| close(s, ids.clone())).await?;
}
```

`crates/rondine-sandbox/tests/approval.rs` has the whole example.
