# Design: sandboxes

**Status:** proposal, 2026-12-31. The crate isn't built and its API is a sketch. A small test program has shown that the
main idea works, see [What was tested](#what-was-tested). "To check" marks what is still open.

## Summary

The new crate `rondine-sandbox` runs Python code that a language model wrote. The code can calculate, filter, and call the
tools that the app hands it. It can't reach anything else: no internet, files, secrets or data of the app.

It uses [Monty](https://github.com/pydantic/monty), a Python interpreter in Rust that was made for this. Monty is part of
the app's program, so there is no service to set up, nothing to pay while idle, and the same behaviour on every
cloud, on a laptop, and later on [servers and Kubernetes](server-and-kubernetes.md).

**A program can wait for days.** When the code calls a tool, Monty pauses. The paused program can be saved, and it goes on in
the middle later, in another process.

**Rondine gives the building blocks, the app builds the agent.** Which tools a run gets, who has to approve what, and what
happens next is up to the app.

## What it looks like

```rust
let run = ctx
    .sandbox()
    .input("limit", 90)
    .tool(search_issues, |q: Search| github.search(q))   // the app runs it, with its own key
    .declare(close_issues)                               // the app only gets the request
    .python(&code)
    .await?;
```

The model wrote:

```python
issues = search_issues(query="is:open label:bug")
old = [i["id"] for i in issues if i["age_days"] > limit]
result = close_issues(ids=old)
f"{result}: {len(old)} of {len(issues)}"
```

So 500 issues are filtered in code, and the model reads one line.

A run ends in one of three ways:

| | |
|---|---|
| `Run::Done { value, output, state }` | The value of the last line, and what the code printed |
| `Run::Failed { error, output, state }` | A Python error, in words that the model can use to correct its code |
| `Run::Waiting { call, state }` | The code called a declared tool. `call` has its name and input |

`Err` means that the sandbox itself failed, for example because of a limit.

### Tools that are answered later

`Run::Waiting` is for answers that take longer than a request: a person has to approve, or a long job has to finish. The app
saves `state` and does what it wants with `call`. Later the same program goes on:

```rust
let run = ctx.sandbox().tool(search_issues, search).resume(state, &answer).await?;
```

In a workflow, the run is a step, waiting for an event costs nothing, and the tool is another step. The request can't
change in between, so a person approves exactly what is then done.

### Several runs after each other

`state` also carries variables. The next piece of code can use what the last one has calculated:
`ctx.sandbox().state(state).python(&next)`. Where the state is kept is the app's decision: in a table, a bucket or a
workflow.

## What Python offers

Monty has a subset of Python: functions, classes, comprehensions, f-strings, `async`, and part of the standard library. Its
[documentation](https://pydantic.dev/docs/monty/limitations/) lists what is missing. **There are no packages,** so no pandas and no NumPy.

`ctx.sandbox().describe()` returns a text for the model: the tools as Python signatures, the limits, and what isn't
there. If the code uses something that is missing, the model gets an error and can write it differently.

**Not planned here:** installing packages, starting other programs, and files. Heavy work belongs in a tool of the
app, and drawing a chart too: the code returns the numbers.

## Security

Monty has no way to open a file or a connection. Only the functions that the app passes in lead outside. **But the interpreter
is the only wall:** there is no container around it. A fault in it could give the code what the app's process has.

| Layer | |
|---|---|
| The interpreter | No access to the system, no native libraries |
| A process of its own | On AWS, Azure, Google Cloud, servers and Kubernetes. The app starts its own program again as a worker, without its environment variables |
| WebAssembly | On Cloudflare, where there are no processes. A fault can't leave the app's Worker, but it can reach the app's memory |

The process is mainly against crashes: a stack overflow ends the worker, and the app goes on. It doesn't replace a container,
as it runs as the same user and could still ask the cloud for the app's credentials.

An app that needs more can put the sandbox into a second Rondine app without permissions, private and with a table of its own at
most. The first one calls it, and `Run::Waiting` brings every tool call back.

### Rules

- **What the code asks for is untrusted.** Rondine checks a tool's input against its schema before the app sees it.
- **The output is untrusted too.** It can contain a script or instructions for the model.
- **A tool is a way out.** A model that read a malicious text can write code that puts private data into a harmless search. An
  app shouldn't combine private data with tools that reach strangers.
- **A state must not come from outside.** Monty trusts it when it loads it. Rondine signs every state with a key of the app and
  refuses a changed one. It also binds the state to the app and the environment.
- **A state contains data** that the code has seen. `Encrypted<String>` or a private bucket is the right place for it.

## Limits

| | First value | |
|---|---|---|
| Computing time | 5 s | Not while a tool works |
| Memory | 32 MB | Cloudflare has 128 MB for everything |
| Tool calls | 100 per run | |
| Output | 100 KB, with the middle left out | It usually goes to a model |
| State | 5 MB | A document has room for about 350 KB; larger ones go to a bucket |

**Cloudflare is different in one point.** A Worker's [clock stands still](https://developers.cloudflare.com/workers/reference/security-model/)
while code computes, so Monty's time limit doesn't end an endless loop there. Only Cloudflare's own limit for computing time does, and
that ends the whole request. Ways out, to check:

1. Ask Monty's developers for a limit on the number of steps. That would be best on all clouds, as it doesn't depend on speed.
2. Run it in a separate Worker or Durable Object, so that only that request ends and the app gets an error.

Monty's memory limit needs its own allocator for the whole program. In a worker process that is no problem. To check for
Cloudflare.

## What was tested

A program with Monty 1.8.0-beta.4, on a Mac with an M processor, on 2026-12-31. The code called a tool that returned 500
records, filtered them, and called a second tool. There it was saved, loaded and continued.

| | Result |
|---|---|
| Native | Works, 8 ms for everything |
| WebAssembly, in Node.js | Works, 30 ms the first time, then 3 ms |
| Saved state with the 500 records | 34 KB |
| Size of the WebAssembly program | 11 MB, or 3.5 MB compressed. A Worker can have 64 MB |

**Not tested:** a real Worker or any other cloud, hostile code, and code that models really write.

**Licence:** Monty is under the MIT licence and the Python licence, which allow this use. We looked at the licences that its
dependencies declare and found none that restricts it. Their notices have to be kept.

## Risks

- **Monty is young.** The version on crates.io is a beta, and its interface may change. Rondine hides it behind its own.
- **Saved programs must survive an update.** A state has a version, and Monty reads some older ones. Rondine
  fixes the version of Monty and tests states of earlier releases. If a state is too old, the app gets a clear error.
- **It needs Rust 1.98,** and Rondine 1.94.1. Only apps with this crate would need the newer one.
- **The size** adds to the start-up time of every function that contains it. To measure.

## Build order

| Step | Done when |
|---|---|
| **0. Experiment** | It runs in a real Worker and on Lambda; an endless loop, deep recursion and a huge list end without harm; 50 programs written by a model show how often the subset is not enough |
| 1. Runs and tools | `python`, `tool`, limits and errors, with tests |
| 2. Waiting | `declare`, `resume`, signed states, an example with a workflow |
| 3. Worker process | The app survives a crash of the sandbox |
| 4. All clouds | The conformance suite, with a hostile program, passes on real accounts |

**The experiment decides.** If an endless loop can't be stopped cleanly on Cloudflare, or models fail too often with the
subset, we think again before building.

## Open questions

1. Should `Tool` move from `rondine-models` to the core, so that models, sandboxes and MCP share one type?
2. Is a worker process worth it from the beginning, or only when somebody needs it?
3. Should the state be kept by Rondine if the app doesn't want to? The first version says no.
