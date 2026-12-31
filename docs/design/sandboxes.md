# Design: sandboxes

**Status:** built, not released, 2026-12-31. The crate runs code and tools, and was tested on all four clouds, see
[What was tested](#what-was-tested).

## Summary

The crate `rondine-sandbox` runs Python code that a language model wrote. The code can calculate, filter, and call the
tools that the app hands it. It can't reach anything else: no internet, files, secrets or data of the app.

It uses [Monty](https://github.com/pydantic/monty), a Python interpreter in Rust that was made for this. Monty is part of
the app's program, so there is no service to set up, nothing to pay while idle, and the same behaviour on every
cloud, on a laptop, and later on [servers and Kubernetes](server-and-kubernetes.md).

**Rondine gives the building blocks, the app builds the agent.** Which tools a run gets, who has to approve what, and what
happens next is up to the app.

## What it looks like

```rust
let run = ctx
    .sandbox()
    .input("limit", 90)
    .tool(search_issues, |q: Search| github.search(q))   // the app runs it, with its own key
    .python(&code)
    .await?;
```

The model wrote:

```python
issues = search_issues(query="is:open label:bug")
[i["id"] for i in issues if i["age_days"] > limit]
```

So 500 issues are filtered in code, and the model reads one line.

A run ends in one of two ways:

| | |
|---|---|
| `Run::Done { value, output }` | The value of the last line, and what the code printed |
| `Run::Failed { error, output }` | A Python error, in words that the model can use to correct its code |

`Err` means that the sandbox or its settings failed, not the code.

### When a person has to approve

The code gets only tools that read, and returns what should happen, such as the IDs of the issues to close. The app shows that to a
person, waits in a workflow, and then does it itself. So the person sees everything before anything happens. If the model
wants to go on, it writes the next piece of code, and the app passes the result in as an input. `tests/approval.rs` in the
crate is an example.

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

**The process is needed** for two reasons that the experiment showed:

- Monty counts the memory of the whole process. Next to other requests, a program would be charged for theirs.
- A calculation that Monty can't interrupt ends when the app ends the process.

On Cloudflare a program runs without a break between two tool calls, so there the use can be measured for each stretch.

The process is also against crashes: a stack overflow ends the worker, and the app goes on. It doesn't replace a container,
as it runs as the same user and could still ask the cloud for the app's credentials.

An app that needs more can put the sandbox into a second, private Rondine app without tables. The first one calls it with the
code and the data.

### Rules

- **What the code asks for is untrusted.** A tool's input has to fit the Rust type of the tool, and the app checks what it allows.
- **The output is untrusted too.** It can contain a script or instructions for the model.
- **A tool is a way out.** A model that read a malicious text can write code that puts private data into a harmless search. An
  app shouldn't combine private data with tools that reach strangers.

## Limits

| | First value | |
|---|---|---|
| Computing time | 5 s | Not while a tool works |
| Memory | 32 MB | Cloudflare has 128 MB for everything |
| Tool calls | 100 per run | |
| Output | 100 KB, with the middle left out | It usually goes to a model |
| Printing | 10 times the output, at least 1 MB | Then the program ends |
| Nested values | 100 levels, in and out | The same on all clouds |

**Cloudflare is different in one point.** A Worker's [clock stands still](https://developers.cloudflare.com/workers/reference/security-model/)
while code computes, so a time limit alone doesn't end an endless loop there. **The way out is to count steps:** in WebAssembly,
Monty asks JavaScript for the time at every check, and during a run Rondine answers with a counter. 200,000 checks count as one
second. Then the program ends with a normal error. With a limit of 1 s, this took up to 5 s on a real Worker, depending on the code.

**Neither clock nor counter can stop** one calculation with enormous numbers, because Monty doesn't interrupt a single operation.

- **Outside Cloudflare,** the app ends the process 2 s after the time limit.
- **On Cloudflare,** the first version ran until Cloudflare ended the request after about 34 s, and some other requests in the same
  Worker failed with it. Now Rondine's allocator recognises large numbers, and each one has a price in steps. When the steps are used
  up, the memory counts as full, which Monty checks before every large calculation. The longest one now takes 4 s.

The price has a side effect on Cloudflare: sorting with a `key` fails somewhere between 100,000 and 300,000 values. A limit on the
size of numbers in Monty would be better; to ask its developers.

**Memory** needs an allocator that counts, because Monty reads its use from there. A small one of our own is enough, on all
targets. As a program has only one allocator, `rondine-sandbox` or the deployed program has to set it.

**Nested calls** need room on the stack. 1,000 levels work with 2 MB, 200 levels also with 1 MB and in a Worker.

## What was tested

A program with Monty 1.8.0-beta.4, on a Mac with an M processor, on 2026-12-31. The code called a tool that returned 500
records, filtered them, and called a second tool. There it was saved, loaded and continued.

| | Result |
|---|---|
| Native | Works, 8 ms for everything |
| WebAssembly, in Node.js | Works, 30 ms the first time, then 3 ms |
| Saved state with the 500 records | 34 KB |
| Size of the WebAssembly program | 11 to 14 MB, or 3.5 to 4.5 MB compressed. A Worker can have 64 MB |

### Hostile programs

Endless loops, growing lists, huge numbers, deep recursion, deeply nested data and source code, slow regular expressions, floods
of output and tool calls, and attempts to reach files, the internet and environment variables. Limits: 1 s, 32 MB, 100 tool calls.

| | Result |
|---|---|
| Native, 59 programs | No crash with 2 MB of stack or more. Loops ended after about 1 s, growing memory within 50 ms |
| Cloudflare's runtime on a laptop, 64 programs | No crash. The step counter ended every loop. Four calculations with enormous numbers were left out, see [Limits](#limits) |
| Reaching out | Every attempt got a Python error |

Without settings of its own, `time.sleep` crashes the WebAssembly version. The time, the time zone, sleeping and the start value for random numbers must
therefore come from Rondine.

### Programs that a model wrote

A model wrote 50 programs for typical requests, such as grouping orders, parsing a log or comparing two texts. It knew the tools, but
not that the interpreter is Monty. The results were compared with Python 3.14.

| | |
|---|---|
| Same result at the first attempt | 45 of 50 |
| Same result after the model saw the error once | 49 of 50 |

All failures were missing parts: `enum`, `abc`, `contextlib`, `string.Template`, `dataclasses.asdict` and own exception classes. Of the
five larger programs with classes, four failed at first. `describe()` should name what is missing.

A single model wrote the programs.

### On real accounts

A small app with the crate ran 68 hostile programs on every cloud, with a limit of 1 s for most. The copies had 512 MB on Lambda and Cloud Run.

| | Cloudflare | Lambda, Cloud Run, Azure Functions |
|---|---|---|
| Hostile programs | All end with a Python error or a result | The same |
| One enormous calculation | Ends within 4 s, by the price for large numbers | Ends after 3 s, by ending the process |
| Reaching out | Every attempt got a Python error | The same |
| The app | Goes on, and other requests are answered meanwhile | The same |

The first attempts showed three faults, which are corrected: endless printing and enormous calculations on Cloudflare, and results with
more than 128 levels in the process. Some requests got no answer because of the connection: on Google Cloud and Azure they never reached the app, and on
Lambda the app had answered. On Azure, a copy that was started before the first deployment had finished had no code, and most likely gave the one 503.

| Cost of having the sandbox in the app, on Lambda | Without | With |
|---|---|---|
| Start of a new copy, median of 8 | 127 ms | 147 ms |
| Package | 9.1 MB | 15.7 MB |
| Memory | 32 to 34 MB | 36 to 38 MB |

The start was measured only on Lambda.

**Licence:** Monty is under the MIT licence and the Python licence, which allow this use. We looked at the licences that its
dependencies declare and found none that restricts it. Their notices have to be kept.

## Risks

- **Monty is young.** The version on crates.io is a beta, and its interface may change. Rondine hides it behind its own.
- **It needs Rust 1.98,** and Rondine 1.94.1. Only apps with this crate would need the newer one.
- **The size** adds about 20 ms to the start of every new copy of a function that contains it, measured on Lambda.

## Left out: freezing a program

Monty can save a program in the middle and go on days later, with all its variables. The experiment showed that it works. The first
version leaves it out, because [an approval](#when-a-person-has-to-approve) doesn't need it, and it has a price: saved programs
would have to survive every update of a young interpreter, Rondine would have to sign them, as Monty trusts what it loads, and they
can contain private data.

It would let one program stop at several approvals, without new code from the model. It can be added later without a change
for existing apps.
