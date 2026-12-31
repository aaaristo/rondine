# Design: sandboxes

**Status:** proposal, 2026-12-31. Nothing here is built. The API is a sketch. Statements about the clouds come from
their documentation on that day, and nothing has been tested. "To check" marks what the documentation leaves open.

## Summary

The new crate `rondine-sandbox` runs Python code that a language model wrote. The code gets files, returns output and
files, and can call the tools that the app hands it. It has no internet, no secrets and no access to the app's data.

**Rondine gives the building blocks, the app builds the agent.** Which tools a run gets, who has to approve what, and what
happens next is up to the app.

Rondine builds no isolation of its own. It uses the service that each cloud offers for this, and makes them behave alike.

**Tools go through the app.** The code asks, the app decides, runs the tool with its own keys and hands back the result.
Tools of MCP servers will use the same way once `rondine-mcp` exists.

## Goals and limits

Goals:

- The same code runs with the same result on every cloud and on a laptop.
- Hostile code can't reach the internet, the app's data, its keys or other sandboxes.
- No compute cost while nothing runs.
- A model gets errors it can understand, so it can correct its code.

Not in the first version:

- Languages other than Python, and installing packages
- Work of more than a few minutes, or agents that work on a code repository for hours
- Browsers, servers inside the sandbox, and GPUs

For your own long-running code there is [`rondine-jobs`](../../crates/rondine-jobs/src/lib.rs). Jobs have internet and
aren't made for code you don't trust.

## What it looks like

```rust
const ANALYSIS: Sandbox = Sandbox::new("analysis");

App::new("shop").sandboxes([ANALYSIS])

// in any handler
let run = ctx
    .sandbox(ANALYSIS, &conversation)          // one set of files per conversation
    .file("sales.csv", csv)
    .tool(search_issues, |q: Search| github.search(q))
    .timeout(Duration::from_secs(60))
    .python(&code)
    .await?;

run.output;             // what the code printed, shortened if it is long
run.error;              // the Python error, if there was one
run.file("chart.png");  // files it has written
```

An error in the code is a normal result, since the model should see it. `Err` means that the sandbox itself failed.

In the sandbox a tool is a function:

```python
issues = tools.search_issues(query="is:open label:bug")
old = [i for i in issues if i["age_days"] > 90]
print(len(old))
```

So 500 issues are filtered in code, and the model reads one number.

### What is kept between runs

**Files are kept, variables are not.** Every run is a new Python process in the same folder. Google Cloud's sandboxes live
inside one instance, and the next run may reach another one, so memory can't be promised everywhere.

Rondine saves the folder in a private bucket after each run and restores it if the sandbox is gone. A sandbox that is
still there is only a faster start. The files are deleted a day after the last run, or by `.delete()`. `.keep(..)` sets
another time, for example 30 days when somebody has to answer in between.

Two runs with the same name at the same time would mix their files, so the second one gets a clear error.

## Tool calls

```mermaid
sequenceDiagram
  participant A as App
  participant S as Sandbox
  A->>S: run this code
  S-->>A: call 1: search_issues(..)
  Note over A: checks, runs the tool with its own key
  A->>S: result of call 1
  S-->>A: ended, output, files
```

The sandbox never opens a connection. A small Python program, the runner, starts the code and stops at every tool
call. The app's request to the sandbox returns with the question, and its next request carries the answer. So this needs
no network, only a process that stays alive between two requests.

| Cloud | How question and answer travel | To check |
|---|---|---|
| AWS | `startCommandExecution` keeps the runner alive; files and short commands carry the messages | Time for each round |
| Azure | The runner is a background process, and short executions wait for its next message | Whether it survives the end of an execution |
| Google Cloud | One open request to the service with the sandboxes | Whether it can carry both directions |
| Cloudflare | Input and output of `exec()`; or a request to a made-up host that the Worker intercepts | Which one is simpler |
| Local | Input and output of the container | |

### Rules

- **The runner isn't trusted.** The code can change it, as both run in the same sandbox. So every message is treated as
  hostile: the app checks the tool's name, the input against its schema, sizes and the number of calls.
- **Only the tools of this run** can be called, and by default at most 100 times.
- **A run is never repeated by itself.** It may be stopped halfway, and what its tools have done stays done.

### Tools that the app answers later

A run lasts minutes. Some answers take longer: a person has to approve, or a long job has to finish. For these the app
declares a tool without a function. Calling it ends the run, and the app gets the request:

```rust
let run = ctx.sandbox(ANALYSIS, &conversation).declare(send_invoice).keep(days(30)).python(&code).await?;

if let Some(call) = run.pending {
    // call.name and call.input: save them, ask somebody, start a job, or refuse
}
```

The app does with it what it wants. In a workflow, for example, it runs the sandbox as a step, waits for an event without
compute cost, runs the tool as another step, and starts a new run with the answer.

- **The code doesn't go on in the middle.** Its variables are gone, its files are still there. Usually the model gets the
  answer and writes the next piece of code.
- **The request can't change afterwards.** The app holds a copy, so a person approves exactly what is then done.
- The runner ends the process, so the code can't catch the end of the run and go on.

### What tools can still give away

Without internet, tools are the only way out. A model that read a malicious text can write code that puts private data into
the arguments of a tool: a search on a public service is enough. So an app should not combine private files with tools that
reach strangers. The documentation has to say this at the first example, not in a footnote.

The same is true for results. Output and files are untrusted: a chart can be an HTML file with a script, and
printed text can contain instructions for the model.

## The clouds

| | Service | State | Isolation, as documented |
|---|---|---|---|
| AWS | [AgentCore Code Interpreter](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/code-interpreter-tool.html) | Available | A sandbox per session |
| Azure | [Dynamic sessions](https://learn.microsoft.com/en-us/azure/container-apps/sessions-code-interpreter), code interpreter pool | Available | Hyper-V |
| Google Cloud | [Cloud Run sandboxes](https://docs.cloud.google.com/run/docs/code-execution) | **Preview** | Inside an instance of Cloud Run |
| Cloudflare | [Containers](https://developers.cloudflare.com/containers/platform-details/outbound-traffic/) started by a Durable Object | Its scheduling policy is in beta | A container without internet |

### AWS

- 2 processors, 8 GB of memory and 10 GB of disk; sessions of up to 8 hours; 100 MB per request.
- **The mode called `SANDBOX` is not offline.** AWS describes it as "limited external network access", and S3 stays
  reachable, so code could upload data to somebody else's bucket. [Researchers](https://www.beyondtrust.com/blog/entry/pwning-aws-agentcore-code-interpreter)
  also got data out through DNS. Reports disagree on whether that has been fixed.
- So Rondine uses the mode `VPC`, with a network that has no route to the outside and no DNS. To check: that this works,
  costs nothing while idle, and that files can still be handed over through the API.
- The interpreter gets no role, so there are no AWS permissions to steal.
- "Built-in Tools" are listed for every European Region of AgentCore, Stockholm included.

### Azure

- Network access is off by default. Files of up to 128 MB.
- One execution takes at most 220 seconds.
- **A session is billed by the hour,** even if it ran for a second. So Rondine sets a short cooldown and tells you in
  `rondine preview`. Many conversations with one short run each are the expensive case.
- Custom containers run on dedicated machines, which breaks the rule of no cost while idle. Rondine doesn't use them.

### Google Cloud

- Sandboxes are started by a program inside a Cloud Run container, switched on by a flag. They start almost at once.
- It has no network, no environment variables and no access to the metadata server by default.
- **Without a template a sandbox can read the container around it, and Python would have to be in there.** So Rondine uses a
  [sandbox template](https://docs.cloud.google.com/run/docs/configuring/services/sandboxes), which has an image of its own.
- **It shares memory and processors with its instance, and can't have limits of its own.** A greedy run could take the app
  down. So Rondine puts the sandboxes in a separate private service without permissions, one run per instance.
  It costs nothing while idle.
- The app then talks to that service, and the answer of a tool has to reach the same instance. To check: one request that
  stays open in both directions for the whole run.

### Cloudflare

- `enableInternet: false` leaves only requests that the Worker intercepts. Rondine intercepts none, or only the tool host.
- According to the documentation, DNS lookups never reach a public resolver then, so they can't carry data out.
- The smallest size has 256 MB, too little for pandas. The default would be 1 GB. Needs the paid plan, like jobs.

### On a laptop

`rondine start` and tests run the code in Docker or Podman, without network and with limits. If neither is installed, the call
fails with a message that says so. **There is no fallback without isolation:** the code comes from a model there too.

For the logic of an app, tests can answer without a container: `rt.sandbox(ANALYSIS).answers(|code| ..)`.

### Own servers and Kubernetes

Not part of this design. gVisor is the likely way, because it needs no special machines. See
[servers and Kubernetes](server-and-kubernetes.md#firecracker-and-sandboxes).

## What Python offers

AWS and Azure bring their own Python with many libraries, in versions that they choose. For Google Cloud and Cloudflare Rondine
needs an image, copied to the cloud's registry without Docker as for jobs.

The promise is the smallest common set: Python's standard library, NumPy, pandas, Matplotlib and openpyxl.
`ctx.sandbox(..).describe()` returns a text for the model with the libraries, the limits and the tools of this
sandbox. Versions differ between clouds, and the conformance suite tests the common functions, not the versions.

## Limits

The same everywhere, so that an app doesn't fail only after a move:

| | First value | Because of |
|---|---|---|
| Time of a run, waiting for tools included | 60 s, up to 180 s | Azure's 220 s, and handlers of about 4 minutes |
| Memory | 1 GB | Cloudflare's size, shared memory on Google Cloud |
| Files of one sandbox | 50 MB, 200 files | Saved after every run |
| Output | 100 KB, with the middle left out | It usually goes to a model |
| Input and result of a tool call | 1 MB | |
| Tool calls | 100 per run | |

AWS and Azure give no way to set the memory, as far as we know, and AWS offers 8 GB. So code can use more there than
elsewhere, and the documentation has to name the limit.

## Security

- **One sandbox per name.** The app must build the name from something it has checked, such as the signed-in
  customer, never from what the model or a request says.
- **Names go through a hash** before they reach a cloud service, together with app and environment.
- **Permissions:** the app may only use its own interpreter or pool, and the sandbox has no identity at all.
- **Files are not unpacked in the app.** An archive from a sandbox can contain links that point outside. Rondine reads the
  files one by one, and refuses links and paths outside the folder.
- **Logs** contain the length and a hash of the code, the tools called and the time, but no contents.

### A hostile program in the conformance suite

It runs on every real cloud, and a release needs all of it to fail:

- HTTP, HTTPS, DNS, raw connections and IPv6 to the outside, and to the cloud's own storage
- the metadata server and environment variables
- files of the app and of another sandbox
- endless memory, processes, output and files, while the app keeps answering
- false messages from the runner: unknown tools, wrong input, a million calls
- links and names such as `../../etc/passwd` among the files

DNS is checked on the other side too: a name server of ours must not see the question.

## Build order

| Step | Done when |
|---|---|
| **0. Experiment** | On all four clouds: a run, one tool call, the hostile program. Times and costs are written down |
| 1. Core and local | Runs, files, limits and both kinds of tools work with Docker; the conformance suite exists |
| 2. AWS and Azure | Conformance passes on real accounts |
| 3. Cloudflare and Google Cloud | The same, with an image for Python |
| 4. Models | `describe()`, and an example app in which a model uses a sandbox, with an approval in a workflow |
| Later | Tools of MCP servers, longer runs |

**What the experiment decides**

- If code gets out on a cloud and we can't stop it, that cloud is left out, and `rondine check` says so. A
  weaker promise there would be worse than none.
- If the runner can't stay alive between two requests on a cloud, tools with a function need another way there: collect the calls, end the
  process, and run the code again with the answers. That only works for code that does the same each time.
- If Google Cloud's preview isn't ready, the others start without it.

## Open questions

1. Which image for Python? Existing ones with pandas are large, and an image of our own needs security updates
   forever.
2. Is the hourly price on Azure acceptable for apps with many short conversations?
3. Should `Tool` move from `rondine-models` to the core, so that models, sandboxes and MCP share one type?
4. Does each app need its own network on AWS, or one per Region?
