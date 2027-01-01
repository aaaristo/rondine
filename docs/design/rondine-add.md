# Design: `rondine add`

**Status:** proposal of 2027-01-01, nothing is built. It builds on [several apps in one project](several-apps.md), which has to be
merged first. "To decide" marks what is open.

## Summary

```text
$ rondine add gheppio

gheppio 0.0.6   search by words and by meaning
  from          crates.io, github.com/aaaristo/gheppio
  runs on       local, AWS, Cloudflare
  may access    only its own tables, files and queues
  settings      GHEPPIO_GROUP_MB (300 on AWS, 32 on Cloudflare), GHEPPIO_FAN_OUT (32)

Add it? [Y/n]
```

A service is a Rondine app that somebody else wrote, and that runs in your project's environments like your own apps: same
accounts, regions and targets, its own function, tables and rights. Your app calls it over HTTP:

```rust
App::new("shop").calls("gheppio")                                   // you write this line: it gives a right
ctx.app("gheppio").post("/indexes/products/search").json(&q).await?;
```

- **A developer doesn't have to know how the service is built or deployed.** `start`, `preview`, `up`, `down`, `status` and
  `logs` treat it as one more app of the project.
- **A service is always private.** The cloud checks which app is calling, as for every private app. A service doesn't have a
  password of its own for callers.
- **How a service is built and published is up to its author.** Rondine only says what it expects to find.

## What `add` writes

One line in the project's `Cargo.toml`:

```toml
[workspace.metadata.rondine.services]
gheppio = "0.0.6"
```

A tool can change a settings file safely, but not Rust code. The several-apps design sketches
`Project::new().service("billing", "1.4.0")` in the deploy crate instead. **To decide:** which of the two. Settings that
differ from the defaults need a place too, for each environment:

```toml
gheppio = { version = "0.0.6", vars = { GHEPPIO_FAN_OUT = "16" } }
```

`rondine update gheppio` changes the version, and `preview` shows what that means. `rondine remove gheppio` removes the line.
The data stays in the cloud until `down` is told to delete it.

## What a service has to be

| | Required |
|---|---|
| A crate with a function that returns its `App` | Yes |
| A description, in the crate's `Cargo.toml` | Yes |
| Ready-made builds | No |

```toml
[package.metadata.rondine.service]
app = "gheppio::app"                 # the function
about = "search by words and by meaning"
targets = ["local", "aws", "cloudflare"]

[package.metadata.rondine.service.vars]
GHEPPIO_GROUP_MB = { default = "300", cloudflare = "32", about = "size of a group of documents" }
GHEPPIO_FAN_OUT = { default = "32" }
```

The rest is already in the app's manifest: tables, buckets, queues, jobs, secrets, calls and the Rondine version.

- **`targets`** are the ones the author tested. `add` refuses when an environment of the project uses another one, and says which.
- **Variables can have another default per target,** because limits differ. Gheppio uses groups of 300 MB on AWS and 32 MB on
  Cloudflare today.
- **Secrets** of a service are listed by `add`, and `up` refuses while one is missing, as for an app.

## Three existing projects

Each asks for something different.

| Project | What it needs |
|---|---|
| [Gheppio](https://github.com/aaaristo/gheppio): a crate with `app()`, two variables, a model file | Only the description. This is the first version |
| [Calamo](https://github.com/aaaristo/calamo): today `calamo::service("pdf", &TEMPLATES)` compiles your templates in, so its program differs for every project | An API in Calamo to create, read, replace and delete templates while it runs. Then it is a plain service too. That work belongs to Calamo, not to `add` |
| A service with a long job and its own image, such as one that runs a browser | `add` has to build or fetch the job's image for each target |

**A service's program has to be the same for everyone.** What differs between projects arrives through variables, secrets or the
service's own API. A library that needs files of your project at build time stays a library: `cargo add`, and an app of your own.

## Where the program comes from

1. **First version: compiled from crates.io.** `add` downloads the crate, and `start` and `up` build it with a small generated
   deploy crate, in a folder of its own under `target/`. It is slow the first time and needs Docker for most clouds, like any app.
2. **Later: a git address or a folder,** for private services.
3. **Last, optional: ready-made builds.** A release per version and target, with checksums and a signature, at a place that the
   description names. Nothing is compiled then. `up --artifact` already deploys a release that was built elsewhere.

Apps never share a process or a library, so a service can use another version of Rondine than the project. What has to match is
the deploy protocol between the `rondine` command and the service's deploy crate.

**To decide:** which older versions the command supports. Proposal for now: only services on the same minor version as the
command; `add` says when a service is too old. The three projects above use 0.0.9, 0.0.12 and 0.0.15 today.

## Who may use what

- The cloud checks the calling app. A handler of the service can take the checked name of the caller, so a service can keep
  the data of each calling app apart: an index name, or stored logins, per app.
- A service can act for a signed-in user with [`on_behalf_of`](sign-in.md).
- **To decide:** whether `add` should show the rights a service asks for beyond its own resources, such as outbound calls or
  extensions, and require a yes for each.

## Updates

A service has to be able to read the data that its older versions wrote. Rondine doesn't run migrations. `update` to a version
whose description says `reads_from = "0.1"` or newer is allowed; anything else is refused with the reason.

## Out of scope

- A registry or a list of services to search. `add` takes a crate name, later an address.
- Services that run somewhere else than in the project's own accounts.
- Sharing one deployed service between several projects. Today an app of another project is found by name with `callee(..)`.

## Build order

1. The description, and `add`, `update` and `remove` for a plain service from crates.io, with `start` and the local tests.
2. `preview`, `up` and `down` on every target, with variables per target.
3. Gheppio gets its description and is the first service. An example project uses it.
4. Calamo as a service, once it has its API for templates.
5. Jobs with their own image.
6. Ready-made builds.

## Tests

- A project with one app and one service from a local folder that stands in for crates.io: `start`, a call through both, `test`.
- `add` refuses a target that the service doesn't support, and a Rondine version that is too old.
- A variable with another default per target arrives in the right environment.
- `remove` keeps the data, and `down` deletes it.
- An existing project without services shows no changes in `preview`.
