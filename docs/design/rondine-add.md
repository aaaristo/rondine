# Design: services, and `rondine add` later

**Status:** proposal of 2027-01-01. Steps 1 and 2 of the [build order](#build-order) are built:
[several apps in one project](several-apps.md), and defaults per cloud.

## Summary

A service is a Rondine app that somebody else wrote, such as [Gheppio](https://github.com/aaaristo/gheppio) for search. It runs in
your project's environments like your own apps: same accounts, regions and targets, its own function, tables and rights.

With several apps in one project, adding one takes two lines:

```sh
cargo add gheppio -p deploy
```
```rust
Project::new()
    .app(shop::app())                  // App::new("shop").calls("gheppio")
    .app(gheppio::app().private())
```

`start`, `preview`, `up`, `down`, `status` and `logs` then treat it as one more app, with its tables, queues, secrets, and
[jobs with their own image](../../README.md#long-jobs).

**Not possible yet:** this proposal first said that it needs nothing new in Rondine. That was wrong. The CLI only takes apps from crates of
the project's own workspace. With a crate from crates.io or Git, it says that it can't tell which crate the app is in. Until that is
changed (step 3), a small crate in the project has to pass the app on: `pub use gheppio::app;`.

So the first version is **a convention, a documentation page and an example,** not a command. Besides that, it needs a promise about
versions from Rondine. A command `rondine add` comes later, if people ask for it.

## What a service is

- **A published crate with a function that returns its `App`,** named like the app: crate `gheppio`, `gheppio::app()`,
  `App::new("gheppio")`. The CLI finds an app's crate by that name.
- **Its program is the same for everyone.** What differs between projects arrives through variables, secrets, or the service's
  own API. A library that needs files of your project at build time stays a library: `cargo add`, and an app of your own.
- **It is private.** The cloud checks which app is calling, as for every private app. A service has no password of its own for
  callers. A handler can take the checked name of the caller, to keep the data of each calling app apart.
- **It says which targets were tested,** in its README.
- **It can read the data that its older versions wrote.** Rondine doesn't run migrations.

How a service is built, tested and published is up to its author.

## Settings

The project sets them like those of its own apps:

```rust
.app(gheppio::app().private()
    .set_var("GHEPPIO_FAN_OUT", "16")
    .in_env("prod", |g| g.memory_mb(2048)))
```

A service should work without any setting. That needs defaults that differ per kind of target, because limits differ: Gheppio
uses groups of 300 MB on AWS and 32 MB on Cloudflare, and sets that in its own deploy crate today.

**Decided: the service declares its own defaults,** in its app, so that whoever adds it doesn't have to know them:

```rust
use rondine::app::Cloud;

App::new("gheppio").var_or("GHEPPIO_GROUP_MB", "300").var_on(Cloud::Cloudflare, "GHEPPIO_GROUP_MB", "32")
```

- It is the only place where an app crate names a cloud. That is meant for services: their author carries this knowledge, so
  that nobody else has to. An ordinary app keeps such differences in its deploy crate.
- The order, narrowest last: `var_or`, then `var_on` for the target's cloud, then what the project sets with `.set_var(..)`.
- `describe` shows where a value comes from. The local runtime uses the plain default.
- A variable can have defaults for some clouds only. Then `var_on` comes after `.var(..)`, and every other target has to set it.
- The default belongs to the program, so it is part of a release: an older release comes with its older defaults.
- A test on the local runtime doesn't see the values of the clouds. The conformance suites check them on each cloud's adapter.

## Versions

Added this way, a service is compiled in the project's build, so both must agree on one version of Rondine.

- Cargo treats every `0.0.x` as incompatible with the next. A service that asks for `0.0.12` isn't combined with a project on
  `0.0.16`; both versions are built, and their types don't fit.
- **From `0.1.0` on, Rondine follows semantic versioning with a promise:** nothing breaks inside `0.1`; a breaking change is
  `0.2`. A service says `rondine = "0.1"` and works with every later `0.1` release.
- The release tool checks it: `cargo-semver-checks` through release-plz, so that a breaking change without its mark stops the release.
- Until `0.1.0`, a service can say `rondine = ">=0.0.17, <0.1"`. It works as long as nothing it uses has changed.

Not covered: the protocol between the `rondine` command and the deploy crate. It belongs to the project, not to the service.

## The three existing projects

| Project | What it needs |
|---|---|
| [Gheppio](https://github.com/aaaristo/gheppio) | The version range, from the release that has `var_on`, and defaults per cloud in the app instead of its deploy crate |
| [Calamo](https://github.com/aaaristo/calamo) | Today `calamo::service("pdf", &TEMPLATES)` compiles your templates in. It needs an API to create, read, replace and delete templates while it runs; then it is a service |
| A service that runs a browser in a long job | Nothing from Rondine: `up` already creates a job's image. The caller's identity instead of a token of its own |

## Build order

1. Several apps in one project.
2. Defaults per cloud that an app declares.
3. The CLI takes apps from crates of crates.io and Git too. Gheppio follows the convention. An example project uses it, with a test that searches through both apps on the local runtime.
4. A page in the documentation: what a service is, how to add one, how to write one.
5. Version `0.1.0` with the compatibility check.

## Later: `rondine add`

A command is worth building when one of these is needed:

| | Why a command |
|---|---|
| Nothing to compile | Ready-made builds per version and target, with checksums and a signature. `up --artifact` already deploys a release built elsewhere |
| A service on another major version of Rondine than the project | It is then built on its own, and only meets the project over HTTP, which several apps already allow |
| A check before adding | Shows the service's targets, settings and rights, and refuses an environment it doesn't support |

It would write one line to the project's `Cargo.toml`, because a tool can change a settings file safely, but not Rust code:

```toml
[workspace.metadata.rondine.services]
gheppio = "0.3"
```

with `rondine update` and `rondine remove` next to it; `remove` keeps the data until `down` is told to delete it.

## Out of scope

- A registry or a list of services to search.
- Services that run somewhere else than in the project's own accounts.
- Sharing one deployed service between several projects. An app of another project is found by name with `callee(..)` today.
