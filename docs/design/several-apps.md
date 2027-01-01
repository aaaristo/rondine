# Design: several apps in one project

**Status:** accepted and built on 2027-01-01. "Today" means the code before it, commit `3acb586`.

## Summary

```rust
fn main() {
    rondine_deploy::run(
        Project::new()
            .app(shop::app())                // App::new("shop").calls("billing")
            .app(billing::app().private()),
        environments(),                      // accounts and regions once, for all apps
    )
}
```

- **Every app runs in every environment.** An environment is the whole solution: `rondine start` runs it on this computer,
  `rondine up test` deploys it to `test`. An app has no environments of its own, also not one that is
  [added by name and version](#later-apps-by-name-and-version) later.
- **A project is a list of apps, not a bigger app.** Each keeps its own program, function, tables, secrets and rights, with the
  names they have today. The adapters still deploy one app at a time; what is new is mostly in the CLI.
- **`run(app(), environments())` stays** and takes the same path as today, down to the files and the protocol.
- **There is still no state file.** After a failure, the cloud says what is done.

**Google Cloud needed a decision,** because apps in one of its projects can read each other's tables today. Each new app now gets a
database of its own, unless it says `.shared_database()`. See [Google Cloud](#google-cloud-a-database-for-each-app).

## Settings of one app

What is in `environments()` holds for every app. An app can differ, in three steps from wide to narrow; the narrowest wins:

```rust
.app(billing::app()
    .private()                                                  // everywhere
    .set_var("CURRENCY", "EUR")
    .in_env("prod", |b| b.memory_mb(2048)                       // in one environment
        .on_target("aws-eu", |b| b.domain("billing.acme.com"))))  // on one of its targets
```

The methods come from a trait in `rondine_deploy::prelude`, so the app crates still know nothing about where they run. The others are
`.public()`, `.max_instances(..)`, `.requests_per_instance(..)`, `.always_on(..)` (0 turns it off), `.assets(..)`, `.extension(..)`,
`.callee(..)`, `.app_registration(..)`, `.shared_database()` and `.package(..)`. It is `.set_var(..)`, because `App::var(..)` declares a variable.
A setting for a target that can't have it, or for an environment that doesn't exist, is an error.

| In `environments()` | In a project |
|---|---|
| Accounts, regions, production, backups, leader, logs, telemetry, allowed origins | The same for all apps |
| Variables, secrets, `sign_in`, `encryption_keys`, `replication` | Each app gets only what it declares or uses. It is an error if no app does |
| Memory, `max_instances`, `always_on`, extensions | For **each** app: `always_on(1)` with three apps pays for three instances |
| `.domain(..)`, `.assets(..)`, `.bind::<T>(..)` | An error with several apps: these belong to one app, so they go on the app |

`describe` also refuses two apps with the same name, and two whose resources would get the same names: app `shop` in
environment `eu-test` and app `shop-eu` in environment `test` are both `shop-eu-test-…`.

**Which crate is an app in?** The CLI compiles each app on its own, so it must know. It takes the dependency of the deploy crate
whose package has the app's name. If only one app and one package are left, they belong together. Otherwise it stops and asks for
`.package("acme-billing")`. One app per crate, as today.

## Order

The CLI sorts the apps by `.calls(..)`: called apps first, otherwise as listed in the project. For each app it does all
targets, then the next app. Calls to apps outside the project don't count; those must be deployed already, as today.

**Apps that call each other** form a group:

1. Each app of the group is deployed. A call to an app that isn't there yet is left out, with its address and its right.
2. Apps with a call left out are deployed again, now complete.

This is needed because Azure and Google Cloud store the right to call on the called app, and Cloudflare binds to its Worker, so
it has to exist. It only happens the first time. Until step 2, usually some minutes, a call that was left out fails with
a clear error.

**Updates use the same order**, so a new endpoint in billing is there before shop uses it. For some minutes the old shop
talks to the new billing: remove an endpoint only once no deployed app uses it.

## Connection

For a call to an app of the project, the CLI fills in what `callee(..)` says by hand today: the same environment, the same
target, and that target's suffix. The rights stay as they are now, per declared call: IAM on AWS and Google Cloud, a function key
or app registration on Azure, a service binding on Cloudflare.

- An explicit `.callee("billing", ..)` wins, for example to use a test system. The app then no longer counts for the order.
- `.calls("biling")`, which is neither in the project nor set with `callee(..)`, gets a note in `describe`. It isn't an error, because an
  app deployed by another project is found by name today.
- **With a CDN in front, on Azure or Google Cloud,** the called app refuses requests to the cloud's own address. Callers then
  get its domain, from the moment the app requires the secret header. Such an app is public anyway.
- **Undeclared calls** have no address and no right. An app that isn't `.private()` is still on the internet, where
  anyone can reach it, other apps included.

## Each app on its own

| Target | What separates the tables of two apps | Enough? |
|---|---|---|
| AWS | The function's role names its tables one by one | Yes |
| Azure | A resource group, Cosmos DB account and identity per app | Yes |
| Cloudflare | Bindings per Worker | Yes |
| Local | A process and a data folder per app | Yes |
| Google Cloud | A Firestore database per app, unless it says `.shared_database()` | Yes, without it |

### Google Cloud: a database for each app

Before this, all apps of a Google Cloud project shared the Firestore database `(default)`, and Firestore has no rights per
collection: every app could read every table. In a project with several apps, a new app gets a Firestore database of its own,
and its role gets [a condition for that database](https://firebase.google.com/docs/firestore/manage-databases).

Only [one database per project has the free quota](https://firebase.google.com/docs/firestore/pricing). An app can stay in
the shared one to use it:

```rust
.app(billing::app().shared_database())
```

Apps that share `(default)` can read and change each other's tables there. They can't reach the database of an app that has its own,
and that app can't reach theirs.

- **Data never moves.** An app that is already deployed stays in the database it uses, whatever the code says. The label `rondine-database` on
  its image repository is `own` or `shared`. It outlives `down`, so a later `up` finds the data again. An existing repository without the label
  means `(default)`.
- `.shared_database()` on an app that already has a database of its own is an error: its data would stay behind.
- When an existing app joins a project, `preview` shows one change: its role is limited to `(default)`.
- A Google Cloud project can have 100 databases.
- `restore` then copies only this app's tables, except for apps in the shared database.
- A project with one app, and `run(app(), ..)`, stay as they are: `(default)`, and the role without a condition.

## `rondine start`

| | One app, as today | Several apps |
|---|---|---|
| Port | 8700 | 8700, 8701, … as listed; with two regions each, 8700 and 8701, then 8702 and 8703 |
| Data | `.rondine/local/<region>` | `.rondine/local/apps/<app>/<region>` |
| Secrets | `.rondine/secrets.local.json` | `.rondine/secrets.<app>.local.json` |
| Log prefix | None, or `[local-a]` | `[shop]`, or `[shop local-a]` |

- Each app is a process of its own. Calls go to the other app's port, and with several regions to the same region.
- **Changes:** the CLI watches the deploy crate, every app and the local crates they depend on. After a change, Cargo builds what
  is affected, and only apps whose program or settings are different restart. So a change in a shared crate restarts both
  apps, and one in billing only billing.
- If a build fails, all apps keep running as they were. If one app stops by itself, the others go on.
- `--app billing` starts only billing, on its usual port.
- When the second app is added, the first one's local data and secrets stay in their old place. `start` says so once and prints
  the folder to move. It moves nothing itself.
- As today, `.private()` has no effect on this computer.

## Commands

All commands work on every app, or on one with `--app <name>`. `--target` still works, also together with `--app`.

| Command | With several apps |
|---|---|
| `preview` | One plan per app, in the order of `up`. A call to an app that this `up` creates says so, instead of "not deployed" |
| `up` | Plans everything, asks once, then applies. Apps without changes are skipped |
| `up --app shop` | Only shop. If billing isn't deployed, it stops before changing anything and names it |
| `down` | Opposite order: callers first. Checks the data lock of **every** app before it removes anything, and asks once |
| `down --app billing` | First says which deployed apps still call it |
| `build` | One release with all apps. `--artifact <id>` takes it, or one app of it with `--app` |
| `status`, `metrics`, `describe` | One section per app |
| `logs` | The lines of all apps together by time, with the app's name. `--trace` follows a call from shop into billing |
| `secret set` | Stores the value for every app that declares the secret, each in its own place, and prints which |
| `restore` | The tables of every app at the same moment. The copy has the same name everywhere, so one `repoint` uses them all |
| `repoint`, `rollback` | Every app with tables, after a question that lists them |
| `workflows`, `jobs` | `list` shows all apps. A command for one run needs `--app`, unless only one app has workflows or jobs |
| `login` | Signs in once per account |
| `test` | As today: the whole workspace |

**An app removed from the project** is no longer known to Rondine, and keeps running. Run `down --app` first, then delete the line. The same
holds for extensions today.

## When `up` fails

It stops at the first error and starts nothing else:

```
billing  aws-test  done (created)
shop     aws-test  failed: AccessDenied …
mail     aws-test  not started

`test` has the new version of `billing`, but not (all of it) of `shop` and `mail`.
Fix the problem, then continue with: rondine up test --artifact 3f9c…
```

- **Continuing needs no record.** The next `up` plans again from what is in the cloud. Finished apps have no changes and are
  skipped; the failed one goes on, because every adapter's `apply` accepts what exists.
- **In a group**, an app that still lacks a call has another configuration than wanted, so the plan shows it as a
  change.
- Nothing is rolled back. An older release can be deployed with `--artifact`, as today.
- `down` is continued the same way: run it again.

## Names

**Nothing that exists is renamed or replaced.** Resource names are `<app>-<env>-<target>…` today. The app's name is already in
them, so several apps fit without a change, and there is no project name anywhere: not in names, tags or settings.

- **One app:** the same answer from the deploy crate, the same generated wrapper crates, the same release format and the
  same local folders. A newer CLI reads the older protocol, so old deploy crates keep working.
- **From one app to several:** the first app keeps all its resources. Its next `up` can show new code, because it is compiled in
  another folder, and the role on Google Cloud described above. No table, bucket, queue, secret or address changes.
- **After an update of Rondine,** `preview` compares the hash of the compiled program, as today:
  - Only the `rondine` command is new: no changes. The app is still compiled with the version in its `Cargo.lock`, from the same
    wrapper. (The exception is a release that also changes the pinned Rust image.)
  - The app's `rondine` crates are new too: one change, "new code" on the function, because Rondine is compiled into the
    program. Tables, buckets, queues, secrets, rights and settings show no changes because of this work.

## Inside

- **Protocol:** for a project, the deploy crate answers with the next version (9, because
  [#51](https://github.com/aaaristo/rondine/pull/51) takes 8): a list of apps, each described as a single app is today. An older CLI
  refuses it instead of deploying half.
- **Order, connection and continuing are in the CLI** and work on that JSON, not on Rust types.
- **Releases:** a project's release is a folder with one ordinary release per app and an index. Its ID covers all of them.
- **Adapters** change little: Google Cloud gets the database and the condition, and the first step of a group passes a manifest without
  the missing calls.

## Later: apps by name and version

```rust
Project::new().app(shop::app()).service("billing", "1.4.0")   // not part of this work
```

Such a service runs in the environments of the project that adds it, like every other app: same accounts, regions and
targets, its own function and tables. Whoever adds it gives it variables, secrets and settings, as with `.app(..)`.

It fits because it is then only another source for a release. These rules keep the way open:

- **The CLI deploys from a release:** programs plus a manifest as JSON. It never needs the app's source or types. A service is a
  release that comes from elsewhere.
- **Every app of the list says where it comes from** (`"source": "crate"` now), so another source can be added.
- **Order and checks use the manifest's names and calls,** which are known for a service once its release is there.
- **Apps never share a process or a library,** also not in `start`. They only meet over HTTP, so each can have its own version of Rondine.
  The manifest already records it.

Still open then: where services are published, which older versions an adapter supports, and a program for `start` on each operating system.

## Tests

| What | How |
|---|---|
| Order, groups, failed and continued `up`, `down` | Unit tests with a fake cloud that can fail at any step |
| The same with real provisioning code | `crates/rondine-cli/tests/up.rs`: three apps on LocalStack, one made to fail, continued, a circle, then down |
| A single app shows no changes | `up` with the CLI of `main`, then `preview` with the new one, on LocalStack with the same release (by hand). Tests: the protocol answer and the wrapper files are the same as before, byte for byte |
| The example | `examples/shop`, `examples/billing` and `examples/shop-deploy`: a test that calls through both. `crates/rondine-cli/tests/start.rs` runs `rondine start` with two apps |
| Google Cloud's database and condition | Requests checked against a fake API. The emulator has no IAM |
| The adapters | The conformance suites |

Not testable without real accounts: that the clouds enforce the rights between two apps, groups on Azure, Google Cloud and Cloudflare, and the
time in which a new right starts to work. Nothing is deployed to a real account without asking first.
