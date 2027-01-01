---
title: Several apps in one project
description: "Apps that start and deploy together."
---

Apps that belong together can be one project. Each is a crate of its own; the deploy crate depends on all of them and lists them:

```rust
use rondine_deploy::{aws, local, prelude::*};

fn main() {
    rondine_deploy::run(
        Project::new()
            .app(shop::app())                 // App::new("shop").calls("billing")
            .app(billing::app().private()),   // only shop can call it
        environments(),                       // accounts and regions once, for all apps
    )
}
```

`rondine start` runs all of them on ports in a row, connected to each other, and `rondine up test` deploys all of them. Called
apps go first, so there is no `.callee(..)` to write and no order to remember. Apps may call each other.

- Each app keeps its own function, tables, secrets and rights. It can't read the tables of another one, and can call only
  what it declares.
- `up` stops at the first error and says how far each app got. The next `up` goes on from there. `down` removes callers first.
- An app that is deployed already keeps all its resources when it becomes part of a project.

An app can differ from the environments. The narrowest setting wins:

```rust
.app(billing::app()
    .private()
    .set_var("CURRENCY", "EUR")
    .in_env("prod", |b| b.memory_mb(2048).on_target("aws-eu", |b| b.domain("billing.acme.com"))))
```

Variables and secrets of an environment go to the apps that declare them. Domains and `.assets(..)` belong to one app, so they are set on
the app. `.always_on(1)` on a target counts for each app. If the crate isn't named like the app, add `.package("acme-billing")`.

An app can also come from crates.io or git, as a normal dependency of the deploy crate: `cargo add gheppio` and
`.app(gheppio::app().private())`. It has to use the same version of Rondine as your project. Read whether it checks who calls it:
with `.private()` only your other apps can.

An app that you publish for other projects can bring defaults for single clouds, so that nobody else has to know their limits:

```rust
use rondine::app::Cloud;

App::new("search").var_or("GROUP_MB", "300").var_on(Cloud::Cloudflare, "GROUP_MB", "32")
```

What an environment, a target or `.set_var(..)` says wins. Local targets and tests use `var_or`. `rondine describe` shows the value on each
target and where it comes from. In your own project, set such differences in the deploy crate: `cloudflare::target(..).var("GROUP_MB", "32")`.

If shop calls billing [on behalf of a user](/build/calling-apps/#on-behalf-of-a-user), each app needs its own audience: `shop::app().sign_in(oidc(..).audience("shop-api").exchange(..))`
and `billing::app().private().sign_in(oidc(..).audience("billing-api"))`. Use `.in_env(..)` to leave out `dev`, which has test users.

**On Google Cloud** each new app of a project with several gets a Firestore database of its own. Only the database `(default)` has a
free quota; an app with `.shared_database()` stays there. Apps that share it can read each other's tables.

[`examples/shop-deploy`](https://github.com/aaaristo/rondine/blob/main/examples/shop-deploy/src/main.rs) has two apps and a test that
goes through both. The details are in
[`several-apps.md`](https://github.com/aaaristo/rondine/blob/main/docs/design/several-apps.md).
