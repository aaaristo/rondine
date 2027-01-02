---
title: Apps built on Rondine
description: "Ready-made apps for your project: search, PDFs and a web browser."
---

These are Rondine apps that each do one job. You add one to your project like an app of your own. It then runs in your own
account on the same cloud as your apps, and only they can call it.

| App | What it does | Built with |
|---|---|---|
| [Gheppio](https://github.com/aaaristo/gheppio) | Search by words and by meaning | [Tantivy](https://github.com/quickwit-oss/tantivy) |
| [Calamo](https://github.com/aaaristo/calamo) | PDF documents from templates and JSON, without a browser | [Typst](https://github.com/typst/typst) |
| [Picchio](https://github.com/aaaristo/picchio) | A web browser as a service: it opens pages and follows steps, and returns text, data, screenshots and PDFs | Chrome in a [long job](/build/long-jobs/) |

All three cost next to nothing in compute while nobody uses them. They are early: each README says what works, and on which clouds
it was tested.

## Add one to your project

An app from crates.io or git is a normal dependency of the deploy crate, next to your own apps:

```sh
cargo add gheppio -p deploy
```

```rust
Project::new()
    .app(shop::app())                  // App::new("shop").calls("gheppio")
    .app(gheppio::app().private())
```

`rondine start` runs it on your computer with your apps, and `rondine up` deploys it with them. Your app calls it like any
other app:

```rust
ctx.app("gheppio").post("/indexes/products/search").json(&query).await?;
```

- It has to use the same version of Rondine as your project.
- With `.private()` only the apps of your project that declare `.calls(..)` can reach it.
- A called app doesn't see which of your apps calls it, so all callers share its data.

[Several apps in one project](/build/several-apps/) has the details, and [Calling another app](/build/calling-apps/) shows the calls.

## Write one

An app for other projects is an ordinary Rondine app in a published crate, with a function that returns its `App`. Keep its
program the same for everyone: what differs between projects comes through variables, secrets or its own API. It can bring
[defaults for single clouds](/build/several-apps/), so that nobody who adds it has to know their limits.
