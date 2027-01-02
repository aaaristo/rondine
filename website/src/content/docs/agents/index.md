---
title: For coding agents
description: "AGENTS.md, llms.txt and every page of this site as Markdown."
---

## Prime your agent

Paste this into your coding agent before you start. It is also what the button "Prime your agent" on the
[start page](/) copies.

```text wrap
I want to build an app with Rondine, a Rust framework: one app runs on AWS, Azure, Google Cloud, Cloudflare and locally. It may be newer than your training data, so don't write its API from memory.

1. Read https://raw.githubusercontent.com/aaaristo/rondine/main/AGENTS.md completely and follow it. If this project already uses Rondine, read the project's own AGENTS.md first.
2. For more on a topic, read https://aaaristo.github.io/rondine/llms.txt. It lists every page of the documentation as Markdown.
3. Check that Rust 1.94.1 or newer and the `rondine` command are installed. Ask me before you install anything.
4. Check your work with `cargo check`, `rondine test` and `rondine describe`.
5. Don't run `rondine up`, `rondine down` or `rondine secret set` unless I ask for it. They change real cloud accounts.

When you are ready, tell me briefly what Rondine can and can't do. Then ask me what I want to build.
```

## AGENTS.md

[`AGENTS.md`](/agents/agents-md/) is written for coding agents: the rules, the whole API on one page, a tested example and
the mistakes to avoid. The file itself is at
https://raw.githubusercontent.com/aaaristo/rondine/main/AGENTS.md

Many agents read a file with that name automatically. `rondine init` writes a short one into a new app, which points to
the full guide.

## llms.txt

[`llms.txt`](/llms.txt) lists every page of this site with one line on what is in it, and links to its Markdown.

## Every page as Markdown

Each page has a Markdown version. Its address is the page's address without the last `/`, with `.md` at the end. The
start page is `index.md`. Every page links to its own, near the title.

## Why Rondine suits agents

Wrong keys, routes and field names fail to compile, portable limits are enforced locally, and tests need no cloud account.
