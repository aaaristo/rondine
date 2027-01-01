---
title: For coding agents
description: "AGENTS.md, llms.txt and every page of this site as Markdown."
---

## AGENTS.md

[`AGENTS.md`](/agents/agents-md/) is written for coding agents: the rules, the whole API on one page, a tested example and
the mistakes to avoid. The file itself is at
https://raw.githubusercontent.com/aaaristo/rondine/main/AGENTS.md

Many agents read a file with that name automatically. `rondine init` writes a short one into a new app, which points to
the full guide. You can also paste this prompt:

> Build this app with Rondine. First read
> https://raw.githubusercontent.com/aaaristo/rondine/main/AGENTS.md and follow it. Put all app code
> in the `app` crate, add tests using `LocalRuntime`, and make `rondine test` and
> `rondine describe` pass. Don't run `rondine up` or `rondine down`.

## llms.txt

[`llms.txt`](/llms.txt) lists every page of this site with one line on what is in it, and links to its Markdown.

## Every page as Markdown

Each page has a Markdown version. Its address is the page's address without the last `/`, with `.md` at the end. The
start page is `index.md`. Every page links to its own, near the title.

## Why Rondine suits agents

Wrong keys, routes and field names fail to compile, portable limits are enforced locally, and tests need no cloud account.
