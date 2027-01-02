---
title: Commands
description: "Every rondine command and its flags."
---

All commands are run in the project's folder. `rondine --help` and `rondine <command> --help` show the same from your
installed version.

## For every command

| Flag | Meaning |
|---|---|
| `--deploy <crate>` | The deploy crate to use, when the workspace has more than one |
| `--app <name>` | Only this app, in a [project with several](/build/several-apps/). Not for `init`, `test` and `jobs image` |

`[env]` is optional: without it, the default environment is used. `<env>` is required.

## Develop

| Command | What it does |
|---|---|
| `rondine init <dir> [--name <name>] [--rondine-path <dir>] [--rondine-git <url>]` | Creates an app crate and a deploy crate |
| `rondine start [--env <env>] [--regions <n>] [--port <port>] [--chaos] [--no-watch] [--fresh] [--payloads]` | Runs locally and rebuilds when files change |
| `rondine test [args for cargo test]` | Runs the workspace tests (`cargo test --workspace`) |
| `rondine describe [--json]` | Shows resources, environments and problems |

- `--regions` runs several local regions that replicate with each other.
- `--chaos` adds duplicate and delayed deliveries, and replication lag.
- `--no-watch` doesn't watch files; use it in scripts.
- `--fresh` deletes local data before starting.
- `--payloads` logs everything that goes in and out, with its contents; secrets are hidden.
- `describe` exits non-zero if there are problems. `describe --json` doesn't: check that its `errors` array is empty.

## Deploy

| Command | What it does |
|---|---|
| `rondine login [env] [--target <t>]` | Signs in to every account the environment uses and checks them |
| `rondine build [env]` | Builds a release to deploy later; touches no cloud |
| `rondine preview [env] [--target <t>] [--artifact <id>]` | Builds and shows what would change; changes nothing |
| `rondine up [env] [--target <t>] [--yes] [--artifact <id>]` | Shows the changes, asks, then applies them |
| `rondine status [env] [--target <t>]` | Shows what is deployed |
| `rondine down <env> [--target <t>] [--delete-data] [--yes]` | Removes the deployment; data is kept unless `--delete-data` |
| `rondine secret set <env> <NAME> [--target <t>]` | Stores a secret value, read from stdin |
| `rondine secret list <env> [--target <t>]` | Shows which declared secrets have a value |

`--artifact` takes a saved release: its id, a unique prefix of it, or a folder.

## Observe

| Command | What it does |
|---|---|
| `rondine logs [env] [--target <t>] [--since 1h] [--level <l>] [--trace <id>] [--run <id>] [--follow]` | Shows the log lines of every target, in order of time |
| `rondine metrics [env] [--target <t>] [--since 1h]` | Shows runs, failures, durations and queues, as each cloud measures them |

`--since` takes values such as `90s`, `15m`, `2h` or `3d`. `--level` is `debug`, `info`, `warn` or `error`. `--follow` (or
`-f`) keeps showing new lines until Ctrl+C.

## Data

| Command | What it does |
|---|---|
| `rondine restore <env> --to "<UTC time>" [--target <t>] [--yes]` | Restores the tables, as they were then, into a new copy |
| `rondine repoint <env> --data <copy> [--target <t>] [--yes] [--artifact <id>]` | Makes the app use a restored copy; `--data original` goes back |
| `rondine rollback <env> (--to "<UTC time>" \| --undo) [--target <t>] [--yes]` | Cloudflare: takes the live tables back in place |

The time is in UTC, to the minute: `"2026-12-28 14:00"`. See [backups](/run/backups/).

## Workflows

For the runs of [durable workflows](/build/workflows/) in a deployed app.

| Command | What it does |
|---|---|
| `rondine workflows list [env] [--workflow <name>] [--state <s>] [--limit 20]` | Shows the runs, the latest first |
| `rondine workflows show <env> <workflow> <id> [--contents]` | Shows one run |
| `rondine workflows pause <env> <workflow> <id> [--reason <text>]` | Pauses a run; started steps finish first |
| `rondine workflows resume <env> <workflow> <id>` | Lets a paused run go on |
| `rondine workflows retry <env> <workflow> <id> [--from <step>]` | Lets a failed run go on |
| `rondine workflows cancel <env> <workflow> <id> [--reason <text>] [--yes]` | Cancels a run for good |

The states are `running`, `paused`, `completed`, `failed` and `cancelled`. All of them also take `--target`.

## Long jobs

For the runs of [long jobs](/build/long-jobs/).

| Command | What it does |
|---|---|
| `rondine jobs list [env] [--job <name>] [--running] [--limit 20]` | Shows what is running, then the latest |
| `rondine jobs show <env> <job> <id> [--contents]` | Shows one run: state, container and files |
| `rondine jobs again <env> <job> <id>` | Starts a run again that did not complete |
| `rondine jobs cancel <env> <job> <id> [--reason <text>] [--yes]` | Stops a run |
| `rondine jobs clean <env> <job> <id> [--yes]` | Deletes the files an ended run left in the bucket `jobs` |
| `rondine jobs image <image>` | Shows the digest of a public container image |

`--contents` shows inputs and results, which can hold personal data.
