---
title: Install
description: "What you need, and how to install the rondine command."
---

You need [Rust](https://rustup.rs) 1.94.1 or newer. The crate `rondine-sandbox` needs Rust 1.98.

## macOS and Linux

```sh
curl -fsSL https://github.com/aaaristo/rondine/releases/latest/download/install.sh | sh
```

The script downloads the `rondine` command for your system, checks its checksum, and puts it into `~/.local/bin`.

## Windows

Download it from the [newest release](https://github.com/aaaristo/rondine/releases/latest), or use
`cargo binstall rondine-cli`.

## Compile it yourself

```sh
cargo install rondine-cli --locked
```

This works on every system and takes some minutes.

## Check where a file comes from

`gh attestation verify <file> -R aaaristo/rondine` proves that the release workflow built a file.

## What else you need

For local work that is all: no cloud account and no containers. To deploy, you also need an account with a cloud and
that cloud's own tool. See [Deploy](/start/deploy/).

Next: [your first app](/start/first-app/).
