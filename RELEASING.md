# Releasing

All crates share one version and are released together. Commit messages decide the next version.

## Commit messages

They follow [Conventional Commits](https://www.conventionalcommits.org): `fix(aws): retry throttled
writes`. Pull requests are squash-merged, so the pull request title is what counts; CI checks it.

| Message | From 0.0.x | From 0.y.z | From 1.y.z |
|---|---|---|---|
| `fix: ...` | 0.0.(x+1) | 0.y.(z+1) | 1.y.(z+1) |
| `feat: ...` | 0.0.(x+1) | 0.y.(z+1) | 1.(y+1).0 |
| `feat!: ...`, or `BREAKING CHANGE:` in the body | 0.0.(x+1) | 0.(y+1).0 | 2.0.0 |

Other types: `perf`, `refactor`, `docs`, `test`, `build`, `ci`, `chore`, `revert`.

## A release

1. A push to `main` updates a pull request named `chore: release v...`, with the new version and the
   changelog, if there is something to release: a `feat`, `fix`, `perf`, `revert` or breaking change.
   Edit the changelog there if you like.
2. Merge it when you want to release. `.github/workflows/release.yml` sees a version without a tag and
   runs the whole CI, including the four conformance suites, and builds the `rondine` command for macOS, Linux and Windows
   (`binaries.yml`).
3. Approve the `crates-io` deployment when GitHub asks. The crates are published, then the tag and the
   GitHub release are created, with the programs, their checksums and `scripts/install.sh`.

An older run that still waits for approval holds up the next one. `gh run list --status waiting` shows it; cancel it.

If publishing stops halfway, re-run the failed job: versions already published are skipped. A published
version can't be deleted or replaced, only yanked.

CI also runs after the merge, before anything is published.

## The release app

GitHub waits for an approval before it runs CI on a pull request opened with a workflow's own token. A
GitHub App avoids that for the release pull request. Without it, releases work the same, but CI on
that pull request has to be approved each time.

1. Create a GitHub App (Settings → Developer settings → GitHub Apps) without a webhook, with the
   repository permissions Contents and Pull requests set to read and write. Install it on this
   repository only.
2. Under the repository's Settings → Secrets and variables → Actions, add the variable
   `RELEASE_APP_CLIENT_ID` with the app's client ID, and the secret `RELEASE_APP_PRIVATE_KEY` with a
   private key generated for the app.

To choose the version yourself, change it in the release pull request: `[workspace.package]` and the
`rondine*` entries of `[workspace.dependencies]` in `Cargo.toml`, then `cargo check` for `Cargo.lock`.

## Adding a crate

crates.io allows Trusted Publishing only for crates that already exist, so a new crate's first version
is published by hand: add it to `CRATES` in `scripts/publish.sh` and to `release-plz.toml`, then run
`cargo login` and `scripts/publish.sh`. On crates.io, open the crate's Settings → Trusted Publishing and
add owner `aaaristo`, repository `rondine`, workflow `release.yml`, environment `crates-io`.
