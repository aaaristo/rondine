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

1. Every push to `main` updates a pull request named `chore: release v...`, with the new version and
   the changelog. Edit the changelog there if you like.
2. Merge it when you want to release. `.github/workflows/release.yml` sees a version without a tag and
   runs the whole CI, including the four conformance suites.
3. Approve the `crates-io` deployment when GitHub asks. The crates are published, then the tag and the
   GitHub release are created.

If publishing stops halfway, re-run the failed job: versions already published are skipped. A published
version can't be deleted or replaced, only yanked.

GitHub doesn't run CI on the release pull request itself, because a workflow opened it. CI runs after
the merge and before anything is published.

To choose the version yourself, change it in the release pull request: `[workspace.package]` and the
`rondine*` entries of `[workspace.dependencies]` in `Cargo.toml`, then `cargo check` for `Cargo.lock`.

## Adding a crate

crates.io allows Trusted Publishing only for crates that already exist, so a new crate's first version
is published by hand: add it to `CRATES` in `scripts/publish.sh` and to `release-plz.toml`, then run
`cargo login` and `scripts/publish.sh`. On crates.io, open the crate's Settings → Trusted Publishing and
add owner `aaaristo`, repository `rondine`, workflow `release.yml`, environment `crates-io`.
