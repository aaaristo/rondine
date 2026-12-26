# Releasing

All crates share one version and are released together. Pushing a tag such as `v0.1.0` runs
`.github/workflows/release.yml`: it checks that the tag matches the version, runs the whole CI
(including the four conformance suites) and then publishes to crates.io.

A published version can't be deleted or replaced, only yanked.

## Every release

1. Set the new version in `Cargo.toml`: `[workspace.package]` and the `rondine*` entries of
   `[workspace.dependencies]`. `cargo set-version --workspace 0.1.0` (from `cargo-edit`) does both.
2. Run `cargo check --workspace` to update `Cargo.lock`, commit, and merge to `main`.
3. `git tag v0.1.0 && git push origin v0.1.0`

If publishing stops halfway, re-run the failed job: versions already published are skipped.

## Once, before the first automated release

crates.io allows Trusted Publishing only for crates that already exist, so the first version is
published by hand:

1. `cargo login`, then `cargo publish --workspace --dry-run --locked`, then `scripts/publish.sh`.
   crates.io accepts 5 new crates at once and then one every 10 minutes; the script waits, so
   allow about an hour.
2. On crates.io, for each crate: Settings → Trusted Publishing → add this GitHub repository, with
   workflow `release.yml` and environment `crates-io`.
3. In the GitHub repository: Settings → Environments → create `crates-io`. Adding yourself as a
   required reviewer makes every release wait for your approval.
