# Changelog

All notable changes to this project are documented in this file. All crates share one version.

## [Unreleased]

## [0.0.2](https://github.com/aaaristo/rondine/compare/v0.0.1...v0.0.2) - 2026-12-27

### Added

- *(cli)* build once and deploy saved releases ([#3](https://github.com/aaaristo/rondine/pull/3))

### Fixed

- deploy to real AWS accounts, including with aws login ([#2](https://github.com/aaaristo/rondine/pull/2))

### Other

- explain portable limits with a diagram

## [0.0.1] - 2026-12-27

First release: the core API, the local runtime, the `rondine` command, and adapters for AWS, Azure,
Google Cloud and Cloudflare that pass the conformance suite on emulators.
