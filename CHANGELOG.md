# Changelog

All notable changes to this project are documented in this file. All crates share one version.

## [Unreleased]

## [0.0.5](https://github.com/aaaristo/rondine/compare/v0.0.4...v0.0.5) - 2026-12-29

### Added

- durable workflows, and Cloudflare deployments with a Wrangler login ([#8](https://github.com/aaaristo/rondine/pull/8))
- rondine logs and metrics, and OpenTelemetry export ([#7](https://github.com/aaaristo/rondine/pull/7))
- protect production data, CORS, static files, extensions and calls between apps ([#6](https://github.com/aaaristo/rondine/pull/6))
- *(cli)* build once and deploy saved releases ([#3](https://github.com/aaaristo/rondine/pull/3))

### Fixed

- deploy to real AWS accounts, including with aws login ([#2](https://github.com/aaaristo/rondine/pull/2))

### Other

- add static files and prebuilt downloads to the roadmap
- Google Cloud works on a real account
- Azure works on a real account
- Cloudflare works on a real account
- explain portable limits with a diagram
- Install from crates.io; absolute links in the README
- one Rust backend for AWS, Azure, Google Cloud, Cloudflare and local

## [0.0.4](https://github.com/aaaristo/rondine/compare/v0.0.3...v0.0.4) - 2026-12-28

### Added

- protect production data, CORS, static files, extensions and calls between apps ([#6](https://github.com/aaaristo/rondine/pull/6))

### Other

- add static files and prebuilt downloads to the roadmap

## [0.0.3](https://github.com/aaaristo/rondine/compare/v0.0.2...v0.0.3) - 2026-12-28

### Added

- *(cli)* add a guide for coding agents to new apps

### Fixed

- *(azure)* deploy to a new subscription and over an unsteady connection
- *(azure)* deliver table changes and queue messages
- *(gcp)* deploy to a real project, and keep other apps' indexes on down
- *(gcp)* accept change events from Eventarc
- *(cloudflare)* say when R2 is not enabled

### Other

- Google Cloud works on a real account
- Azure works on a real account
- Cloudflare works on a real account
- add keywords and categories for crates.io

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
