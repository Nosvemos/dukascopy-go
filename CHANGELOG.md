# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
uses [Semantic Versioning](https://semver.org/).

Release notes for v0.3.0 and earlier are on the
[GitHub Releases page](https://github.com/Nosvemos/dukascopy-go/releases).

## [Unreleased]

### Added

- Package documentation for `pkg/dukascopy`, `pkg/csvout`, `pkg/features`,
  `pkg/streaming` and `pkg/cloud`, and runnable examples that appear on
  pkg.go.dev.
- `FORCE_COLOR` environment variable to keep colored output when stdout is not
  a terminal.
- `Dockerfile` for running the CLI in a container.
- Release builds publish a multi-arch Docker image (linux/amd64, linux/arm64)
  to `ghcr.io/nosvemos/dukascopy-go`.
- Contributing guide, code of conduct, issue forms and pull request template.
- Python SDK wheels for Linux (x86_64, aarch64), macOS (arm64, x86_64) and
  Windows (AMD64) are built and tested in CI, and published to PyPI on
  release tags.
- CI writes a per-package coverage table to the run summary, and the README
  shows a coverage badge generated from `main`.

### Changed

- **Relicensed under the MIT License**, so the tool can now be used in any
  project, commercial ones included. Market data downloaded from Dukascopy
  remains subject to Dukascopy's own terms. Releases up to and including
  v0.3.0 were published under the previous, more restrictive license; MIT
  applies from the next release on.
- Colored output is now used only when stdout is a terminal, so redirected or
  piped output (`dukascopy-go stats ... > report.txt`) no longer contains ANSI
  escape codes. `NO_COLOR` still disables color everywhere.
- HTTP errors no longer dump the raw HTML error page of a CDN into the
  message: the page is reduced to a short line of text, and a 403 response
  comes with a hint (VPN or blocked network, `--parallelism`, `--rate-limit`,
  `--proxy-file`).
- `dukascopy-go --help` lists commands in aligned columns, mentions every
  supported database for `db-load` and points to per-command help.
- Test files are named after what they test, and tests check (or explicitly
  discard) `Close` errors.
- README: accurate coverage figures, navigation links, Docker and
  configuration-file sections, and a corrected Python async example.

[Unreleased]: https://github.com/Nosvemos/dukascopy-go/compare/v0.3.0...HEAD
