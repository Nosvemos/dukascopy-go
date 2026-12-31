# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
uses [Semantic Versioning](https://semver.org/).

Release notes for v0.3.0 and earlier are on the
[GitHub Releases page](https://github.com/Nosvemos/dukascopy-go/releases).

## [Unreleased]

### Changed

- SMA, EMA, RSI, ATR, MACD, Bollinger Bands, VWAP and OBV are computed with
  TA-Lib (`ta-lib.github.io/go`).
- RSI is 50 as long as no close has changed since the first bar; it was 100,
  which could trigger an overbought alert in `watch`.
- `watch` treats an RSI within 0.000001 of the target as equal to it, so
  rounding no longer decides an exact threshold.
- Periods are limited to 10,000 for Bollinger Bands and to 100,000 for SMA,
  EMA, RSI, ATR and each MACD period, in `--features` and in the `rsi:N`
  condition of `watch`.

### Fixed

- The progress screen showed the total size written as the download speed
  (`speed 67.0 MB/s` after writing 67 MB in 21 s); it now shows the rate.

## [0.4.0] - 2026-12-20

dukascopy-go is now MIT licensed. This release also adds a Docker image on
ghcr.io, prebuilt Python SDK wheels, documentation on pkg.go.dev and a round
of CLI fixes.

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
- Built with Go 1.26.12. Dependencies updated: parquet-go 0.34.0,
  bubbletea 1.3.11, bubbles 1.0.1, huh 1.0.1, lipgloss 1.1.1 and xz 0.5.18.

### Fixed

- `watch` reported a webhook that answered with a 4xx or 5xx status as
  "delivered"; it is now reported as rejected.
- `download --help` said `--from`/`--to` take RFC3339 only and `--output` a CSV
  path. Both now list everything that is accepted: `YYYY-MM-DD`,
  `YYYY-MM-DD HH:MM[:SS]` and RFC3339 times, and CSV, gzip, JSONL, Parquet,
  Arrow, `s3://`/`r2://`/`gs://` and `-` (stdout) outputs. `--last` is
  documented as ending at `--to` (or now) and as incompatible with `--from`.
- `db-load` help and README claimed Parquet input for every database; only
  ClickHouse accepts it, the others take `.csv` and `.csv.gz`.
- The first `download` example in `dukascopy-go --help` had no end time and
  failed when run.
- `download` and `sync` rejected nothing for `--last 0d` or a negative value
  such as `--last -5h` and went on with an empty range; such values are now
  an error.
- A stray word among the options (for example `instruments gold` instead of
  `--query gold`, or an unquoted value with a space) made every command
  silently ignore all options after it; only `sync` reported it. Every command
  now stops with "unexpected argument".
- `live` started streaming with an unknown `--timeframe` or `--side` and then
  failed on every poll; `download` only reported them after contacting the
  server. Both now check the values first. `live --help` lists `w1` and `mn1`,
  which it already supported.
- `watch` accepted any `--webhook` value and only failed when the first alert
  fired. It now requires an http:// or https:// URL at start-up.
- `db-load --db questdb` read a mistyped port in `--url` (for example
  `localhost:90O9`) as port 0 and failed with a connection error; it now
  reports the invalid port.
- `live --redis` accepted any URL scheme, such as `http://`, and `redis://` with no host dialed `[localhost:6379]:6379`; it now takes `redis://` or a bare `host:port`, and rejects `rediss://` since TLS is not supported.
- `live --nats` had the same scheme and doubled-port problems, and its start-up line printed a `nats://TOKEN@host` token in full; it now takes `nats://` or a bare `host:port`, rejects `tls://`, and hides tokens as well as passwords.

[Unreleased]: https://github.com/Nosvemos/dukascopy-go/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/Nosvemos/dukascopy-go/compare/v0.3.0...v0.4.0
