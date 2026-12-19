# Contributing to dukascopy-go

Thanks for taking the time to contribute! Bug reports, feature ideas,
documentation fixes and pull requests are all welcome.

## Ways to help

- **Report a bug** with the [bug report form](https://github.com/Nosvemos/dukascopy-go/issues/new?template=bug_report.yml).
  Include the exact command, the version (`dukascopy-go version`) and the
  output you got.
- **Suggest a feature** with the [feature request form](https://github.com/Nosvemos/dukascopy-go/issues/new?template=feature_request.yml).
  Explaining the workflow behind the request (backtesting, ML pipeline, live
  bot, ...) helps a lot.
- **Ask a question or share what you built** in
  [Discussions](https://github.com/Nosvemos/dukascopy-go/discussions), if
  enabled, or in an issue.
- **Star the repository** if the tool saves you time. It helps other people
  find it.

Security problems must not be reported in public issues; see
[SECURITY.md](SECURITY.md).

## Development setup

Requirements: Go (the version in [`go.mod`](go.mod)), Git, and GNU make
(optional). A C compiler is needed only for the race detector and the Python
SDK.

```bash
git clone https://github.com/Nosvemos/dukascopy-go.git
cd dukascopy-go
make build   # or: go build -o dukascopy-go ./cmd/dukascopy-go
make test    # unit tests, no network needed
make lint    # gofmt, go vet, staticcheck
```

Other useful targets:

| Target | What it does |
|---|---|
| `make race` | Unit tests with the race detector (needs cgo) |
| `make cover` | Coverage profile and summary |
| `make e2e` | End-to-end suite against mock servers built into the tests |
| `make vuln` | `govulncheck` scan of dependencies and the standard library |
| `make sdk` | Build the c-shared library for the Python SDK |

## Project layout

| Path | Contents |
|---|---|
| `cmd/dukascopy-go` | CLI entry point |
| `cmd/dukascopy-go-sdk` | c-shared library behind the Python SDK |
| `internal/cli` | Commands, interactive wizard, progress TUI, database loaders |
| `internal/checkpoint` | Partition manifests used for resumable downloads |
| `pkg/dukascopy` | HTTP client, `.bi5` decoder, aggregation, bar sampling, outlier scrubbing |
| `pkg/csvout` | CSV / Parquet / Arrow / JSONL writers and readers |
| `pkg/features` | Technical indicators and quant features |
| `pkg/streaming` | Redis and NATS publishers, tick microstructure metrics |
| `pkg/cloud` | S3-compatible uploads with SigV4 |
| `sdk/python` | Python bindings |
| `tests/e2e` | End-to-end tests that run the real binary |

## Pull requests

1. Fork the repository and create a branch from `main`.
2. Keep the change focused: one fix or feature per pull request.
3. Add or update tests. New behavior should be covered by a unit test next
   to the code, and by an end-to-end test in `tests/e2e` when it changes
   CLI output.
4. Update the README (and `--help` text) when you add or change a flag.
5. Run `make lint test` before pushing. CI runs the same checks on Linux,
   macOS and Windows.
6. Describe what changed and why in the pull request. Link the issue it
   closes, if any.

### Coding guidelines

- Format with `gofmt`; keep `go vet` and `staticcheck` clean.
- Return errors with context (`fmt.Errorf("...: %w", err)`) instead of
  panicking or logging and continuing.
- Never introduce look-ahead bias in indicators: a value at bar `i` may only
  use bars `0..i`.
- Prefer the standard library. New dependencies need a good reason, because
  the CLI ships as a single static binary.
- Exported identifiers in `pkg/` need doc comments; they are rendered on
  [pkg.go.dev](https://pkg.go.dev/github.com/Nosvemos/dukascopy-go).

### Commit messages

Short imperative subject lines, optionally with a scope, for example
`fix(csvout): keep timezone when resuming` or `feat(features): add stochastic oscillator`.

## License of contributions

dukascopy-go is distributed under the
[Dukascopy-Go Source-Available Non-Commercial License](LICENSE). By opening a
pull request you agree that your contribution is provided under the same
license.
