<div align="center">
  <h1>dukascopy-go 🚀</h1>
  <p><b>A fast, single-binary engine for Dukascopy historical tick/bar downloads, real-time streaming, and quant feature engineering.</b></p>

  <img src="assets/demo.svg" width="760" alt="dukascopy-go downloads 15 years of one-minute XAUUSD bars, 5,324,361 rows, to a 133 MB Parquet file in 45 seconds" />
  <p><sub>Real output: 15 years of one-minute gold bars, 5.3 million rows, written to Parquet in 45 s.</sub></p>
  
  <p>
    <a href="https://github.com/Nosvemos/dukascopy-go/actions/workflows/ci.yml"><img src="https://github.com/Nosvemos/dukascopy-go/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
    <a href="https://github.com/Nosvemos/dukascopy-go/actions/workflows/release.yml"><img src="https://github.com/Nosvemos/dukascopy-go/actions/workflows/release.yml/badge.svg" alt="Release"></a>
    <a href="https://pkg.go.dev/github.com/Nosvemos/dukascopy-go"><img src="https://pkg.go.dev/badge/github.com/Nosvemos/dukascopy-go.svg" alt="Go Reference"></a>
    <a href="https://github.com/Nosvemos/dukascopy-go/actions/workflows/ci.yml"><img src="https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2FNosvemos%2Fdukascopy-go%2Fbadges%2Fcoverage.json" alt="Coverage"></a>
    <a href="https://github.com/Nosvemos/dukascopy-go/releases"><img src="https://img.shields.io/github/v/release/Nosvemos/dukascopy-go" alt="Latest release"></a>
    <a href="go.mod"><img src="https://img.shields.io/github/go-mod/go-version/Nosvemos/dukascopy-go" alt="Go version"></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"></a>
    <a href="https://github.com/Nosvemos/dukascopy-go/stargazers"><img src="https://img.shields.io/github/stars/Nosvemos/dukascopy-go?style=flat" alt="GitHub stars"></a>
  </p>
  <p><i>Forex (100+ Pairs) • Precious Metals • Cryptocurrencies • Commodities • CFDs • Stocks • Indices</i></p>
  <p>
    <a href="#-installation">Installation</a> •
    <a href="#-quick-start">Quick Start</a> •
    <a href="#-cli-commands--subcommands">Commands</a> •
    <a href="#-quant-feature-engineering-engine">Features</a> •
    <a href="#-go-sdk">Go SDK</a> •
    <a href="#-python-sdk">Python SDK</a> •
    <a href="#-contributing">Contributing</a>
  </p>
  <p>If dukascopy-go saves you time, please consider giving it a ⭐. It helps other quants and developers find it.</p>
</div>

---

## ⚡ Why `dukascopy-go`?

| Feature | `dukascopy-go` | Legacy Node.js / Python Tools |
|---|---|---|
| **Speed & Concurrency** | 🚀 Native Go + up to 32 parallel download workers, with retries, backoff and rate limiting | 🐢 Mostly single-threaded scripts |
| **Quant Features & ML** | 🧠 On-the-fly Indicators (RSI, EMA, ATR, VWAP, Volatility) | ❌ Raw OHLCV only, requires pandas post-processing |
| **Alternative Bar Sampling** | 📊 Tick, Volume, and Dollar/Nominal Bars | ❌ Time-based bars only |
| **Data Lake & Cloud** | ☁️ Direct S3 / Cloudflare R2 / GCS / MinIO Streaming Upload (single PUT, up to 5 GiB) | ❌ Local disk only |
| **Streaming & Trade Bots** | 🤖 Native WebSocket, Redis Streams/PubSub, NATS | ⚠️ Custom wrappers required |
| **Price & Indicator Watch** | 🔔 `watch` CLI with custom triggers and Webhook POSTs | ❌ Not available |
| **Microstructure & OFI** | 🔬 Order Flow Imbalance, Effective Spread, Amihud Illiquidity | ❌ Not available |
| **Database Ingestion** | 🗄️ Built-in fast ingest into ClickHouse, QuestDB, TimescaleDB, InfluxDB | ⚠️ Slow python loops / external ETL |
| **Outlier Scrubbing** | 🛡️ Rolling MAD (Median Absolute Deviation) bad tick scrubber | ❌ Raw noisy ticks |
| **Single Binary** | ✨ Single static binary — no Python/Node runtime needed | 📦 Heavy dependency trees |
| **Resumability** | ✅ SHA-256 chunk manifests & automatic delta sync | ❌ Restarts from scratch |

---

## 🚀 Installation

Pre-built standalone binaries for **Windows, Linux, and macOS (Apple Silicon & Intel)** are available on the **[Releases Page](https://github.com/Nosvemos/dukascopy-go/releases)**.

### Install via Go (1.26+):

```bash
go install github.com/Nosvemos/dukascopy-go/cmd/dukascopy-go@latest
```

### Run with Docker:

```bash
docker build -t dukascopy-go https://github.com/Nosvemos/dukascopy-go.git
docker run --rm -v "$PWD:/data" --user "$(id -u):$(id -g)" dukascopy-go \
  download --symbol eurusd --timeframe m1 --last 7d --output /data/eurusd.csv
```

The image is a ~40 MB static, shell-less (distroless) image; `/data` is the working directory.

From the next release on, prebuilt multi-arch images (linux/amd64, linux/arm64) are also published to the GitHub Container Registry as `ghcr.io/nosvemos/dukascopy-go:latest` and `ghcr.io/nosvemos/dukascopy-go:<version>`.

Check the installation with `dukascopy-go version`.

### Install Python SDK:

```bash
pip install dukascopy-go             # Core SDK
pip install "dukascopy-go[pandas]"   # With Pandas & PyArrow integration
```

Wheels are published for Linux (x86_64, aarch64), macOS (Intel, Apple Silicon) and Windows (x64). On other platforms, build the native library and install the package from a clone (needs Go and a C compiler for cgo):

```bash
go build -buildmode=c-shared -o sdk/python/dukascopy_go/libdukascopy.so ./cmd/dukascopy-go-sdk  # .dll on Windows, .dylib on macOS (or: make sdk)
pip install ./sdk/python             # Core SDK
pip install './sdk/python[pandas]'   # With Pandas & PyArrow integration
```

The SDK loads the library only from its package directory or from the path in the `DUKASCOPY_LIB` environment variable (never from the current working directory). See [`sdk/python/README.md`](sdk/python/README.md).

---

## 📖 Quick Start

### 1. Interactive Setup Wizard
Run without arguments to launch the interactive terminal UI:
```bash
dukascopy-go
```

### 2. Search Instruments
Search the offline database and online catalog:
```bash
dukascopy-go instruments --query gold
```

### 3. Fast Parallel Download
Download 1 year of M1 data across 8 parallel workers into Parquet:
```bash
dukascopy-go download --symbol eurusd --timeframe m1 --last 1y \
  --output ./eurusd.parquet --parallelism 8
```

### 4. Quant Feature Engineering on Download
Generate machine learning features directly into your dataset:
```bash
dukascopy-go download --symbol eurusd --timeframe m1 --last 30d --output ./eurusd_ml.parquet \
  --features "returns:log,rsi:14,ema:20,ema:50,atr:14,vwap,volatility:garman-klass"
```

### 5. Alternative Bar Sampling (Tick / Volume / Dollar Bars)
Derive non-time financial bars directly from raw ticks:
```bash
# 500-tick bars
dukascopy-go download --symbol xauusd --bar-type tick --bar-size 500 --last 7d --output ./gold_ticks.csv

# 1,000,000-volume bars
dukascopy-go download --symbol eurusd --bar-type volume --bar-size 1000000 --last 30d --output ./eurusd_vol.parquet
```

### 6. Tick Record Counts on Time Bars
Add `tick_count` to a historical time-bar download to count source tick records in each UTC interval:
```bash
dukascopy-go download --symbol eurusd --timeframe m1 --last 30d --output ./eurusd_m1.csv --tick-count
```
`tick_count` is a feed-activity indicator, not a count of executed trades. It is separate from the existing `volume` field, which continues to report Dukascopy bid/ask liquidity volume. Counting requires an additional raw-tick download; it is supported for historical time bars, not live or custom tick/volume/dollar bars. You can also request it through `--custom-columns timestamp,open,high,low,close,volume,tick_count`.

### 7. Direct Cloud Storage Upload
Stream directly to your AWS S3, Cloudflare R2, Google Cloud Storage, or MinIO bucket:
```bash
dukascopy-go download --symbol eurusd --timeframe m1 --from 2024-01-01 --to 2024-04-01 \
  --output s3://my-quant-data-lake/forex/eurusd_m1.parquet --parallelism 8
```

---

## 📋 CLI Commands & Subcommands

| Subcommand | Description |
|---|---|
| `download` | Download historical tick/bar data with optional quant features, partitioning, and formats. |
| `sync` | Incremental delta synchronization to append only newly available data in-place. |
| `live` | Real-time tick/bar streaming over Stdout, WebSocket, Redis PubSub/Streams, or NATS. |
| `watch` | Monitor live prices and indicator thresholds with automated HTTP Webhook alerts. |
| `db-load` | High-throughput streaming ingestion into ClickHouse, TimescaleDB, QuestDB, or InfluxDB. |
| `stats` | Inspect dataset integrity, summary statistics, and gap profiles. |
| `manifest` | Manage checkpoint manifests (`inspect`, `verify`, `repair`, `prune`, `clean-duplicates`). |
| `instruments` | Search offline fallback list and online Dukascopy instrument registry. |
| `list-timeframes` | Print the supported timeframe values. |
| `version` | Print build version, commit and date. |

Every command has its own help: `dukascopy-go <command> --help`.

### Configuration file

Defaults for any command can live in a JSON, YAML or TOML file, passed with `--config` or the `DUKASCOPY_CONFIG` environment variable. Flags given on the command line always win:

```json
{
  "download": {
    "timeframe": "m1",
    "parallelism": 4,
    "retries": 5,
    "retry_backoff": "750ms",
    "rate_limit": "150ms",
    "partition": "auto"
  }
}
```

```bash
dukascopy-go --config ./dukascopy.json download --symbol eurusd --last 30d --output ./eurusd.parquet
```

Colored output is used only when stdout is a terminal. Set `NO_COLOR=1` to turn it off everywhere, or `FORCE_COLOR=1` to keep it when piping.

---

## 🛠️ Download Flags Reference

```bash
dukascopy-go download [options]
```

### Core Parameters
| Flag | Type | Default | Description |
|---|---|---|---|
| `--symbol` | `string` | *(required)* | Instrument symbol (e.g. `eurusd`, `xauusd`, `btcusd`). Comma-separated for batches: `eurusd,gbpusd` |
| `--timeframe` | `string` | `m1` | `tick`, `m1`, `m3`, `m5`, `m15`, `m30`, `h1`, `h4`, `d1`, `w1`, `mn1` |
| `--side` | `string` | `bid` | Price side: `bid` or `ask` |
| `--output` | `string` | *(required)* | Output path (`.csv`, `.csv.gz`, `.jsonl`, `.parquet`, `.arrow`/`.ipc`/`.feather`, `s3://`/`r2://`/`gs://`, or `-` for stdout). With several symbols: a directory (`./data/`) or a `{symbol}` pattern |
| `--from` | `string` | — | Inclusive start: `YYYY-MM-DD`, `YYYY-MM-DD HH:MM[:SS]`, or RFC3339 (UTC unless an offset is given) |
| `--to` | `string` | — | Inclusive end, same formats as `--from`; future times are clamped to now |
| `--last` | `duration` | — | Relative window ending at `--to` (or now): `12h`, `7d`, `2w`, `6mo`, `1y`. Cannot be combined with `--from` |
| `--parallelism` | `int` | `1` | Number of concurrent download workers (1–32) |

### Quant & Feature Engineering
| Flag | Type | Default | Description |
|---|---|---|---|
| `--features` | `string` | — | Comma-separated list of indicators to compute and append on the fly. |
| `--bar-type` | `string` | `time` | Bar sampling type: `time`, `tick`, `volume`, `dollar` |
| `--bar-size` | `float` | `0` | Threshold size for custom bar aggregation (e.g. `500` ticks, `1000000` volume) |
| `--tick-count` | `bool` | `false` | Append source tick record counts per UTC time bar as `tick_count` (additional tick download; not transaction volume) |
| `--clean-outliers` | `string` | `none` | Outlier filtering: `auto` or `median:window:threshold` (e.g. `median:7:5.0`) |

### Format & Presets
| Flag | Type | Default | Description |
|---|---|---|---|
| `--preset` | `string` | — | Backtest format preset: `vectorbt`, `nautilus`, `freqtrade`, `lean`, `mt4`, `mt5`, `backtrader`, `ninjatrader` |
| `--full` | `bool` | `false` | Full Bid + Ask candlestick fields |
| `--fused` | `bool` | `false` | Combined Bid/Ask with floating spread |
| `--simple` | `bool` | `false` | Clean OHLCV column set |
| `--custom-columns` | `string` | — | Explicit comma-separated column projection (e.g. `timestamp,open,close,volume`) |
| `--timezone` | `string` | `UTC` | Timezone conversion (`UTC`, `EST`, `EET`, `Europe/London`, etc.) |
| `--fill-gaps` | `string` | `none` | Forward-fill active market gaps (`forward`) |
| `--partition` | `string` | `none` | File partitioning: `auto`, `hour`, `day`, `week`, `month`, `year` |
| `--hive` | `bool` | `false` | Hive-style directory partitioning (e.g. `year=YYYY/month=MM/`) |

---

## 🧠 Quant Feature Engineering Engine

Calculate high-performance technical indicators on the fly during data download with zero external Python libraries:

```bash
dukascopy-go download --symbol xauusd --timeframe m1 --last 30d --output ./gold_features.parquet \
  --features "returns:log,returns:pct,sma:20,ema:50,rsi:14,atr:14,vwap,obv,volatility:garman-klass:14,macd:12:26:9,bollinger:20:2.0"
```

### Supported Indicators:
- **Returns**: `returns:log` (Logarithmic Return), `returns:pct` (Percentage Return)
- **Moving Averages**: `sma:<period>`, `ema:<period>` (e.g. `sma:20`, `ema:50`, `ema:200`)
- **Momentum**: `rsi:<period>` (e.g. `rsi:14`), `macd:<fast>:<slow>:<signal>` (e.g. `macd:12:26:9`)
- **Volatility**:
  - `atr:<period>` (Average True Range)
  - `bollinger:<period>:<std_dev>` (Upper, Mid, Lower bands)
  - `volatility:garman-klass:<window>` (OHLC Garman-Klass Volatility)
  - `volatility:parkinson:<window>` (High-Low Parkinson Volatility)
- **Volume & Flow**: `vwap` (Volume Weighted Average Price), `obv` (On-Balance Volume)

**Warm-up rows are NaN, never back-filled.** Until an indicator has enough history its value is NaN: SMA and Bollinger for the first `period-1` bars, EMA (seeded with the SMA of the first `period` closes) for the first `period-1`, RSI (Wilder) for the first `period`, ATR (Wilder) for the first `period-1`, and the MACD signal/histogram for the first `max(fast,slow)+signal-2` bars. No value is ever computed from later bars, so the columns are free of look-ahead bias. Bollinger bands use the population standard deviation. Requesting two features that produce the same column name (e.g. `macd:12:26:9` and `macd:5:35:9`, which both yield `macd_signal_9`) is rejected.

**Period limits.** The longest period is 10,000 for Bollinger Bands and 100,000 for SMA, EMA, RSI, ATR and each of the three MACD periods. The `rsi:N` condition of `watch` has the same limit. A longer period is rejected.

**RSI is 50, the neutral value, as long as no close has changed since the first bar.** In a `watch` condition, an RSI within 0.000001 of the target counts as equal to it.

---

## 🤖 Production Streaming & Trade Bot Integrations

`dukascopy-go` serves as a high-speed gateway for trading bots, algorithmic execution systems, and data pipelines.

### 1. Redis Pub/Sub & Redis Streams
Stream real-time market data directly into Redis for sub-millisecond bot consumption:
```bash
# Redis Pub/Sub
dukascopy-go live --symbol eurusd --redis redis://localhost:6379/market_eurusd

# Redis Stream (XADD)
dukascopy-go live --symbol xauusd --redis redis://:authpass@localhost:6379/stream:gold_ticks
```

### 2. NATS Messaging
```bash
dukascopy-go live --symbol eurusd --nats nats://localhost:4222/market.eurusd
```

### 3. Built-in WebSocket Server
```bash
dukascopy-go live --symbol eurusd --timeframe tick --port 8080
# Clients connect to ws://localhost:8080/stream
```

### 4. Microstructure & Order Flow Metrics (`--microstructure`)
Include real-time high-frequency trading microstructure metrics in the tick stream:
```bash
dukascopy-go live --symbol eurusd --timeframe tick --microstructure --format jsonl
```
**Streamed Metrics:**
- `order_flow_imbalance` (OFI): $(\text{BidVol} - \text{AskVol}) / (\text{BidVol} + \text{AskVol})$
- `effective_spread`: $2 \times |P_{mid} - P_{prev\_mid}|$
- `amihud_illiquidity`: $|\Delta P| / \text{Volume}$
- `price_velocity`: Price points per second

These are quote-based proxies computed from consecutive top-of-book ticks (Dukascopy ticks carry no trade prints): `volume` is quoted bid/ask liquidity, not traded volume, so `effective_spread` and `amihud_illiquidity` are not the textbook trade-based measures of the same name.

---

## 🔔 Real-Time Watch & Webhook Alerts

The `watch` command monitors market conditions in real time and POSTs JSON alert payloads to your webhook or trade bot:

```bash
# Price threshold trigger
dukascopy-go watch --symbol xauusd --condition "price > 2500" --webhook http://mybot:8080/signal --cooldown 5m

# Technical indicator trigger
dukascopy-go watch --symbol eurusd --condition "rsi < 30" --timeframe m1 --webhook http://mybot:8080/rsi-alert
```

**Delivered Webhook Payload:**
```json
{
  "timestamp": 1704153600000,
  "symbol": "EURUSD",
  "condition": "rsi < 30",
  "current_price": 1.08450,
  "bid": 1.08450,
  "ask": 1.08451,
  "message": "rsi(14) < 30.00000 (current: 27.84000)"
}
```

---

## ☁️ Direct Cloud Storage & Data Lake Ingestion

Export directly to AWS S3, Cloudflare R2, MinIO, or Google Cloud Storage with **AWS SigV4 authentication** and zero third-party AWS SDK dependencies:

```bash
# Upload directly to S3
export AWS_ACCESS_KEY_ID="your-access-key"
export AWS_SECRET_ACCESS_KEY="your-secret-key"
export AWS_REGION="us-east-1"

dukascopy-go download --symbol eurusd --timeframe m1 --last 30d \
  --output s3://my-quant-bucket/forex/eurusd_m1.parquet --parallelism 8

# MinIO / Cloudflare R2 / Custom S3 Endpoint
# r2:// REQUIRES an endpoint (AWS_ENDPOINT_URL or S3_ENDPOINT); without one the upload is refused.
export S3_ENDPOINT="https://<account-id>.r2.cloudflarestorage.com"
dukascopy-go download --symbol xauusd --timeframe tick --last 7d \
  --output r2://market-data/xauusd_ticks.parquet
```

`gs://` / `gcs://` default to `https://storage.googleapis.com` (use GCS HMAC keys as the AWS key pair). Temporary credentials are supported via `AWS_SESSION_TOKEN`. Uploads without credentials are refused instead of being sent unsigned. Files are streamed from disk in a single PUT, so objects are limited to 5 GiB (multipart upload is not implemented). Object keys are taken literally from the URI (`#`, `?`, `+`, spaces and non-ASCII characters are allowed).

---

## 🗄️ Direct Database Ingestion (`db-load`)

Stream CSV files (`.csv`, `.csv.gz`) straight into a time-series database without an intermediate import step. ClickHouse also accepts `.parquet` input:

| Database | Protocol / Engine | Command Example |
|---|---|---|
| **ClickHouse** | Native HTTP Stream | `dukascopy-go db-load --input ./data.csv --db clickhouse --url http://localhost:8123 --table eurusd` |
| **TimescaleDB / Postgres** | `COPY FROM` Direct Stream | `dukascopy-go db-load --input ./data.csv --db postgres --url postgres://user:pass@localhost:5432/db --table eurusd` |
| **QuestDB** | Native TCP ILP (Influx Line Protocol) | `dukascopy-go db-load --input ./data.csv --db questdb --url tcp://localhost:9009 --table eurusd` |
| **InfluxDB v2** | Gzip Batch Line Protocol | `dukascopy-go db-load --input ./data.csv --db influxdb --url http://localhost:8086 --table eurusd --token <tok> --org myorg --bucket market` |

---

## 🐹 Go SDK

Use `dukascopy-go` directly within your Go applications:

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/Nosvemos/dukascopy-go/pkg/dukascopy"
)

func main() {
	client, err := dukascopy.NewClient("https://jetta.dukascopy.com", 30*time.Second)
	if err != nil {
		panic(err)
	}

	result, err := client.Download(context.Background(), dukascopy.DownloadRequest{
		Symbol:      "EURUSD",
		Granularity: dukascopy.GranularityM1,
		Side:        dukascopy.PriceSideBid,
		From:        time.Now().Add(-24 * time.Hour),
		To:          time.Now(),
	})
	if err != nil {
		panic(err)
	}

	fmt.Printf("Downloaded %d bars for %s\n", len(result.Bars), result.Instrument.Name)
}
```

---

## 🐍 Python SDK

```python
import asyncio
from datetime import datetime

import dukascopy_go as dukascopy

# Download directly to a pandas DataFrame
df = dukascopy.to_dataframe(
    symbol="EURUSD",
    timeframe="m1",
    from_date=datetime(2024, 1, 1, 0, 0),
    to_date=datetime(2024, 1, 2, 0, 0),
)
print(df.head())

# Async download to a Parquet file
asyncio.run(
    dukascopy.download_async(
        symbol="XAUUSD",
        timeframe="tick",
        output_path="./gold.parquet",
        from_date=datetime(2024, 1, 1),
        to_date=datetime(2024, 1, 2),
    )
)
```

---

## 🛠️ Development & Testing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full guide. The short version (`make build`, `make test`, `make lint` do the same):

```bash
# Clone the repository
git clone https://github.com/Nosvemos/dukascopy-go.git
cd dukascopy-go

# Run unit and integration tests with Race Detector
go test -race ./...

# Run test coverage audit
go test -cover ./...

# Generate HTML coverage report
go test -coverprofile=coverage.out ./...
go tool cover -html=coverage.out -o coverage.html

# Run End-to-End suite (real binary against built-in mock servers, no network needed)
go test -v ./tests/e2e/...

# Build binary
go build -o dukascopy-go ./cmd/dukascopy-go
```

### 🧪 Package Test Coverage

Unit-test statement coverage per package (about 82% overall), measured with `make cover`. CI measures it on every push and shows the per-package table in the run summary; the coverage badge above is updated from `main`:

| Package | Purpose | Coverage |
|---|---|:---:|
| `internal/buildinfo` | Binary build metadata & versioning | **100.0%** |
| `pkg/features` | Technical indicators, returns, VWAP & volatility | **96.4%** |
| `internal/checkpoint` | SHA-256 partition manifest & state recovery | **95.5%** |
| `pkg/dukascopy` | LZMA/Bi5 decoder, HTTP client, outlier scrubbing & sampling | **94.8%** |
| `pkg/cloud` | AWS S3, Cloudflare R2, GCS & MinIO streaming | **92.9%** |
| `pkg/streaming` | Redis Streams/PubSub & NATS publishers, tick microstructure metrics | **89.0%** |
| `pkg/csvout` | High-speed CSV, Parquet, Arrow, JSONL writers & market calendars | **86.9%** |
| `internal/cli` | Interactive TUI, commands, database loaders & watchers | **74.9%** |

The CLI is additionally exercised end to end by `tests/e2e` (multi-symbol downloads, manifest repair, sync, partitioning, output formats).

---

## 🤝 Contributing

Bug reports, feature ideas and pull requests are welcome. Read [CONTRIBUTING.md](CONTRIBUTING.md) to get started, open an issue with one of the [issue forms](https://github.com/Nosvemos/dukascopy-go/issues/new/choose), and see [CHANGELOG.md](CHANGELOG.md) for what changed recently. Please follow the [Code of Conduct](CODE_OF_CONDUCT.md), and report security issues privately as described in [SECURITY.md](SECURITY.md).

### ⭐ Star History

<a href="https://star-history.com/#Nosvemos/dukascopy-go&Date">
  <img src="https://api.star-history.com/svg?repos=Nosvemos/dukascopy-go&type=Date" alt="Star History Chart" width="600">
</a>

---

## ⚖️ Legal Disclaimer

`dukascopy-go` is not affiliated with, endorsed by, or vetted by Dukascopy Bank SA. It is an independent tool that works with Dukascopy's publicly accessible endpoints and is intended for research, data engineering, backtesting, and algorithmic trading workflows.

---

## 📜 License

dukascopy-go is released under the [MIT License](LICENSE): you may use, modify and redistribute it, including in commercial and closed-source projects, as long as the copyright notice is kept.

Market data downloaded from Dukascopy is subject to Dukascopy's own terms.
