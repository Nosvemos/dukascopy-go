package cli

import (
	"strings"
	"testing"

	"github.com/Nosvemos/dukascopy-go/internal/checkpoint"
	"github.com/Nosvemos/dukascopy-go/pkg/dukascopy"
)

func TestValidateLiveOptions(t *testing.T) {
	withTimestamp := []string{"timestamp", "bid_close"}
	withoutTimestamp := []string{"bid_close"}
	cases := []struct {
		name        string
		live        bool
		output      string
		partition   string
		manifest    string
		barColumns  []string
		tickColumns []string
		kind        dukascopy.ResultKind
		want        string
	}{
		{name: "historical download is not checked", live: false, output: "out.jsonl", partition: partitionNone, barColumns: withoutTimestamp},
		{name: "csv", live: true, output: "out.csv", partition: partitionNone, barColumns: withTimestamp},
		{name: "upper-case gzip csv", live: true, output: "OUT.CSV.GZ", partition: partitionNone, barColumns: withTimestamp},
		{name: "partitioned parquet", live: true, output: "out.parquet", partition: partitionDay, barColumns: withTimestamp},
		{name: "partitioned csv with manifest", live: true, output: "out.csv", partition: partitionDay, manifest: "m.json", barColumns: withTimestamp},
		{name: "stdout", live: true, output: "-", partition: partitionNone},
		{name: "stdout with manifest and partition", live: true, output: "-", partition: partitionHour, manifest: "m.json"},
		{name: "stdout with manifest needs partition", live: true, output: " - ", partition: partitionNone, manifest: "m.json", want: "--live stdout requires --partition when used with --checkpoint-manifest"},
		{name: "parquet needs partition", live: true, output: "out.parquet", partition: partitionNone, barColumns: withTimestamp, want: "--live parquet output requires --partition"},
		{name: "jsonl is not supported", live: true, output: "out.jsonl", partition: partitionNone, barColumns: withTimestamp, want: "--live currently supports only .csv, .csv.gz, and .parquet output"},
		{name: "arrow is not supported", live: true, output: "out.arrow", partition: partitionDay, barColumns: withTimestamp, want: "--live currently supports only .csv, .csv.gz, and .parquet output"},
		{name: "bar columns need timestamp", live: true, output: "out.csv", partition: partitionNone, barColumns: withoutTimestamp, want: "--live requires the selected columns to include timestamp"},
		{name: "tick columns are checked for ticks", live: true, output: "out.csv", partition: partitionNone, barColumns: withTimestamp, tickColumns: withoutTimestamp, kind: dukascopy.ResultKindTick, want: "--live requires the selected columns to include timestamp"},
		{name: "bar columns are not checked for ticks", live: true, output: "out.csv", partition: partitionNone, barColumns: withoutTimestamp, tickColumns: withTimestamp, kind: dukascopy.ResultKindTick},
		{name: "manifest needs partition", live: true, output: "out.csv", partition: partitionNone, manifest: "m.json", barColumns: withTimestamp, want: "--checkpoint-manifest requires --partition in --live mode"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kind := tc.kind
			if kind == "" {
				kind = dukascopy.ResultKindBar
			}
			err := validateLiveOptions(tc.live, tc.output, tc.partition, tc.manifest, tc.barColumns, tc.tickColumns, kind)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("expected no error, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected an error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestValidateLiveManifestBase(t *testing.T) {
	base := checkpoint.Manifest{
		OutputPath: "out.csv",
		PartsDir:   "out.csv.parts",
		Symbol:     "xauusd",
		Timeframe:  "m1",
		Side:       "BID",
		ResultKind: "bar",
		Columns:    []string{"timestamp", "open", "close"},
		Partition:  "day",
	}
	if err := validateLiveManifestBase(base, base); err != nil {
		t.Fatalf("a manifest matching the request should be accepted, got %v", err)
	}

	cases := []struct {
		name   string
		change func(*checkpoint.Manifest)
		want   string
	}{
		{"output path", func(m *checkpoint.Manifest) { m.OutputPath = "other.csv" }, `checkpoint manifest output path "other.csv" does not match requested output "out.csv"`},
		{"symbol", func(m *checkpoint.Manifest) { m.Symbol = "eurusd" }, `checkpoint manifest symbol "eurusd" does not match requested symbol "xauusd"`},
		{"timeframe", func(m *checkpoint.Manifest) { m.Timeframe = "h1" }, `checkpoint manifest timeframe "h1" does not match requested timeframe "m1"`},
		{"side", func(m *checkpoint.Manifest) { m.Side = "ASK" }, `checkpoint manifest side "ASK" does not match requested side "BID"`},
		{"result kind", func(m *checkpoint.Manifest) { m.ResultKind = "tick" }, `checkpoint manifest result kind "tick" does not match requested result kind "bar"`},
		{"partition", func(m *checkpoint.Manifest) { m.Partition = "hour" }, `checkpoint manifest partition "hour" does not match requested partition "day"`},
		{"parts dir", func(m *checkpoint.Manifest) { m.PartsDir = "elsewhere" }, `checkpoint manifest parts dir "elsewhere" does not match requested parts dir "out.csv.parts"`},
		{"fewer columns", func(m *checkpoint.Manifest) { m.Columns = []string{"timestamp", "close"} }, "checkpoint manifest columns do not match the selected columns"},
		{"reordered columns", func(m *checkpoint.Manifest) { m.Columns = []string{"timestamp", "close", "open"} }, "checkpoint manifest columns do not match the selected columns"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			existing := base
			existing.Columns = append([]string(nil), base.Columns...)
			tc.change(&existing)
			err := validateLiveManifestBase(existing, base)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected an error containing %q, got %v", tc.want, err)
			}
		})
	}
}
