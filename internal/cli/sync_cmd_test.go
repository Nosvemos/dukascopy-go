package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSyncValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "missing symbol",
			args:    []string{"--output", "test.csv"},
			wantErr: "--symbol is required",
		},
		{
			name:    "missing output",
			args:    []string{"--symbol", "EURUSD"},
			wantErr: "--output is required",
		},
		{
			name:    "missing fallback file and params",
			args:    []string{"--symbol", "EURUSD", "--output", "doesnotexist.csv"},
			wantErr: "does not exist; please provide fallback --from or --last to initialize",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := runSync(tc.args, &bytes.Buffer{}, &bytes.Buffer{})
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("expected error containing %q, got %q", tc.wantErr, err.Error())
			}
		})
	}
}

func TestSyncHelpRequested(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := runSync([]string{"--help"}, &stdout, &stderr)
	if err == nil {
		t.Fatal("expected flag.ErrHelp error")
	}
	if !strings.Contains(stdout.String(), "sync:") || !strings.Contains(stdout.String(), "Usage:") {
		t.Errorf("expected subcommand usage text on stdout, got: %s", stdout.String())
	}
}

func TestSyncWithEmptyExistingCSV(t *testing.T) {
	dir := t.TempDir()
	outputPath := filepath.Join(dir, "empty.csv")

	// Create an empty file
	f, err := os.Create(outputPath)
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	_ = f.Close()

	// Try running sync without fallback should fail
	err = runSync([]string{"--symbol", "EURUSD", "--output", outputPath}, &bytes.Buffer{}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected error because file is empty and no fallback --from/--last provided")
	}
	if !strings.Contains(err.Error(), "exists but is empty; please provide fallback --from or --last to initialize") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestSyncWithParquetError(t *testing.T) {
	dir := t.TempDir()
	outputPath := filepath.Join(dir, "test.parquet")

	f, err := os.Create(outputPath)
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	_ = f.Close()

	err = runSync([]string{"--symbol", "EURUSD", "--output", outputPath}, &bytes.Buffer{}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected error because syncing parquet is not supported")
	}
	if !strings.Contains(err.Error(), "sync supports CSV files only") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestSyncRejectsUnsafeTargetsBeforeDownloading(t *testing.T) {
	fake := newFakeDukascopy(t)
	dir := t.TempDir()
	hourly := filepath.Join(dir, "eurusd_h1.csv")
	writeFile := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("WriteFile returned error: %v", err)
		}
	}
	writeFile(hourly, "timestamp,open,high,low,close,volume\n"+
		"2024-01-02T00:00:00Z,1,1,1,1,1\n"+
		"2024-01-02T01:00:00Z,1,1,1,1,1\n"+
		"2024-01-02T02:00:00Z,1,1,1,1,1\n")
	parquet := filepath.Join(dir, "eurusd.parquet")
	writeFile(parquet, "not read")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"stdout", []string{"--symbol", "eurusd", "--output", "-"}, "sync needs a file --output, not - (stdout)"},
		{"existing parquet", []string{"--symbol", "eurusd", "--output", parquet}, "sync supports CSV files only"},
		{"timeframe of the file differs", []string{"--symbol", "eurusd", "--output", hourly, "--timeframe", "m1"}, "looks like h1 data (rows 1h0m0s apart) but sync would append m1 bars; pass --timeframe h1"},
		{"ticks onto bars", []string{"--symbol", "eurusd", "--output", hourly, "--timeframe", "tick"}, "looks like h1 bars (rows 1h0m0s apart) but sync would append tick rows; pass --timeframe h1"},
		{"unparseable to", []string{"--symbol", "eurusd", "--output", hourly, "--timeframe", "h1", "--to", "soon"}, "--to must be RFC3339 or YYYY-MM-DD format"},
		{"multi-symbol without fallback", []string{"--symbol", "eurusd,gbpusd", "--output", filepath.Join(dir, "{symbol}.csv")}, "sync for symbol eurusd failed: target file"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restoreCSVGlobals(t)
			args := append([]string{"--base-url", fake.URL(), "--retries", "0", "--no-progress"}, tc.args...)
			err := runSync(args, &bytes.Buffer{}, &bytes.Buffer{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected an error containing %q, got %v", tc.want, err)
			}
		})
	}
	if requests := fake.total.Load(); requests != 0 {
		t.Fatalf("sync must refuse these targets before any request, got %d requests", requests)
	}
	// The refused file must be left as it was.
	if data, err := os.ReadFile(hourly); err != nil || strings.Count(string(data), "\n") != 4 {
		t.Fatalf("existing file changed: %q, %v", data, err)
	}
}
