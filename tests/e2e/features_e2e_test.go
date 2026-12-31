package e2e

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDownloadRSIOnUnmovedPrice(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/instruments", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"instruments": []map[string]any{
			{"id": 2, "name": "EUR/USD", "code": "EUR-USD", "description": "Euro vs US Dollar", "priceScale": 5},
		}})
	})
	mux.HandleFunc("/v1/candles/minute/EUR-USD/BID/2024/1/2", func(w http.ResponseWriter, r *http.Request) {
		unmoved := []float64{0, 0, 0, 0}
		writeJSON(w, map[string]any{
			"timestamp": 1704153600000, "multiplier": 1.0, "shift": 60000,
			"open": 1.0845, "high": 1.0845, "low": 1.0845, "close": 1.0845,
			"times": []int{0, 1, 1, 1},
			"opens": unmoved, "highs": unmoved, "lows": unmoved, "closes": unmoved,
			"volumes": []float64{0.001, 0.001, 0.001, 0.001},
		})
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	dir := t.TempDir()
	outputPath := filepath.Join(dir, "eurusd-rsi.csv")
	runCLI(t, server.URL, "download", "--symbol", "eurusd", "--timeframe", "m1",
		"--from", "2024-01-02T00:00:00Z", "--to", "2024-01-02T00:04:00Z",
		"--output", outputPath, "--cache-dir", filepath.Join(dir, "cache"), "--simple", "--features", "rsi:2")

	data, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 5 || !strings.HasSuffix(strings.TrimSpace(lines[0]), ",rsi_2") {
		t.Fatalf("unexpected output:\n%s", data)
	}
	for i, want := range []string{",", ",", ",50", ",50"} {
		if row := strings.TrimSpace(lines[i+1]); !strings.HasSuffix(row, want) {
			t.Errorf("row %d = %q, want it to end with %q", i, row, want)
		}
	}
}
