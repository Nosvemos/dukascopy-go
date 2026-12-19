package cli

import (
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Nosvemos/dukascopy-go/pkg/dukascopy"
)

func TestParseLookback(t *testing.T) {
	now := time.Date(2024, 3, 31, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		value string
		want  time.Time
	}{
		{"12h", now.Add(-12 * time.Hour)},
		{"90m", now.Add(-90 * time.Minute)},
		{"1h30m", now.Add(-90 * time.Minute)},
		{"30d", now.AddDate(0, 0, -30)},
		{"1day", now.AddDate(0, 0, -1)},
		{"2days", now.AddDate(0, 0, -2)},
		{"2w", now.AddDate(0, 0, -14)},
		{"3weeks", now.AddDate(0, 0, -21)},
		{"6mo", now.AddDate(0, -6, 0)},
		{"1month", now.AddDate(0, -1, 0)},
		{"1y", now.AddDate(-1, 0, 0)},
		{"2yr", now.AddDate(-2, 0, 0)},
		{" 7D ", now.AddDate(0, 0, -7)},
	}
	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			got, err := parseLookback(tc.value, now)
			if err != nil {
				t.Fatalf("parseLookback(%q) returned error: %v", tc.value, err)
			}
			if !got.Equal(tc.want) {
				t.Fatalf("parseLookback(%q) = %s, want %s", tc.value, got, tc.want)
			}
		})
	}

	errorCases := []struct {
		value string
		want  string
	}{
		{"", "empty duration"},
		{"   ", "empty duration"},
		{"30", "missing unit"},
		{"3q", "unsupported lookback unit: q"},
		{"1.5d", "unsupported lookback unit"},
		{"2 weeks", "unsupported lookback unit"},
		// A window that is empty or ends after now would download nothing or
		// a zero-length range without saying so.
		{"0d", "must be a positive duration"},
		{"0h", "must be a positive duration"},
		{"-5h", "must be a positive duration"},
		{"-2d", "must be a positive duration"},
	}
	for _, tc := range errorCases {
		t.Run("error/"+tc.value, func(t *testing.T) {
			_, err := parseLookback(tc.value, now)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("parseLookback(%q) error = %v, want it to contain %q", tc.value, err, tc.want)
			}
		})
	}
}

func TestLoadOutputLocation(t *testing.T) {
	winter := time.Date(2024, 1, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		value      string
		wantOffset int
	}{
		{"", 0},
		{"UTC", 0},
		{"utc", 0},
		{"EET", 2 * 60 * 60},
		{" eet ", 2 * 60 * 60},
		{"EST", -5 * 60 * 60},
		{"Asia/Tokyo", 9 * 60 * 60},
	}
	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			loc, err := loadOutputLocation(tc.value)
			if err != nil {
				t.Fatalf("loadOutputLocation(%q) returned error: %v", tc.value, err)
			}
			if _, offset := winter.In(loc).Zone(); offset != tc.wantOffset {
				t.Fatalf("loadOutputLocation(%q) offset = %d, want %d", tc.value, offset, tc.wantOffset)
			}
		})
	}

	if _, err := loadOutputLocation("Mars/Olympus"); err == nil || !strings.Contains(err.Error(), `invalid timezone "Mars/Olympus"`) {
		t.Fatalf("expected an invalid timezone error, got %v", err)
	}
}

func TestTimeframeIntervalAndDescription(t *testing.T) {
	cases := []struct {
		timeframe dukascopy.Granularity
		interval  time.Duration
	}{
		{dukascopy.GranularityM1, time.Minute},
		{dukascopy.GranularityM3, 3 * time.Minute},
		{dukascopy.GranularityM5, 5 * time.Minute},
		{dukascopy.GranularityM15, 15 * time.Minute},
		{dukascopy.GranularityM30, 30 * time.Minute},
		{dukascopy.GranularityH1, time.Hour},
		{dukascopy.GranularityH4, 4 * time.Hour},
		{dukascopy.GranularityD1, 24 * time.Hour},
		{dukascopy.GranularityW1, 7 * 24 * time.Hour},
	}
	for _, tc := range cases {
		t.Run(string(tc.timeframe), func(t *testing.T) {
			if got := timeframeInterval(tc.timeframe); got != tc.interval {
				t.Fatalf("timeframeInterval(%s) = %s, want %s", tc.timeframe, got, tc.interval)
			}
			if got := describeInterval(tc.interval); got != string(tc.timeframe) {
				t.Fatalf("describeInterval(%s) = %q, want %q", tc.interval, got, tc.timeframe)
			}
		})
	}

	if got := timeframeInterval(dukascopy.GranularityTick); got != 0 {
		t.Fatalf("tick has no fixed interval, got %s", got)
	}
	// Months vary in length; any gap of 28 to 31 days is monthly data.
	for _, days := range []int{28, 29, 30, 31} {
		if got := describeInterval(time.Duration(days) * 24 * time.Hour); got != "mn1" {
			t.Fatalf("describeInterval(%d days) = %q, want mn1", days, got)
		}
	}
	if got := describeInterval(250 * time.Millisecond); got != "tick" {
		t.Fatalf("sub-minute gaps should read as tick data, got %q", got)
	}
	if got := describeInterval(2 * time.Hour); got != "2h0m0s" {
		t.Fatalf("an interval without a timeframe should be printed as a duration, got %q", got)
	}
}

func TestSplitCommaList(t *testing.T) {
	cases := []struct {
		value string
		want  []string
	}{
		{"", nil},
		{" , ,", nil},
		{"http://a", []string{"http://a"}},
		{" http://a , http://b,,* ", []string{"http://a", "http://b", "*"}},
	}
	for _, tc := range cases {
		if got := splitCommaList(tc.value); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("splitCommaList(%q) = %#v, want %#v", tc.value, got, tc.want)
		}
	}
}

// The flag package stops at the first non-flag argument. Every command must
// report it instead of silently dropping the options that follow it.
func TestCommandsRejectPositionalArguments(t *testing.T) {
	fake := newFakeDukascopy(t)
	dir := t.TempDir()
	output := filepath.Join(dir, "out.csv")
	withStderr := func(run func([]string, io.Writer, io.Writer) error) func([]string) error {
		return func(args []string) error { return run(args, io.Discard, io.Discard) }
	}
	withoutStderr := func(run func([]string, io.Writer) error) func([]string) error {
		return func(args []string) error { return run(args, io.Discard) }
	}
	cases := []struct {
		name  string
		run   func([]string) error
		args  []string
		extra string
	}{
		{"download", withStderr(runDownload), []string{"--base-url", fake.URL(), "--symbol", "xauusd", "gbpusd", "--last", "1d", "--output", output}, "gbpusd"},
		{"sync", withStderr(runSync), []string{"--base-url", fake.URL(), "--symbol", "xauusd", "--output", output, "now", "--last", "1d"}, "now"},
		{"instruments", withoutStderr(runInstruments), []string{"--base-url", fake.URL(), "gold"}, "gold"},
		{"watch", withStderr(runWatch), []string{"--base-url", fake.URL(), "--symbol", "eurusd", "--condition", "price", ">", "1", "--once"}, ">"},
		{"live", withStderr(runLiveStream), []string{"--base-url", fake.URL(), "--symbol", "eurusd", "extra", "--format", "csv"}, "extra"},
		{"db-load", withStderr(runDBLoad), []string{"bars.csv", "--db", "clickhouse"}, "bars.csv"},
		{"stats", withoutStderr(runStats), []string{"--input", output, "extra"}, "extra"},
		{"manifest inspect", withoutStderr(runManifest), []string{"inspect", "--output", output, "extra"}, "extra"},
		{"manifest verify", withoutStderr(runManifest), []string{"verify", "--output", output, "extra"}, "extra"},
		{"manifest repair", withoutStderr(runManifest), []string{"repair", "--output", output, "extra"}, "extra"},
		{"manifest prune", withoutStderr(runManifest), []string{"prune", "--output", output, "extra"}, "extra"},
		{"manifest clean-duplicates", withoutStderr(runManifest), []string{"clean-duplicates", "--output", output, "extra"}, "extra"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restoreCSVGlobals(t)
			err := tc.run(tc.args)
			want := `unexpected argument "` + tc.extra + `"`
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("expected an error containing %q, got %v", want, err)
			}
		})
	}
	if requests := fake.total.Load(); requests != 0 {
		t.Fatalf("argument errors must be reported before any request, got %d requests", requests)
	}
}
