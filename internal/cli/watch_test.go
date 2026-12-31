package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Nosvemos/dukascopy-go/pkg/dukascopy"
)

func TestParseWatchCondition(t *testing.T) {
	eval, err := parseWatchCondition("price > 2500")
	if err != nil {
		t.Fatalf("parseWatchCondition: %v", err)
	}
	if eval.metric != "price" || eval.operator != ">" || eval.target != 2500 {
		t.Errorf("unexpected evaluator: %+v", eval)
	}

	bars := []dukascopy.Bar{
		{Time: time.Now(), Close: 2505.5},
	}
	triggered, val, msg := evalBars(eval, bars)
	if !triggered {
		t.Errorf("expected triggered true, got false (val: %f, msg: %s)", val, msg)
	}

	// Below target
	bars[0].Close = 2490.0
	triggered, _, _ = evalBars(eval, bars)
	if triggered {
		t.Errorf("expected triggered false, got true")
	}

	// Test <=, >=, ==, < operators
	evalLE, _ := parseWatchCondition("close <= 2500")
	trigLE, _, _ := evalBars(evalLE, bars)
	if !trigLE {
		t.Errorf("expected true for close <= 2500 with 2490.0")
	}

	evalGE, _ := parseWatchCondition("high >= 2600")
	bars[0].High = 2650.0
	trigGE, _, _ := evalBars(evalGE, bars)
	if !trigGE {
		t.Errorf("expected true for high >= 2600 with 2650.0")
	}

	evalEQ, _ := parseWatchCondition("open == 2480")
	bars[0].Open = 2480.0
	trigEQ, _, _ := evalBars(evalEQ, bars)
	if !trigEQ {
		t.Errorf("expected true for open == 2480")
	}

	evalVol, _ := parseWatchCondition("volume > 1000")
	bars[0].Volume = 5000.0
	trigVol, _, _ := evalBars(evalVol, bars)
	if !trigVol {
		t.Errorf("expected true for volume > 1000")
	}

	// Empty bars evaluation
	trigEmpty, _, _ := evalBars(evalLE, nil)
	if trigEmpty {
		t.Errorf("expected false on empty bars")
	}

	// Invalid condition formats
	if _, err := parseWatchCondition("invalid condition without op"); err == nil {
		t.Errorf("expected error for condition without operator")
	}
	if _, err := parseWatchCondition("price > not_a_number"); err == nil {
		t.Errorf("expected error for non-number target")
	}
}

// evalBars adapts the old (triggered, value, message) assertions to the
// sample-based evaluator.
func evalBars(e *conditionEvaluator, bars []dukascopy.Bar) (bool, float64, string) {
	result := e.Evaluate(samplesFromBars(bars))
	return result.triggered, result.value, result.message
}

func TestWatchLoopReportsWebhookStatus(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   string
	}{
		{http.StatusOK, "webhook delivered"},
		{http.StatusInternalServerError, "webhook rejected"},
	} {
		var payload watchAlertPayload
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("decode webhook payload: %v", err)
			}
			w.WriteHeader(tc.status)
		}))

		evaluator, err := parseWatchCondition("price > 1")
		if err != nil {
			t.Fatal(err)
		}
		fetch := func(context.Context, time.Time, time.Time) ([]watchSample, error) {
			return []watchSample{{Time: time.Unix(1704153600, 0), Close: 1.5, Bid: 1.5, Ask: 1.6, HasAsk: true}}, nil
		}
		var stdout, stderr bytes.Buffer
		opts := watchOptions{symbol: "eurusd", condition: "price > 1", granularity: dukascopy.GranularityTick, pollInterval: time.Millisecond, maxFailures: 1, once: true, webhook: server.URL}
		err = runWatchLoop(context.Background(), opts, evaluator, fetch, &stdout, &stderr)
		server.Close()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(stderr.String(), tc.want) {
			t.Fatalf("status %d: expected %q in stderr:\n%s", tc.status, tc.want, stderr.String())
		}
		if payload.Symbol != "EURUSD" || payload.Ask != 1.6 || payload.Timestamp != 1704153600000 {
			t.Fatalf("unexpected payload: %+v", payload)
		}
	}
}

func TestRunWatchRejectsBadOptionsBeforeConnecting(t *testing.T) {
	fake := newFakeDukascopy(t)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"missing symbol", []string{"--condition", "price > 1"}, "--symbol is required"},
		{"missing condition", []string{"--symbol", "eurusd"}, "--condition is required"},
		{"zero poll interval", []string{"--symbol", "eurusd", "--condition", "price > 1", "--poll-interval", "0s"}, "--poll-interval must be greater than 0"},
		{"negative cooldown", []string{"--symbol", "eurusd", "--condition", "price > 1", "--cooldown", "-1s"}, "--cooldown must be 0 or greater"},
		{"zero max failures", []string{"--symbol", "eurusd", "--condition", "price > 1", "--max-failures", "0"}, "--max-failures must be at least 1"},
		{"unknown timeframe", []string{"--symbol", "eurusd", "--condition", "price > 1", "--timeframe", "m2"}, `unsupported timeframe "m2"`},
		{"unknown metric", []string{"--symbol", "eurusd", "--condition", "foo > 1"}, `invalid condition: unknown metric "foo"`},
		{"bad operator", []string{"--symbol", "eurusd", "--condition", "price >> 1"}, "invalid condition: invalid condition format"},
		{"bad number", []string{"--symbol", "eurusd", "--condition", "price > abc"}, `invalid condition: invalid target number "abc"`},
		{"bar metric on ticks", []string{"--symbol", "eurusd", "--condition", "volume > 1", "--timeframe", "tick"}, `metric "volume" is not available with --timeframe tick`},
		{"webhook without scheme", []string{"--symbol", "eurusd", "--condition", "price > 1", "--webhook", "localhost:8080/alert"}, "--webhook must be an http:// or https:// URL"},
		{"webhook with other scheme", []string{"--symbol", "eurusd", "--condition", "price > 1", "--webhook", "ftp://example.com/alert"}, "--webhook must be an http:// or https:// URL"},
		{"webhook without host", []string{"--symbol", "eurusd", "--condition", "price > 1", "--webhook", "https:///alert"}, "--webhook must be an http:// or https:// URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"--base-url", fake.URL(), "--once"}, tc.args...)
			err := runWatch(args, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected an error containing %q, got %v", tc.want, err)
			}
		})
	}
	if requests := fake.total.Load(); requests != 0 {
		t.Fatalf("option errors must be reported before any request, got %d requests", requests)
	}

	// Webhook URLs often carry a secret token; the error must not print it.
	err := runWatch([]string{"--base-url", fake.URL(), "--symbol", "eurusd", "--condition", "price > 1", "--webhook", "hooks.example.com/T0K3N-SECRET"}, io.Discard, io.Discard)
	if err == nil || strings.Contains(err.Error(), "T0K3N-SECRET") {
		t.Fatalf("expected an error that hides the webhook value, got %v", err)
	}
}

func TestWatchRSIUnmovedPriceIsNeutral(t *testing.T) {
	bars := make([]dukascopy.Bar, 120)
	for i := range bars {
		bars[i].Close = 1.0845
	}
	for _, condition := range []string{"rsi > 70", "rsi < 30"} {
		evaluator, err := parseWatchCondition(condition)
		if err != nil {
			t.Fatal(err)
		}
		if triggered, value, _ := evalBars(evaluator, bars); triggered || value != 50 {
			t.Errorf("%s on an unmoved price: triggered=%t value=%v, want no alert and 50", condition, triggered, value)
		}
	}
	if _, err := parseWatchCondition("rsi:100001 > 70"); err == nil {
		t.Error("expected an error for an RSI period above the limit")
	}
}

func TestWatchRSIOnTheThreshold(t *testing.T) {
	// The gains add up to 27 and the losses to 63: RSI(14) is exactly 30.
	on := make([]dukascopy.Bar, 15)
	for i := range on {
		on[i].Close = 100000
	}
	on[13].Close, on[14].Close = 100027, 99964
	below := append([]dukascopy.Bar(nil), on...)
	below[14].Close = 99963.99
	above := append([]dukascopy.Bar(nil), on...)
	above[14].Close = 99964.01

	for _, tc := range []struct {
		operator         string
		on, below, above bool
	}{
		{"<", false, true, false},
		{"<=", true, true, false},
		{"==", true, false, false},
		{">=", true, false, true},
		{">", false, false, true},
	} {
		evaluator, err := parseWatchCondition("rsi " + tc.operator + " 30")
		if err != nil {
			t.Fatal(err)
		}
		for _, side := range []struct {
			name string
			bars []dukascopy.Bar
			want bool
		}{{"on", on, tc.on}, {"below", below, tc.below}, {"above", above, tc.above}} {
			if got, value, _ := evalBars(evaluator, side.bars); got != side.want {
				t.Errorf("rsi %s 30, %s the threshold: triggered=%t (value %v), want %t", tc.operator, side.name, got, value, side.want)
			}
		}
	}

	// Prices are compared as they are.
	evaluator, err := parseWatchCondition("price < 30")
	if err != nil {
		t.Fatal(err)
	}
	if got, _, _ := evalBars(evaluator, []dukascopy.Bar{{Close: math.Nextafter(30, 0)}}); !got {
		t.Error("price < 30 must hold just below 30")
	}
}

func TestWatchRSIMissingCloseIsNotReady(t *testing.T) {
	bars := []dukascopy.Bar{{Close: 1}, {Close: 2}, {Close: 3}, {Close: math.NaN()}, {Close: 4}, {Close: 5}, {Close: 6}}
	evaluator, err := parseWatchCondition("rsi:2 == 50")
	if err != nil {
		t.Fatal(err)
	}
	if result := evaluator.Evaluate(samplesFromBars(bars)); result.ready || result.triggered {
		t.Errorf("ready=%t triggered=%t value=%v, want no value", result.ready, result.triggered, result.value)
	}
}
