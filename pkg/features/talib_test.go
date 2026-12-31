package features

import (
	"math"
	"strconv"
	"testing"
)

func TestRSIUnmovedPriceIsNeutral(t *testing.T) {
	closes := []float64{1.0845, 1.0845, 1.0845, 1.0845, 1.0845, 1.0850}
	assertSeries(t, "rsi3", ComputeRSI(closes, 3), []float64{nan(), nan(), nan(), 50, 50, 100})
	assertSeries(t, "rsi1", ComputeRSI([]float64{2, 3, 3, 1}, 1), []float64{nan(), 100, 50, 0})
}

func TestBollingerCollapsesOnFlatPrices(t *testing.T) {
	// A jump leaves the window, then the price stands still: no width is left.
	closes := []float64{90000, 125000.5, 88000.3, 131000.1, 90000, 125000.5, 88000.3, 131000.1}
	for i := 0; i < 40; i++ {
		closes = append(closes, 130973)
	}
	upper, _, lower := ComputeBollingerBands(closes, 20, 2)
	for i := 27; i < len(closes); i++ {
		if width := upper[i] - lower[i]; math.Abs(width) > 1e-6 {
			t.Errorf("row %d: band width %g on a flat price", i, width)
		}
	}
}

func TestVWAPBeforeFirstVolume(t *testing.T) {
	prices := []float64{9, 12, 10, 20}
	got := ComputeVWAP(prices, prices, prices, []float64{0, 0, 2, 2})
	assertSeries(t, "vwap", got, []float64{9, 12, 10, 15})
}

func TestPeriodLimits(t *testing.T) {
	over, overBB := strconv.Itoa(MaxPeriod+1), strconv.Itoa(MaxBollingerPeriod+1)
	for _, raw := range []string{
		"sma:" + over, "ema:" + over, "rsi:" + over, "atr:" + over, "bollinger:" + overBB,
		"macd:" + over, "macd:12:" + over, "macd:12:26:" + over,
		"bollinger:20:inf", "bollinger:20:nan",
	} {
		if _, err := ParseFeatureSpecs(raw); err == nil {
			t.Errorf("ParseFeatureSpecs(%q) accepted a period above the limit", raw)
		}
	}
	if _, err := ParseFeatureSpecs("sma:" + strconv.Itoa(MaxPeriod) + ",bollinger:" + strconv.Itoa(MaxBollingerPeriod)); err != nil {
		t.Errorf("longest periods rejected: %v", err)
	}
}

func TestMissingInputGivesNoValue(t *testing.T) {
	const missing = 6
	for _, period := range []int{1, 2, 5} {
		for _, bad := range []float64{math.NaN(), math.Inf(1)} {
			prices := []float64{1, 3, 2, 5, 4, 6, bad, 7, 9, 8, 11, 10}
			volumes := make([]float64, len(prices))
			for i := range volumes {
				volumes[i] = 1
			}
			whole := []float64{1, 3, 2, 5, 4, 6, 7, 7, 9, 8, 11, 10}
			macd, signal, hist := ComputeMACD(prices, period, period+1, 1)
			upper, mid, lower := ComputeBollingerBands(prices, period, 2)
			for name, series := range map[string][]float64{
				"sma": ComputeSMA(prices, period), "ema": ComputeEMA(prices, period), "rsi": ComputeRSI(prices, period),
				"macd": macd, "macd signal": signal, "macd hist": hist,
				"bollinger upper": upper, "bollinger mid": mid, "bollinger lower": lower,
				"atr high": ComputeATR(prices, whole, whole, period), "atr low": ComputeATR(whole, prices, whole, period),
				"vwap high": ComputeVWAP(prices, whole, whole, volumes), "vwap low": ComputeVWAP(whole, prices, whole, volumes),
				"vwap close": ComputeVWAP(whole, whole, prices, volumes),
				// The true range uses the close of the previous bar.
				"atr close": ComputeATR(whole, whole, prices, period)[1:],
			} {
				for i := missing; i < len(series); i++ {
					if !math.IsNaN(series[i]) {
						t.Errorf("%s, period %d, input %v: row %d is %v, want NaN", name, period, bad, i, series[i])
					}
				}
			}
		}
	}
	assertSeries(t, "rsi2", ComputeRSI([]float64{1, 2, 3, nan(), 4, 5, 6}, 2), []float64{nan(), nan(), 100, nan(), nan(), nan(), nan()})
	assertSeries(t, "atr2", ComputeATR([]float64{2, 4, 5, 9}, []float64{1, 2, 4, 7}, []float64{2, 3, nan(), 8}, 2), []float64{nan(), 1.5, 1.75, nan()})
}
