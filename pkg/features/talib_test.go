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
