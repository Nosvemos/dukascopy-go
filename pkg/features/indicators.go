package features

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	talib "ta-lib.github.io/go"

	"github.com/Nosvemos/dukascopy-go/pkg/dukascopy"
)

// MaxPeriod is the longest period of SMA, EMA, RSI, ATR and MACD, and
// MaxBollingerPeriod that of Bollinger Bands. The Compute functions return only
// NaN above it.
const (
	MaxPeriod          = 100_000
	MaxBollingerPeriod = 10_000
)

// maxStdDev only keeps out values TA-Lib refuses, infinity among them.
const maxStdDev = 1e37

// core is shared by all calls: nothing changes its settings after this.
var core = talib.NewCore()

// FeatureType defines the category/algorithm of technical feature or indicator.
type FeatureType string

// Supported features. Output columns get their own names from the spec
// (for example sma_20, rsi_14 or vol_parkinson_20); see ParseFeatureSpecs.
const (
	FeatureLogReturns     FeatureType = "returns_log"
	FeaturePctReturns     FeatureType = "returns_pct"
	FeatureSMA            FeatureType = "sma"
	FeatureEMA            FeatureType = "ema"
	FeatureRSI            FeatureType = "rsi"
	FeatureATR            FeatureType = "atr"
	FeatureMACD           FeatureType = "macd"
	FeatureBollinger      FeatureType = "bollinger"
	FeatureVWAP           FeatureType = "vwap"
	FeatureOBV            FeatureType = "obv"
	FeatureGarmanKlassVol FeatureType = "volatility_garman_klass"
	FeatureParkinsonVol   FeatureType = "volatility_parkinson"
)

// FeatureSpec represents a parsed requested feature with its parameters.
type FeatureSpec struct {
	Type   FeatureType
	Param1 int     // e.g. period (14, 20)
	Param2 int     // e.g. slow period (26)
	Param3 int     // e.g. signal period (9)
	ParamF float64 // e.g. std dev (2.0)
	Name   string  // Output column name (e.g. "rsi_14", "ema_50", "log_returns")
}

// ParseFeatureSpecs parses a comma-separated feature string.
//
// It returns an error when two requested features would produce the same
// output column name (for example "rsi" and "rsi:14", or "macd:12:26:9" and
// "macd:5:35:9", which both produce "macd_signal_9").
//
// Examples:
// - "returns:log,rsi:14,ema:20,ema:50,atr:14,volatility:garman-klass,vwap"
// - "sma:20,bollinger:20:2,macd:12:26:9,obv"
func ParseFeatureSpecs(raw string) ([]FeatureSpec, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	tokens := strings.Split(raw, ",")
	specs := make([]FeatureSpec, 0, len(tokens))
	seen := make(map[string]string, len(tokens)) // output column name -> token that produced it

	for _, token := range tokens {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		before := len(specs)

		parts := strings.Split(token, ":")
		key := strings.ToLower(strings.TrimSpace(parts[0]))

		switch key {
		case "returns", "return":
			mode := "log"
			if len(parts) > 1 {
				mode = strings.ToLower(strings.TrimSpace(parts[1]))
			}
			if mode == "pct" || mode == "percent" {
				specs = append(specs, FeatureSpec{Type: FeaturePctReturns, Name: "pct_returns"})
			} else {
				specs = append(specs, FeatureSpec{Type: FeatureLogReturns, Name: "log_returns"})
			}

		case "sma":
			period := 14
			if len(parts) > 1 {
				p, err := strconv.Atoi(strings.TrimSpace(parts[1]))
				if err != nil || p <= 0 || p > MaxPeriod {
					return nil, fmt.Errorf("invalid SMA period in %q", token)
				}
				period = p
			}
			specs = append(specs, FeatureSpec{Type: FeatureSMA, Param1: period, Name: fmt.Sprintf("sma_%d", period)})

		case "ema":
			period := 14
			if len(parts) > 1 {
				p, err := strconv.Atoi(strings.TrimSpace(parts[1]))
				if err != nil || p <= 0 || p > MaxPeriod {
					return nil, fmt.Errorf("invalid EMA period in %q", token)
				}
				period = p
			}
			specs = append(specs, FeatureSpec{Type: FeatureEMA, Param1: period, Name: fmt.Sprintf("ema_%d", period)})

		case "rsi":
			period := 14
			if len(parts) > 1 {
				p, err := strconv.Atoi(strings.TrimSpace(parts[1]))
				if err != nil || p <= 0 || p > MaxPeriod {
					return nil, fmt.Errorf("invalid RSI period in %q", token)
				}
				period = p
			}
			specs = append(specs, FeatureSpec{Type: FeatureRSI, Param1: period, Name: fmt.Sprintf("rsi_%d", period)})

		case "atr":
			period := 14
			if len(parts) > 1 {
				p, err := strconv.Atoi(strings.TrimSpace(parts[1]))
				if err != nil || p <= 0 || p > MaxPeriod {
					return nil, fmt.Errorf("invalid ATR period in %q", token)
				}
				period = p
			}
			specs = append(specs, FeatureSpec{Type: FeatureATR, Param1: period, Name: fmt.Sprintf("atr_%d", period)})

		case "vwap":
			specs = append(specs, FeatureSpec{Type: FeatureVWAP, Name: "vwap"})

		case "obv":
			specs = append(specs, FeatureSpec{Type: FeatureOBV, Name: "obv"})

		case "volatility", "vol":
			algo := "garman-klass"
			window := 14
			if len(parts) > 1 {
				algo = strings.ToLower(strings.TrimSpace(parts[1]))
				if !strings.Contains(algo, "parkinson") && !strings.Contains(algo, "garman") {
					return nil, fmt.Errorf("unknown volatility algorithm %q (supported: garman-klass, parkinson)", parts[1])
				}
			}
			if len(parts) > 2 {
				w, err := strconv.Atoi(strings.TrimSpace(parts[2]))
				if err != nil || w <= 0 {
					return nil, fmt.Errorf("invalid volatility window %q in %q", parts[2], token)
				}
				window = w
			}

			if strings.Contains(algo, "parkinson") {
				specs = append(specs, FeatureSpec{Type: FeatureParkinsonVol, Param1: window, Name: fmt.Sprintf("vol_parkinson_%d", window)})
			} else {
				specs = append(specs, FeatureSpec{Type: FeatureGarmanKlassVol, Param1: window, Name: fmt.Sprintf("vol_garman_klass_%d", window)})
			}

		case "macd":
			fast := 12
			slow := 26
			signal := 9
			if len(parts) > 1 {
				f, err := strconv.Atoi(strings.TrimSpace(parts[1]))
				if err != nil || f <= 0 || f > MaxPeriod {
					return nil, fmt.Errorf("invalid macd fast period %q in %q", parts[1], token)
				}
				fast = f
			}
			if len(parts) > 2 {
				s, err := strconv.Atoi(strings.TrimSpace(parts[2]))
				if err != nil || s <= 0 || s > MaxPeriod {
					return nil, fmt.Errorf("invalid macd slow period %q in %q", parts[2], token)
				}
				slow = s
			}
			if len(parts) > 3 {
				sig, err := strconv.Atoi(strings.TrimSpace(parts[3]))
				if err != nil || sig <= 0 || sig > MaxPeriod {
					return nil, fmt.Errorf("invalid macd signal period %q in %q", parts[3], token)
				}
				signal = sig
			}
			specs = append(specs,
				FeatureSpec{Type: FeatureMACD, Param1: fast, Param2: slow, Param3: signal, Name: fmt.Sprintf("macd_%d_%d", fast, slow)},
				FeatureSpec{Type: FeatureMACD, Param1: fast, Param2: slow, Param3: signal, Name: fmt.Sprintf("macd_signal_%d", signal)},
				FeatureSpec{Type: FeatureMACD, Param1: fast, Param2: slow, Param3: signal, Name: fmt.Sprintf("macd_hist_%d_%d_%d", fast, slow, signal)},
			)

		case "bollinger", "bb":
			period := 20
			stdDev := 2.0
			if len(parts) > 1 {
				p, err := strconv.Atoi(strings.TrimSpace(parts[1]))
				if err != nil || p <= 0 || p > MaxBollingerPeriod {
					return nil, fmt.Errorf("invalid bollinger period %q in %q", parts[1], token)
				}
				period = p
			}
			if len(parts) > 2 {
				s, err := strconv.ParseFloat(strings.TrimSpace(parts[2]), 64)
				if err != nil || !(s > 0 && s <= maxStdDev) {
					return nil, fmt.Errorf("invalid bollinger std_dev %q in %q", parts[2], token)
				}
				stdDev = s
			}
			specs = append(specs,
				FeatureSpec{Type: FeatureBollinger, Param1: period, ParamF: stdDev, Name: fmt.Sprintf("bb_upper_%d", period)},
				FeatureSpec{Type: FeatureBollinger, Param1: period, ParamF: stdDev, Name: fmt.Sprintf("bb_mid_%d", period)},
				FeatureSpec{Type: FeatureBollinger, Param1: period, ParamF: stdDev, Name: fmt.Sprintf("bb_lower_%d", period)},
			)

		default:
			return nil, fmt.Errorf("unknown feature/indicator %q", token)
		}

		for _, spec := range specs[before:] {
			if prev, dup := seen[spec.Name]; dup {
				if prev == token {
					return nil, fmt.Errorf("duplicate feature %q: output column %q would be written twice", token, spec.Name)
				}
				return nil, fmt.Errorf("features %q and %q both produce output column %q; remove one of them", prev, token, spec.Name)
			}
			seen[spec.Name] = token
		}
	}

	return specs, nil
}

// ComputeBarFeatures computes all requested features across the bars slice and returns
// the column names and a slice of feature rows corresponding to each bar.
//
// MACD and Bollinger Bands each produce three columns. ParseFeatureSpecs emits
// three consecutive specs for them (line/signal/histogram and upper/mid/lower);
// those companions are consumed together. A MACD or Bollinger spec that is not
// followed by its two companions (same Type and parameters) still yields all
// three columns: the spec's own Name is used for the first column and the
// default names (as generated by ParseFeatureSpecs) for the missing ones.
//
// Rows inside an indicator's warm-up period hold NaN (see the individual
// Compute* functions). An error is returned for an unknown feature type or
// when two columns would get the same name.
func ComputeBarFeatures(bars []dukascopy.Bar, specs []FeatureSpec) ([]string, [][]float64, error) {
	n := len(bars)
	if n == 0 || len(specs) == 0 {
		return nil, nil, nil
	}

	opens := make([]float64, n)
	highs := make([]float64, n)
	lows := make([]float64, n)
	closes := make([]float64, n)
	volumes := make([]float64, n)

	for i := 0; i < n; i++ {
		opens[i] = bars[i].Open
		highs[i] = bars[i].High
		lows[i] = bars[i].Low
		closes[i] = bars[i].Close
		volumes[i] = bars[i].Volume
	}

	colNames := make([]string, 0, len(specs))
	colData := make([][]float64, 0, len(specs))

	for i := 0; i < len(specs); i++ {
		spec := specs[i]
		switch spec.Type {
		case FeatureLogReturns:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeLogReturns(closes))

		case FeaturePctReturns:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputePctReturns(closes))

		case FeatureSMA:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeSMA(closes, spec.Param1))

		case FeatureEMA:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeEMA(closes, spec.Param1))

		case FeatureRSI:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeRSI(closes, spec.Param1))

		case FeatureATR:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeATR(highs, lows, closes, spec.Param1))

		case FeatureVWAP:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeVWAP(highs, lows, closes, volumes))

		case FeatureOBV:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeOBV(closes, volumes))

		case FeatureGarmanKlassVol:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeGarmanKlassVolatility(opens, highs, lows, closes, spec.Param1))

		case FeatureParkinsonVol:
			colNames = append(colNames, spec.Name)
			colData = append(colData, ComputeParkinsonVolatility(highs, lows, spec.Param1))

		case FeatureMACD:
			macd, signal, hist := ComputeMACD(closes, spec.Param1, spec.Param2, spec.Param3)
			names, consumed := groupNames(specs, i, [3]string{
				fmt.Sprintf("macd_%d_%d", spec.Param1, spec.Param2),
				fmt.Sprintf("macd_signal_%d", spec.Param3),
				fmt.Sprintf("macd_hist_%d_%d_%d", spec.Param1, spec.Param2, spec.Param3),
			})
			colNames = append(colNames, names[0], names[1], names[2])
			colData = append(colData, macd, signal, hist)
			i += consumed - 1 // skip the companion signal and hist specs

		case FeatureBollinger:
			upper, mid, lower := ComputeBollingerBands(closes, spec.Param1, spec.ParamF)
			names, consumed := groupNames(specs, i, [3]string{
				fmt.Sprintf("bb_upper_%d", spec.Param1),
				fmt.Sprintf("bb_mid_%d", spec.Param1),
				fmt.Sprintf("bb_lower_%d", spec.Param1),
			})
			colNames = append(colNames, names[0], names[1], names[2])
			colData = append(colData, upper, mid, lower)
			i += consumed - 1 // skip the companion mid and lower specs

		default:
			return nil, nil, fmt.Errorf("unsupported feature type %q", spec.Type)
		}
	}

	seen := make(map[string]struct{}, len(colNames))
	for _, name := range colNames {
		if _, dup := seen[name]; dup {
			return nil, nil, fmt.Errorf("duplicate feature column %q", name)
		}
		seen[name] = struct{}{}
	}

	// Transpose colData into rows (n rows × len(colNames) columns)
	rows := make([][]float64, n)
	numCols := len(colNames)
	for r := 0; r < n; r++ {
		row := make([]float64, numCols)
		for c := 0; c < numCols; c++ {
			row[c] = colData[c][r]
		}
		rows[r] = row
	}

	return colNames, rows, nil
}

// ComputeLogReturns calculates log returns: ln(Close_t / Close_{t-1}).
func ComputeLogReturns(closes []float64) []float64 {
	n := len(closes)
	out := make([]float64, n)
	if n == 0 {
		return out
	}
	out[0] = 0
	for i := 1; i < n; i++ {
		if closes[i-1] > 0 && closes[i] > 0 {
			out[i] = math.Log(closes[i] / closes[i-1])
		}
	}
	return out
}

// ComputePctReturns calculates percent returns: (Close_t - Close_{t-1}) / Close_{t-1}.
func ComputePctReturns(closes []float64) []float64 {
	n := len(closes)
	out := make([]float64, n)
	if n == 0 {
		return out
	}
	out[0] = 0
	for i := 1; i < n; i++ {
		if closes[i-1] != 0 {
			out[i] = (closes[i] - closes[i-1]) / closes[i-1]
		}
	}
	return out
}

// groupNames returns the three output column names for a three-column
// indicator (MACD, Bollinger) whose first spec is specs[i], and how many specs
// of the group were present (1..3). Companion specs are the ones immediately
// following specs[i] with the same Type and parameters. Missing or empty names
// fall back to defaults.
func groupNames(specs []FeatureSpec, i int, defaults [3]string) ([3]string, int) {
	names := defaults
	first := specs[i]
	consumed := 1
	for k := 1; k < 3 && i+k < len(specs); k++ {
		next := specs[i+k]
		if next.Type != first.Type || next.Param1 != first.Param1 || next.Param2 != first.Param2 ||
			next.Param3 != first.Param3 || next.ParamF != first.ParamF {
			break
		}
		if next.Name != "" {
			names[k] = next.Name
		}
		consumed++
	}
	if first.Name != "" {
		names[0] = first.Name
	}
	return names, consumed
}

// nanSlice returns a slice of n NaN values.
func nanSlice(n int) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = math.NaN()
	}
	return out
}

// align moves the values TA-Lib wrote from out[0] on to the bars they belong
// to, and sets the warm-up rows before them to NaN. All rows are NaN when the
// call failed or had too few bars.
func align(out []float64, r talib.OutRange, err error) {
	begin := r.BegIdx
	if err != nil || r.NBElement == 0 {
		begin = len(out)
	}
	copy(out[begin:], out)
	for i := 0; i < begin; i++ {
		out[i] = math.NaN()
	}
}

// blankFromMissing sets out to NaN from the first missing (NaN or infinite)
// input on. TA-Lib does not define its results after one, and some look valid.
func blankFromMissing(out, in []float64) {
	for i, v := range in {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			for ; i < len(out); i++ {
				out[i] = math.NaN()
			}
			return
		}
	}
}

// ComputeSMA calculates the Simple Moving Average over period:
// out[i] = mean(values[i-period+1 .. i]).
//
// Rows before a full window exists (i < period-1) are NaN, as is every row
// when period <= 0. Values are never back-filled from later bars. Every row
// from a missing value on is NaN.
func ComputeSMA(values []float64, period int) []float64 {
	n := len(values)
	if n == 0 || period <= 0 {
		return nanSlice(n)
	}
	out := make([]float64, n)
	r, err := core.SMA(0, n-1, values, period, out)
	align(out, r, err)
	blankFromMissing(out, values)
	return out
}

// ComputeEMA calculates the Exponential Moving Average over period with
// smoothing factor alpha = 2 / (period + 1).
//
// The EMA is seeded with the SMA of the first period values: out[s] =
// mean(values[f .. s]) where f is the first non-NaN input index and
// s = f + period - 1; afterwards out[i] = alpha*values[i] + (1-alpha)*out[i-1].
// Rows before the seed are NaN, as is every row when period <= 0. Skipping a
// leading NaN run lets the EMA be applied to another warm-up-padded series
// (MACD signal line). Every row from a later missing value on is NaN.
func ComputeEMA(values []float64, period int) []float64 {
	n := len(values)
	first := 0
	for first < n && math.IsNaN(values[first]) {
		first++
	}
	out := nanSlice(n)
	if first == n || period <= 0 {
		return out
	}
	r, err := core.EMA(0, n-first-1, values[first:], period, out[first:])
	align(out[first:], r, err)
	blankFromMissing(out[first:], values[first:])
	return out
}

// ComputeRSI calculates Wilder's Relative Strength Index over period.
//
// The first value is at index period: average gain and loss are the simple
// means of the first period close-to-close changes. Later averages use
// Wilder smoothing: avg = (prev*(period-1) + current) / period.
// RSI = 100 * avgGain / (avgGain + avgLoss), and the neutral 50 while no close
// has changed.
// Rows before index period are NaN (all rows when len(closes) <= period or
// period <= 0); they are never back-filled from later bars. Every row from a
// missing close on is NaN.
func ComputeRSI(closes []float64, period int) []float64 {
	n := len(closes)
	if n == 0 || period <= 0 {
		return nanSlice(n)
	}
	out := make([]float64, n)
	if period == 1 { // TA-Lib starts at 2; with one change RSI is all or nothing.
		out[0] = math.NaN()
		for i := 1; i < n; i++ {
			switch {
			case closes[i] > closes[i-1]:
				out[i] = 100
			case closes[i] < closes[i-1]:
				out[i] = 0
			default:
				out[i] = 50
			}
		}
	} else {
		r, err := core.RSI(0, n-1, closes, period, out)
		align(out, r, err)
	}
	blankFromMissing(out, closes)
	return out
}

// ComputeATR calculates Wilder's Average True Range over period.
//
// True range is TR[0] = high[0]-low[0] and, for i >= 1,
// TR[i] = max(high-low, |high-prevClose|, |low-prevClose|). The first ATR is
// at index period-1 and equals mean(TR[0 .. period-1]); afterwards
// ATR[i] = (ATR[i-1]*(period-1) + TR[i]) / period. Rows before index
// period-1 are NaN (all rows when len < period or period <= 0); they are
// never back-filled from later bars. Every row from a missing true range on is
// NaN.
func ComputeATR(highs, lows, closes []float64, period int) []float64 {
	n := len(closes)
	if n == 0 || period <= 0 {
		return nanSlice(n)
	}

	// TA-Lib's own ATR leaves out bar 0, which has no previous close.
	tr := make([]float64, n)
	tr[0] = highs[0] - lows[0]
	if n > 1 {
		if _, err := core.TRANGE(1, n-1, highs, lows, closes, tr[1:]); err != nil {
			return nanSlice(n)
		}
	}
	for i := 1; i < n; i++ {
		if math.IsNaN(highs[i]) || math.IsNaN(lows[i]) || math.IsNaN(closes[i-1]) {
			tr[i] = math.NaN() // TRANGE can still give a range without it.
		}
	}
	out := make([]float64, n)
	r, err := core.RMA(0, n-1, tr, period, out)
	align(out, r, err)
	blankFromMissing(out, tr)
	return out
}

// ComputeMACD calculates the MACD line, signal line, and histogram.
//
// macd = EMA(closes, fast) - EMA(closes, slow); signal = EMA(macd, signal)
// (seeded from the first non-NaN MACD value); hist = macd - signal. With the
// SMA-seeded EMA, the MACD line is NaN before index max(fast, slow)-1 and the
// signal line and histogram are NaN before index max(fast, slow)+signal-2.
func ComputeMACD(closes []float64, fast, slow, signal int) ([]float64, []float64, []float64) {
	fastEMA := ComputeEMA(closes, fast)
	slowEMA := ComputeEMA(closes, slow)

	n := len(closes)
	macd := make([]float64, n)
	for i := 0; i < n; i++ {
		macd[i] = fastEMA[i] - slowEMA[i] // NaN if either EMA is still warming up
	}

	signalLine := ComputeEMA(macd, signal)
	hist := make([]float64, n)
	for i := 0; i < n; i++ {
		hist[i] = macd[i] - signalLine[i]
	}

	return macd, signalLine, hist
}

// ComputeBollingerBands calculates Upper, Middle (SMA), and Lower Bollinger Bands.
//
// mid = SMA(closes, period); upper/lower = mid ± numStd * sigma, where sigma is
// the POPULATION standard deviation (divide by period, not period-1) of the
// same window. Rows before a full window are NaN, and so is every row from a
// missing close on.
func ComputeBollingerBands(closes []float64, period int, numStd float64) ([]float64, []float64, []float64) {
	n := len(closes)
	if n == 0 || period <= 0 {
		return nanSlice(n), nanSlice(n), nanSlice(n)
	}
	// TA-Lib starts at period 2; one close has no deviation.
	upper, mid, lower := slices.Clone(closes), slices.Clone(closes), slices.Clone(closes)
	if period > 1 {
		r, err := core.BBANDS(0, n-1, closes, period, numStd, numStd, talib.MATypeSMA, upper, mid, lower)
		align(upper, r, err)
		align(mid, r, err)
		align(lower, r, err)
	}
	blankFromMissing(upper, closes)
	blankFromMissing(mid, closes)
	blankFromMissing(lower, closes)
	return upper, mid, lower
}

// ComputeVWAP calculates Volume Weighted Average Price: sum(typical_price * volume) / sum(volume).
// Rows before the first volume hold the bar's typical price. Once there is
// volume, every row from a missing price on is NaN.
func ComputeVWAP(highs, lows, closes, volumes []float64) []float64 {
	n := len(closes)
	out := make([]float64, n)
	if n == 0 {
		return out
	}
	r, err := core.VWAP(0, n-1, highs, lows, closes, volumes, out)
	align(out, r, err)
	var cumVol float64
	missing := false
	for i := 0; i < n; i++ {
		typical := (highs[i] + lows[i] + closes[i]) / 3.0
		cumVol += volumes[i]
		traded := typical * volumes[i]
		missing = missing || math.IsNaN(traded) || math.IsInf(traded, 0)
		switch {
		case !(cumVol > 0):
			out[i] = typical
		case missing:
			out[i] = math.NaN()
		}
	}
	return out
}

// ComputeOBV calculates On-Balance Volume, starting from 0 on the first bar.
func ComputeOBV(closes, volumes []float64) []float64 {
	n := len(closes)
	out := make([]float64, n)
	if n == 0 {
		return out
	}
	fromZero := slices.Clone(volumes) // TA-Lib starts from the first bar's volume.
	fromZero[0] = 0
	r, err := core.OBV(0, n-1, closes, fromZero, out)
	align(out, r, err)
	return out
}

// ComputeGarmanKlassVolatility calculates the Garman-Klass volatility estimator over a rolling window.
// $\sigma^2 = \frac{1}{2} (\ln(H/L))^2 - (2\ln 2 - 1) (\ln(C/O))^2$
func ComputeGarmanKlassVolatility(opens, highs, lows, closes []float64, window int) []float64 {
	n := len(closes)
	out := make([]float64, n)
	if n == 0 || window <= 0 {
		return out
	}

	gkValues := make([]float64, n)
	const c = 2.0*math.Ln2 - 1.0 // ~0.386

	for i := 0; i < n; i++ {
		if opens[i] > 0 && highs[i] > 0 && lows[i] > 0 && closes[i] > 0 {
			hlRatio := math.Log(highs[i] / lows[i])
			coRatio := math.Log(closes[i] / opens[i])
			gkValues[i] = 0.5*hlRatio*hlRatio - c*coRatio*coRatio
		}
	}

	var sum float64
	for i := 0; i < n; i++ {
		sum += gkValues[i]
		if i >= window {
			sum -= gkValues[i-window]
		}
		count := i + 1
		if count > window {
			count = window
		}
		avg := sum / float64(count)
		if avg > 0 {
			out[i] = math.Sqrt(avg)
		}
	}

	return out
}

// ComputeParkinsonVolatility calculates the Parkinson volatility estimator over a rolling window.
// $\sigma^2 = \frac{(\ln(H/L))^2}{4 \ln 2}$
func ComputeParkinsonVolatility(highs, lows []float64, window int) []float64 {
	n := len(highs)
	out := make([]float64, n)
	if n == 0 || window <= 0 {
		return out
	}

	pvValues := make([]float64, n)
	const factor = 4.0 * math.Ln2 // ~2.7725887

	for i := 0; i < n; i++ {
		if highs[i] > 0 && lows[i] > 0 {
			hlRatio := math.Log(highs[i] / lows[i])
			pvValues[i] = (hlRatio * hlRatio) / factor
		}
	}

	var sum float64
	for i := 0; i < n; i++ {
		sum += pvValues[i]
		if i >= window {
			sum -= pvValues[i-window]
		}
		count := i + 1
		if count > window {
			count = window
		}
		avg := sum / float64(count)
		if avg > 0 {
			out[i] = math.Sqrt(avg)
		}
	}

	return out
}
