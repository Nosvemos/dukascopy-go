// Package features computes technical indicators and quant features over
// OHLCV bars: returns, SMA, EMA, RSI, MACD, ATR, Bollinger Bands, VWAP, OBV
// and Garman-Klass / Parkinson volatility.
//
// Every Compute* function takes plain float64 slices and returns a slice of
// the same length. Rows inside an indicator's warm-up period are NaN and are
// never back-filled, and no value is computed from later bars, so the output
// is free of look-ahead bias and safe to use as model input.
//
// To compute several features at once from a feature string such as
// "returns:log,rsi:14,ema:50,macd:12:26:9", parse it with [ParseFeatureSpecs]
// and pass the specs to [ComputeBarFeatures].
package features
