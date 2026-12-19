// Package dukascopy downloads and decodes historical market data from
// Dukascopy: tick quotes and OHLCV bars for forex, metals, crypto, indices,
// commodities and stocks.
//
// The main entry point is [Client]. Create one with [NewClient], optionally
// tune it with the With* methods (retries, backoff, rate limit, progress
// reporting, proxies), then call [Client.Download] with a [DownloadRequest]:
//
//	client, err := dukascopy.NewClient("https://jetta.dukascopy.com", 30*time.Second)
//	if err != nil {
//		return err
//	}
//	result, err := client.Download(ctx, dukascopy.DownloadRequest{
//		Symbol:      "EURUSD",
//		Granularity: dukascopy.GranularityM1,
//		Side:        dukascopy.PriceSideBid,
//		From:        time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC),
//		To:          time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC),
//	})
//
// Requests cover the half-open range [From, To). Bars are returned in
// [DownloadResult.Bars] and ticks in [DownloadResult.Ticks], depending on
// [DownloadResult.Kind].
//
// The package also offers building blocks that work on data you already
// have: decoding of raw .bi5 files ([DecodeTicksBi5], [DecodeBarsBi5]),
// time-based aggregation ([AggregateBars], [AggregateTicksToBars]),
// information-driven sampling into tick, volume and dollar bars
// ([SampleTicksToCustomBars]) and rolling-median outlier scrubbing
// ([CleanTickOutliers], [CleanBarOutliers]).
//
// This package is not affiliated with Dukascopy Bank SA.
package dukascopy
