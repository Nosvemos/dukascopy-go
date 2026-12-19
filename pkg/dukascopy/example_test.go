package dukascopy_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/Nosvemos/dukascopy-go/pkg/dukascopy"
)

// Download one day of 1-minute EURUSD bid bars.
func ExampleClient_Download() {
	client, err := dukascopy.NewClient("https://jetta.dukascopy.com", 30*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	client.WithRetries(3).WithBackoff(500 * time.Millisecond)

	result, err := client.Download(context.Background(), dukascopy.DownloadRequest{
		Symbol:      "EURUSD",
		Granularity: dukascopy.GranularityM1,
		Side:        dukascopy.PriceSideBid,
		From:        time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC),
		To:          time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, bar := range result.Bars[:3] {
		fmt.Println(bar.Time.Format(time.RFC3339), bar.Open, bar.High, bar.Low, bar.Close)
	}
}

func ExampleResolveInstrument() {
	instrument, err := dukascopy.ResolveInstrument(dukascopy.DefaultInstruments, "eur/usd")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(instrument.Name, instrument.PriceScale)
	// Output:
	// EUR/USD 5
}

// Build 3-tick bars from raw quotes.
func ExampleSampleTicksToCustomBars() {
	start := time.Date(2024, 1, 2, 9, 0, 0, 0, time.UTC)
	bids := []float64{1.1000, 1.1004, 1.0998, 1.1001, 1.1006, 1.1003}
	ticks := make([]dukascopy.Tick, len(bids))
	for i, bid := range bids {
		ticks[i] = dukascopy.Tick{
			Time:      start.Add(time.Duration(i) * time.Second),
			Bid:       bid,
			Ask:       bid + 0.0001,
			BidVolume: 1,
			AskVolume: 1,
		}
	}

	bars, err := dukascopy.SampleTicksToCustomBars(ticks, dukascopy.BarTypeTick, 3, dukascopy.PriceSideBid)
	if err != nil {
		log.Fatal(err)
	}
	for _, bar := range bars {
		fmt.Printf("%s O=%.4f H=%.4f L=%.4f C=%.4f\n", bar.Time.Format("15:04:05"), bar.Open, bar.High, bar.Low, bar.Close)
	}
	// Output:
	// 09:00:00 O=1.1000 H=1.1004 L=1.0998 C=1.0998
	// 09:00:03 O=1.1001 H=1.1006 L=1.1001 C=1.1003
}
