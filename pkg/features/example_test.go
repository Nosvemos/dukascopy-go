package features_test

import (
	"fmt"
	"time"

	"github.com/Nosvemos/dukascopy-go/pkg/dukascopy"
	"github.com/Nosvemos/dukascopy-go/pkg/features"
)

func ExampleComputeSMA() {
	closes := []float64{1.10, 1.12, 1.11, 1.13, 1.15}
	for i, v := range features.ComputeSMA(closes, 3) {
		fmt.Printf("bar %d: %.4f\n", i, v)
	}
	// Warm-up rows are NaN instead of being back-filled.

	// Output:
	// bar 0: NaN
	// bar 1: NaN
	// bar 2: 1.1100
	// bar 3: 1.1200
	// bar 4: 1.1300
}

func ExampleComputeBarFeatures() {
	start := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	closes := []float64{1.1000, 1.1010, 1.1005, 1.1020, 1.1030, 1.1025}
	bars := make([]dukascopy.Bar, len(closes))
	for i, c := range closes {
		bars[i] = dukascopy.Bar{
			Time:   start.Add(time.Duration(i) * time.Minute),
			Open:   c - 0.0005,
			High:   c + 0.0010,
			Low:    c - 0.0010,
			Close:  c,
			Volume: 100,
		}
	}

	specs, err := features.ParseFeatureSpecs("returns:pct,sma:3,rsi:3")
	if err != nil {
		panic(err)
	}
	columns, rows, err := features.ComputeBarFeatures(bars, specs)
	if err != nil {
		panic(err)
	}

	fmt.Println(columns)
	last := rows[len(rows)-1]
	fmt.Printf("last bar: pct=%.5f sma=%.5f rsi=%.2f\n", last[0], last[1], last[2])
	// Output:
	// [pct_returns sma_3 rsi_3]
	// last bar: pct=-0.00045 sma=1.10250 rsi=71.11
}
