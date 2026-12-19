package streaming_test

import (
	"fmt"
	"time"

	"github.com/Nosvemos/dukascopy-go/pkg/dukascopy"
	"github.com/Nosvemos/dukascopy-go/pkg/streaming"
)

func ExampleComputeMicrostructure() {
	start := time.Date(2024, 1, 2, 9, 0, 0, 0, time.UTC)
	previous := dukascopy.Tick{Time: start, Bid: 1.10000, Ask: 1.10010, BidVolume: 2, AskVolume: 1}
	current := dukascopy.Tick{Time: start.Add(500 * time.Millisecond), Bid: 1.10020, Ask: 1.10030, BidVolume: 3, AskVolume: 1}

	m := streaming.ComputeMicrostructure(current, &previous)
	fmt.Printf("spread=%.5f mid=%.5f imbalance=%.2f velocity=%.5f/s\n", m.Spread, m.MidPrice, m.OrderFlowImbalance, m.PriceVelocity)
	// Output:
	// spread=0.00010 mid=1.10025 imbalance=0.50 velocity=0.00040/s
}
