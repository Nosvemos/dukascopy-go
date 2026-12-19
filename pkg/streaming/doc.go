// Package streaming publishes market data to message brokers and computes
// per-tick quote metrics.
//
// [RedisPublisher] writes to Redis Pub/Sub channels or Redis Streams (XADD)
// and [NATSPublisher] publishes to NATS subjects. Both speak the wire
// protocol directly, so no client library is needed.
//
// [ComputeMicrostructure] derives spread, mid price, depth imbalance and
// related metrics from consecutive top-of-book ticks; see
// [MicrostructureMetrics] for what each field measures.
package streaming
