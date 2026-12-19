// Package csvout writes and reads the datasets produced by dukascopy-go.
//
// Bars and ticks from package dukascopy can be written as CSV (optionally
// gzip-compressed), Parquet, Apache Arrow IPC or JSON Lines, with a choice of
// column profiles (simple, full bid/ask, fused with spread) or an explicit
// column list ([ParseBarColumns], [ParseTickColumns]). Writes through the
// *Atomic helpers go to a temporary file that is renamed into place, so an
// interrupted run never leaves a half-written dataset behind.
//
// The package also contains the pieces used for incremental updates and
// integrity checks: reading existing files back ([ReadBarsFromCSV]),
// resuming and merging partial downloads, extracting time ranges, removing
// duplicate rows, and recognising expected market-closure gaps (weekends and
// holidays) per market profile.
package csvout
