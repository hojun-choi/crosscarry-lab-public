package binance

// A ticker sink receives the complete snapshot from an existing market
// data fetch. It lets other consumers reuse the response before filtering.
//
// Full-map row rules (deterministic):
//   - ALL symbols are included (no USDT/KR filtering); keys are the full
//     venue symbol (e.g. "BTCUSDT", "XRPBTC").
//   - a row whose bidPrice or askPrice fails to parse is SKIPPED (the same
//     rule the filtered path applies).
//   - bidQty/askQty absent or unparsable → 0 with the row KEPT.
//   - fetchedAtMs = the fetcher's existing PRE-request startTime (the same
//     value stamped on every filtered row's Time field).
//
// Spot and futures fetchers can run concurrently. Each fetch loads
// the sink once. Callbacks must avoid blocking I/O.

// BookTickerEntry is one symbol's parsed top-of-book row in the full
// unfiltered map handed to a BookTickerSink.
type BookTickerEntry struct {
	Bid, Ask, BidQty, AskQty float64
}

// BookTickerSink receives the full unfiltered bookTicker map captured by one
// fetch: product identifies the market (ProductSpot / ProductFutures), rows is
// owned by the callee (the fetcher never touches it again), and fetchedAtMs is
// the fetch's pre-request startTime in Unix ms.
type BookTickerSink func(product Product, rows map[string]BookTickerEntry, fetchedAtMs int64)

// SetBookTickerSink installs (or clears, with nil) the book-ticker sink.
// Safe to call concurrently with in-flight fetches (atomic swap); in-flight
// fetches that already loaded the previous sink finish with it.
func (c *Client) SetBookTickerSink(s BookTickerSink) {
	if s == nil {
		c.bookTickerSink.Store((*BookTickerSink)(nil))
		return
	}
	c.bookTickerSink.Store(&s)
}

// LoadBookTickerSink returns the currently installed sink (nil when unset).
// Called exactly once per fetch.
func (c *Client) LoadBookTickerSink() BookTickerSink {
	p := c.bookTickerSink.Load()
	if p == nil {
		return nil
	}
	return *p
}
