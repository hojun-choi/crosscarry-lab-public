// Package binance is the shared Binance HTTP transport core. One credential-bearing
// *Client instance per process backs both the public market-data read path
// (public calls + the BookTickerSink read path) and the account/order mutation
// path, so reads and mutations share exactly one credentials / server-time /
// cooldown context.
//
// This package owns: request construction and the public Do/DoJSON path
// (fail-closed for Signed/Mutation specs), the signed/public execution path
// (PublicCall / APIKeyCall / SignedCall / FuturesSigned* / execute — the
// cooldown-gated transport with unbounded 2xx body reads), the ServerTimeSync
// offset cache (spot + futures), the pure signing helpers, the observe-only
// BudgetOwner, non-2xx classification/response parsing, and the
// BookTickerEntry/BookTickerSink seam. Sentinel error texts keep their
// "binancehttp:" prefix for compatibility.
//
// Import surface: stdlib + internal/platform/exchange/cooldown only.
package binance
