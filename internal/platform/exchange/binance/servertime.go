package binance

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Server-time sync sentinel errors. They guard the cache's refresh path; like the
// signing-helper errors they do not touch the runtime fail-closed sentinels.
var (
	// ErrNilClient is returned by a refresh when the sync was built with a nil
	// *Client. Failing fast (rather than panicking) keeps a misconfigured caller
	// from silently running on a never-updated zero offset.
	ErrNilClient = errors.New("binancehttp: server-time sync has no HTTP client")

	// ErrInvalidServerTime is returned when a server-time response carries a
	// non-positive serverTime. The cached offset is left unchanged.
	ErrInvalidServerTime = errors.New("binancehttp: server-time response has non-positive serverTime")

	// ErrServerTimeSampleTooSlow is returned when every sample of one refresh
	// took longer than the configured max round trip. A slow round trip cannot
	// produce an offset accurate enough to trust, so the sample is DISCARDED and
	// the previous offset is kept rather than being replaced by a worse one.
	ErrServerTimeSampleTooSlow = errors.New("binancehttp: server-time samples exceeded the max round trip")
)

// ServerTimeSync is the Binance server-time offset cache. Fetching /api/v3/time
// or /fapi/v1/time on every signed request to correct local clock drift is too
// costly, so the offsets are refreshed in the BACKGROUND on a ~15s ticker and
// cached in atomics; the getters never issue a live HTTP call — many concurrent
// callers read a lock-free atomic.
//
// Relationship to SignedClock (signing.go): SignedClock REPRESENTS a single
// server-time offset for signed-request timestamps but performs no I/O. This type
// is the missing producer of that offset: a signed-request path supplies
// `NewSignedClock(clock, time.Duration(sync.SpotOffsetMillis())*time.Millisecond)`
// (or the futures offset) from this cache. The two stay decoupled — this file
// performs I/O only through the injected *Client; signing.go remains pure.
//
// Scope boundary: both /api/v3/time and /fapi/v1/time are PUBLIC read-only GETs,
// so Client.Do accepts them (no Signed/Mutation flag). This type holds only an
// injected *Client (whose http.Client + base URLs are test-injectable), so a unit
// test drives every refresh against httptest and never reaches live Binance.

const (
	// SpotServerTimePath is the public Binance spot server-time endpoint.
	SpotServerTimePath = "/api/v3/time"
	// FuturesServerTimePath is the public Binance USD-M futures server-time endpoint.
	FuturesServerTimePath = "/fapi/v1/time"

	// DefaultServerTimeRefreshInterval is how often Start refreshes each offset in
	// the background. ~15s keeps the cached offset fresh enough for signed-request
	// recvWindow (Binance default 5000ms) while issuing only ~4 calls/min/endpoint.
	DefaultServerTimeRefreshInterval = 15 * time.Second

	// DefaultServerTimeMaxRTT bounds the round trip a single sample may take
	// before it is DISCARDED rather than cached. The midpoint estimate carries at
	// most rtt/2 of residual error, so 800ms bounds a stored offset's own error at
	// ~400ms — comfortably inside the 5000ms spot recvWindow while still accepting
	// an ordinary cross-region round trip.
	DefaultServerTimeMaxRTT = 800 * time.Millisecond

	// serverTimeSampleAttempts bounds how many samples one refresh may take
	// before giving up and keeping the previous offset. A refresh runs every
	// interval anyway, so this stays small: it exists to ride out ONE unlucky
	// slow round trip, not to hammer the endpoint.
	serverTimeSampleAttempts = 3
)

// serverTimeResponse is the shared shape of both /api/v3/time and /fapi/v1/time:
// {"serverTime": <unix ms>}.
type serverTimeResponse struct {
	ServerTime int64 `json:"serverTime"`
}

// ServerTimeSyncOptions configures a ServerTimeSync. Every field is optional.
type ServerTimeSyncOptions struct {
	// Interval is the background refresh period for Start; <=0 uses
	// DefaultServerTimeRefreshInterval.
	Interval time.Duration
	// Clock supplies "local now"; nil uses time.Now. Injecting a clock keeps the
	// computed offset deterministic in tests.
	Clock Clock
	// MaxRTT bounds the round trip of one accepted sample; <=0 uses
	// DefaultServerTimeMaxRTT.
	MaxRTT time.Duration
}

// syncState is the per-product bookkeeping guarded by ServerTimeSync.mu. The
// offset itself lives in a separate atomic so getters never take the lock.
type syncState struct {
	lastSyncAt time.Time
	lastErr    error
	// lastRTT is the measured round trip of the sample the cached offset came
	// from. It bounds that offset's own error at lastRTT/2, so an operator can
	// tell an offset measured over a 20ms hop from one measured over a 700ms hop.
	lastRTT time.Duration
}

// ServerTimeSync maintains cached spot/futures server-time offsets refreshed in
// the background. An offset is (Binance server time − local time) in
// milliseconds: a positive offset means the local clock is behind Binance and is
// ADDED to local time to approximate server time.
//
// The offsets are stored in atomics so the hot getters
// (Spot/FuturesServerTimeMillis) are lock-free and safe for many concurrent
// callers. The mutex guards only the last-success/last-error metadata.
type ServerTimeSync struct {
	client   *Client
	interval time.Duration
	clock    Clock
	maxRTT   time.Duration

	// Lock-free hot path: offsets read by every getter, plus per-product
	// readiness so a getter can distinguish "real offset" from "not yet synced".
	spotOffsetMs    atomic.Int64
	futuresOffsetMs atomic.Int64
	spotReady       atomic.Bool
	futuresReady    atomic.Bool

	mu      sync.Mutex
	spot    syncState
	futures syncState
}

// NewServerTimeSync builds a ServerTimeSync from an injected *Client and options.
// It performs no I/O: importing this package and constructing the sync opens no
// connection. A nil client makes the refresh methods fail fast (ErrNilClient)
// rather than panic, so a misconfigured caller never silently runs with a zero
// offset it believes is synced.
func NewServerTimeSync(client *Client, opts ServerTimeSyncOptions) *ServerTimeSync {
	interval := opts.Interval
	if interval <= 0 {
		interval = DefaultServerTimeRefreshInterval
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	maxRTT := opts.MaxRTT
	if maxRTT <= 0 {
		maxRTT = DefaultServerTimeMaxRTT
	}
	return &ServerTimeSync{
		client:   client,
		interval: interval,
		clock:    clock,
		maxRTT:   maxRTT,
	}
}

// Start launches a single background goroutine that refreshes both offsets
// immediately and then every interval until ctx is canceled. It spawns exactly
// one goroutine (no unbounded fan-out) and returns at once. Refresh failures are
// swallowed here (kept as last-error state, queryable via SpotStatus /
// FuturesStatus) so a transient outage never panics or stops the loop; the last
// known good offset is retained.
//
// Spot and futures are refreshed independently each tick: a spot failure does not
// prevent the futures refresh (and vice versa), mirroring the separate
// /api/v3/time and /fapi/v1/time sync paths. The returned channel closes after
// that first two-leg refresh completes; ignoring it preserves the non-blocking
// production API, while deterministic lifecycle tests use it as an ordering
// seam instead of sleeping.
func (s *ServerTimeSync) Start(ctx context.Context) <-chan struct{} {
	initialRefreshDone := make(chan struct{})
	go func() {
		// Immediate first refresh so the cache warms without waiting a full
		// interval; errors are intentionally ignored (recorded as last-error).
		_ = s.RefreshSpot(ctx)
		_ = s.RefreshFutures(ctx)
		close(initialRefreshDone)

		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = s.RefreshSpot(ctx)
				_ = s.RefreshFutures(ctx)
			}
		}
	}()
	return initialRefreshDone
}

// RefreshSpot fetches /api/v3/time once and updates the cached spot offset. On
// success it stores the new offset atomically, marks spot ready, and records the
// sync time. On any failure it returns the error and KEEPS the previous offset
// (never zeroing a good value); the error is also retained as last-error state.
func (s *ServerTimeSync) RefreshSpot(ctx context.Context) error {
	return s.refresh(ctx, ProductSpot)
}

// RefreshFutures fetches /fapi/v1/time once and updates the cached futures offset,
// with the same keep-previous-on-failure contract as RefreshSpot.
func (s *ServerTimeSync) RefreshFutures(ctx context.Context) error {
	return s.refresh(ctx, ProductFutures)
}

// refresh performs one server-time fetch for the given product and updates that
// product's cached offset/readiness/metadata. It is the single implementation
// behind RefreshSpot/RefreshFutures so both share identical semantics.
func (s *ServerTimeSync) refresh(ctx context.Context, product Product) error {
	path := SpotServerTimePath
	pool := PoolSpotIP
	if product == ProductFutures {
		path = FuturesServerTimePath
		pool = PoolFuturesIP
	}

	if s.client == nil {
		s.recordErr(product, ErrNilClient)
		return ErrNilClient
	}

	// The server stamped serverTime at ONE unknown instant inside the round trip.
	// Comparing it against the local time taken BEFORE the request folded the
	// whole round trip into the offset as pure error, and that error then sat in
	// the cache for a full refresh interval. Comparing against the MIDPOINT of
	// the measured round trip is the least-biased estimate available without a
	// second exchange, leaving at most rtt/2 of residual error — and a sample
	// whose round trip is too long to bound that error is discarded rather than
	// stored, because a stale-but-accurate offset beats a fresh inaccurate one.
	var slowest time.Duration
	for attempt := 1; attempt <= serverTimeSampleAttempts; attempt++ {
		sentAt := s.clock()
		var out serverTimeResponse
		_, err := s.client.DoJSON(ctx, RequestSpec{
			Name:    path,
			Method:  "GET",
			Product: product,
			Path:    path,
			Pool:    pool,
			Weight:  1,
		}, &out)
		receivedAt := s.clock()
		if err != nil {
			// A transport/HTTP failure is the client's own concern (it owns the
			// retry, limiter and cooldown policy); never re-issue it here.
			s.recordErr(product, err)
			return err
		}
		if out.ServerTime <= 0 {
			s.recordErr(product, ErrInvalidServerTime)
			return ErrInvalidServerTime
		}

		// time.Now carries a monotonic reading, so this elapsed time is immune to
		// a wall-clock adjustment landing mid-request. A negative value is only
		// reachable with an injected non-monotonic clock; treat it as unmeasured.
		rtt := receivedAt.Sub(sentAt)
		if rtt < 0 {
			rtt = s.maxRTT + time.Millisecond
		}
		if rtt > s.maxRTT {
			if rtt > slowest {
				slowest = rtt
			}
			if ctx.Err() != nil {
				break
			}
			continue
		}

		// Anchor the midpoint to the POST-RESPONSE wall instant, not the
		// pre-request one. The elapsed time is monotonic and therefore correct
		// either way, but the WALL reading must be the freshest one available: a
		// wall-clock adjustment during the request would otherwise bake the whole
		// step into the offset (a 10s backward step would store an offset 10s too
		// small, hiding the real drift and eventually failing signed requests with
		// -1021). Every consumer adds this offset to a CURRENT local time, so the
		// offset must be expressed in the same, post-adjustment wall frame.
		offset := out.ServerTime - receivedAt.Add(-rtt/2).UnixMilli()
		s.storeOffset(product, offset, receivedAt, rtt)
		return nil
	}

	err := fmt.Errorf("%w: slowest %s exceeds %s over %d samples",
		ErrServerTimeSampleTooSlow, slowest, s.maxRTT, serverTimeSampleAttempts)
	s.recordErr(product, err)
	return err
}

// storeOffset writes a successful refresh: the offset atomic (lock-free for
// getters), the readiness flag, and the last-success metadata.
func (s *ServerTimeSync) storeOffset(product Product, offsetMs int64, at time.Time, rtt time.Duration) {
	if product == ProductFutures {
		s.futuresOffsetMs.Store(offsetMs)
		s.futuresReady.Store(true)
	} else {
		s.spotOffsetMs.Store(offsetMs)
		s.spotReady.Store(true)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	st := &s.spot
	if product == ProductFutures {
		st = &s.futures
	}
	st.lastSyncAt = at
	st.lastErr = nil
	st.lastRTT = rtt
}

// recordErr retains a refresh failure as last-error state WITHOUT touching the
// cached offset or readiness — a failed refresh never corrupts a good offset.
func (s *ServerTimeSync) recordErr(product Product, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if product == ProductFutures {
		s.futures.lastErr = err
		return
	}
	s.spot.lastErr = err
}

// SpotOffsetMillis returns the cached spot offset (serverTime − localTime) in ms.
// It is 0 until the first successful spot refresh (see SpotReady).
func (s *ServerTimeSync) SpotOffsetMillis() int64 { return s.spotOffsetMs.Load() }

// FuturesOffsetMillis returns the cached futures offset in ms (0 until the first
// successful futures refresh; see FuturesReady).
func (s *ServerTimeSync) FuturesOffsetMillis() int64 { return s.futuresOffsetMs.Load() }

// SpotReady reports whether at least one spot refresh has succeeded. Until then
// SpotServerTimeMillis falls back to local time (zero offset).
func (s *ServerTimeSync) SpotReady() bool { return s.spotReady.Load() }

// FuturesReady reports whether at least one futures refresh has succeeded.
func (s *ServerTimeSync) FuturesReady() bool { return s.futuresReady.Load() }

// SpotServerTimeMillis returns the approximate Binance SPOT server time in Unix
// milliseconds for the supplied local time: now.UnixMilli() + cached spot offset.
// It performs NO HTTP call, only an atomic load. Before the first successful
// refresh the offset is 0, so it returns local time (use SpotReady to
// distinguish).
func (s *ServerTimeSync) SpotServerTimeMillis(now time.Time) int64 {
	return now.UnixMilli() + s.spotOffsetMs.Load()
}

// FuturesServerTimeMillis returns the approximate Binance FUTURES server time in
// Unix milliseconds for the supplied local time: now.UnixMilli() + cached futures
// offset. It likewise performs no HTTP call.
func (s *ServerTimeSync) FuturesServerTimeMillis(now time.Time) int64 {
	return now.UnixMilli() + s.futuresOffsetMs.Load()
}

// SpotServerTimeMillisNow / FuturesServerTimeMillisNow are convenience wrappers
// that read the configured clock. They still perform no HTTP call.
func (s *ServerTimeSync) SpotServerTimeMillisNow() int64 { return s.SpotServerTimeMillis(s.clock()) }
func (s *ServerTimeSync) FuturesServerTimeMillisNow() int64 {
	return s.FuturesServerTimeMillis(s.clock())
}

// ServerTimeStatus is a read-only snapshot of one product's sync metadata, for
// observability / future readiness gating.
type ServerTimeStatus struct {
	// Ready is true once a refresh has succeeded at least once.
	Ready bool
	// OffsetMillis is the current cached offset (serverTime − localTime).
	OffsetMillis int64
	// LastSyncAt is when the last successful refresh completed (zero if never).
	LastSyncAt time.Time
	// LastErr is the most recent refresh error (nil if the last refresh succeeded
	// or none has run).
	LastErr error
}

// SpotStatus returns a snapshot of the spot sync state.
func (s *ServerTimeSync) SpotStatus() ServerTimeStatus { return s.status(ProductSpot) }

// FuturesStatus returns a snapshot of the futures sync state.
func (s *ServerTimeSync) FuturesStatus() ServerTimeStatus { return s.status(ProductFutures) }

func (s *ServerTimeSync) status(product Product) ServerTimeStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	if product == ProductFutures {
		return ServerTimeStatus{
			Ready:        s.futuresReady.Load(),
			OffsetMillis: s.futuresOffsetMs.Load(),
			LastSyncAt:   s.futures.lastSyncAt,
			LastErr:      s.futures.lastErr,
		}
	}
	return ServerTimeStatus{
		Ready:        s.spotReady.Load(),
		OffsetMillis: s.spotOffsetMs.Load(),
		LastSyncAt:   s.spot.lastSyncAt,
		LastErr:      s.spot.lastErr,
	}
}
