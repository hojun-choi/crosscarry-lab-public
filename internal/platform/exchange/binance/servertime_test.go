package binance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fixedLocal pins "local now" so the computed offset (serverTime − localNow) is
// deterministic. 1_700_000_000_000 ms = 2023-11-14T22:13:20Z.
const fixedLocalMs = int64(1_700_000_000_000)

func fixedLocalClock() Clock {
	t := time.UnixMilli(fixedLocalMs).UTC()
	return func() time.Time { return t }
}

// timeServer is a fake Binance time endpoint serving both /api/v3/time and
// /fapi/v1/time. The per-path bodies/statuses are swappable mid-test (atomic), so
// a single server drives the success, failure, and invalid-JSON cases.
type timeServer struct {
	spotBody    atomic.Value // string
	futuresBody atomic.Value // string
	spotStatus  atomic.Int32
	futStatus   atomic.Int32
	spotHits    atomic.Int32
	futHits     atomic.Int32
}

func newTimeServer() *timeServer {
	ts := &timeServer{}
	ts.spotBody.Store(`{"serverTime":1}`)
	ts.futuresBody.Store(`{"serverTime":1}`)
	ts.spotStatus.Store(http.StatusOK)
	ts.futStatus.Store(http.StatusOK)
	return ts
}

func (ts *timeServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case SpotServerTimePath:
			ts.spotHits.Add(1)
			w.WriteHeader(int(ts.spotStatus.Load()))
			_, _ = w.Write([]byte(ts.spotBody.Load().(string)))
		case FuturesServerTimePath:
			ts.futHits.Add(1)
			w.WriteHeader(int(ts.futStatus.Load()))
			_, _ = w.Write([]byte(ts.futuresBody.Load().(string)))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
}

// newSyncAgainst wires a ServerTimeSync to srv with both spot and futures base
// URLs pointed at the one fake server, and a pinned clock.
func newSyncAgainst(srv *httptest.Server) *ServerTimeSync {
	c := New(Config{
		HTTPClient:     srv.Client(),
		SpotBaseURL:    srv.URL,
		FuturesBaseURL: srv.URL,
	})
	return NewServerTimeSync(c, ServerTimeSyncOptions{Clock: fixedLocalClock()})
}

// --- 1. successful spot refresh stores the offset (no live API) ---

func TestRefreshSpotStoresOffset(t *testing.T) {
	ts := newTimeServer()
	const serverMs = fixedLocalMs + 4321 // server 4321ms ahead of local
	ts.spotBody.Store(`{"serverTime":` + itoa(serverMs) + `}`)

	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	s := newSyncAgainst(srv)

	if err := s.RefreshSpot(context.Background()); err != nil {
		t.Fatalf("RefreshSpot: %v", err)
	}
	if got := s.SpotOffsetMillis(); got != 4321 {
		t.Fatalf("spot offset = %d, want 4321", got)
	}
	if !s.SpotReady() {
		t.Fatal("spot should be ready after a successful refresh")
	}
	// Getter returns local + offset and issues no further HTTP call.
	if got := s.SpotServerTimeMillis(time.UnixMilli(fixedLocalMs)); got != serverMs {
		t.Fatalf("SpotServerTimeMillis = %d, want %d", got, serverMs)
	}
	if hits := ts.spotHits.Load(); hits != 1 {
		t.Fatalf("spot endpoint hit %d times, want exactly 1 (getter must not call API)", hits)
	}
	// Futures untouched.
	if s.FuturesReady() || s.FuturesOffsetMillis() != 0 {
		t.Fatal("futures should be untouched by a spot-only refresh")
	}
}

// --- 2. successful futures refresh stores the offset ---

func TestRefreshFuturesStoresOffset(t *testing.T) {
	ts := newTimeServer()
	const serverMs = fixedLocalMs - 250 // local 250ms ahead of server → negative offset
	ts.futuresBody.Store(`{"serverTime":` + itoa(serverMs) + `}`)

	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	s := newSyncAgainst(srv)

	if err := s.RefreshFutures(context.Background()); err != nil {
		t.Fatalf("RefreshFutures: %v", err)
	}
	if got := s.FuturesOffsetMillis(); got != -250 {
		t.Fatalf("futures offset = %d, want -250", got)
	}
	if got := s.FuturesServerTimeMillis(time.UnixMilli(fixedLocalMs)); got != serverMs {
		t.Fatalf("FuturesServerTimeMillis = %d, want %d", got, serverMs)
	}
	if ts.futHits.Load() != 1 {
		t.Fatalf("futures endpoint hit %d times, want 1", ts.futHits.Load())
	}
}

// --- 3. getters return local time + offset, and zero offset before any sync ---

func TestGetterFallsBackToLocalBeforeSync(t *testing.T) {
	ts := newTimeServer()
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	s := newSyncAgainst(srv)

	now := time.UnixMilli(fixedLocalMs)
	if got := s.SpotServerTimeMillis(now); got != fixedLocalMs {
		t.Fatalf("pre-sync spot getter = %d, want local %d", got, fixedLocalMs)
	}
	if got := s.FuturesServerTimeMillis(now); got != fixedLocalMs {
		t.Fatalf("pre-sync futures getter = %d, want local %d", got, fixedLocalMs)
	}
	if s.SpotReady() || s.FuturesReady() {
		t.Fatal("nothing should be ready before any refresh")
	}
	// No refresh ran → no endpoint should have been hit.
	if ts.spotHits.Load() != 0 || ts.futHits.Load() != 0 {
		t.Fatal("getters must not perform HTTP calls")
	}
}

// --- 4. refresh failure keeps the previous offset ---

func TestRefreshFailureKeepsPreviousOffset(t *testing.T) {
	ts := newTimeServer()
	const goodMs = fixedLocalMs + 1000
	ts.spotBody.Store(`{"serverTime":` + itoa(goodMs) + `}`)

	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	s := newSyncAgainst(srv)

	if err := s.RefreshSpot(context.Background()); err != nil {
		t.Fatalf("first RefreshSpot: %v", err)
	}
	if s.SpotOffsetMillis() != 1000 {
		t.Fatalf("offset after first sync = %d, want 1000", s.SpotOffsetMillis())
	}

	// Now make the endpoint fail; the previous offset must survive.
	ts.spotStatus.Store(http.StatusInternalServerError)
	ts.spotBody.Store(`{"code":-1000,"msg":"boom"}`)

	if err := s.RefreshSpot(context.Background()); err == nil {
		t.Fatal("expected error from failing RefreshSpot")
	}
	if s.SpotOffsetMillis() != 1000 {
		t.Fatalf("offset corrupted after failed refresh = %d, want 1000 retained", s.SpotOffsetMillis())
	}
	if !s.SpotReady() {
		t.Fatal("readiness should remain true after a failed refresh that follows a success")
	}
	if st := s.SpotStatus(); st.LastErr == nil {
		t.Fatal("SpotStatus.LastErr should record the refresh failure")
	}
}

// --- 4b. spot/futures failure independence (Phase A D-5/E-5 audit gap) ---
//
// The two products refresh independently (servertime.go Start doc): a FAILING
// spot endpoint must not prevent a successful futures refresh, and the failed
// product's state must be untouched by the other's success.
func TestSpotFailureDoesNotBlockFuturesRefresh(t *testing.T) {
	ts := newTimeServer()
	ts.spotStatus.Store(http.StatusInternalServerError)
	ts.spotBody.Store(`{"code":-1000,"msg":"boom"}`)
	const futMs = fixedLocalMs + 77
	ts.futuresBody.Store(`{"serverTime":` + itoa(futMs) + `}`)

	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	s := newSyncAgainst(srv)

	if err := s.RefreshSpot(context.Background()); err == nil {
		t.Fatal("expected spot refresh failure")
	}
	if err := s.RefreshFutures(context.Background()); err != nil {
		t.Fatalf("futures refresh must succeed independently of the spot failure: %v", err)
	}
	if !s.FuturesReady() || s.FuturesOffsetMillis() != 77 {
		t.Fatalf("futures = (ready=%v offset=%d), want (true, 77)", s.FuturesReady(), s.FuturesOffsetMillis())
	}
	// Spot untouched by the futures success: not ready, zero offset, error kept.
	if s.SpotReady() || s.SpotOffsetMillis() != 0 {
		t.Fatalf("spot = (ready=%v offset=%d), want untouched (false, 0)", s.SpotReady(), s.SpotOffsetMillis())
	}
	if st := s.SpotStatus(); st.LastErr == nil {
		t.Fatal("spot LastErr should retain the refresh failure after a futures success")
	}
	if st := s.FuturesStatus(); st.LastErr != nil {
		t.Fatalf("futures LastErr should be nil after its success, got %v", st.LastErr)
	}
}

// --- 5. invalid JSON returns an error and does not corrupt the offset ---

func TestRefreshInvalidJSON(t *testing.T) {
	ts := newTimeServer()
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	s := newSyncAgainst(srv)

	ts.spotBody.Store(`{not-json`)
	if err := s.RefreshSpot(context.Background()); err == nil {
		t.Fatal("expected decode error for invalid JSON")
	}
	if s.SpotReady() || s.SpotOffsetMillis() != 0 {
		t.Fatal("invalid JSON must not mark ready or set an offset")
	}
}

// --- 5b. non-positive serverTime is rejected and leaves the offset unchanged ---

func TestRefreshNonPositiveServerTime(t *testing.T) {
	ts := newTimeServer()
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	s := newSyncAgainst(srv)

	ts.spotBody.Store(`{"serverTime":0}`)
	err := s.RefreshSpot(context.Background())
	if !errors.Is(err, ErrInvalidServerTime) {
		t.Fatalf("err = %v, want ErrInvalidServerTime", err)
	}
	if s.SpotReady() {
		t.Fatal("a zero serverTime must not mark spot ready")
	}
}

// --- 6. concurrent getters + refreshes are race-free (run under -race) ---

func TestConcurrentGettersNoRace(t *testing.T) {
	ts := newTimeServer()
	ts.spotBody.Store(`{"serverTime":` + itoa(fixedLocalMs+5) + `}`)
	ts.futuresBody.Store(`{"serverTime":` + itoa(fixedLocalMs+7) + `}`)
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	s := newSyncAgainst(srv)

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Writers: hammer both refresh paths.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = s.RefreshSpot(context.Background())
					_ = s.RefreshFutures(context.Background())
				}
			}
		}()
	}
	// Readers: hammer the getters and status snapshots.
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			now := time.UnixMilli(fixedLocalMs)
			for {
				select {
				case <-stop:
					return
				default:
					_ = s.SpotServerTimeMillis(now)
					_ = s.FuturesServerTimeMillis(now)
					_ = s.SpotOffsetMillis()
					_ = s.FuturesOffsetMillis()
					_ = s.SpotStatus()
					_ = s.FuturesStatus()
				}
			}
		}()
	}

	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()

	if s.SpotOffsetMillis() != 5 || s.FuturesOffsetMillis() != 7 {
		t.Fatalf("offsets after concurrent refresh = (%d,%d), want (5,7)",
			s.SpotOffsetMillis(), s.FuturesOffsetMillis())
	}
}

// --- 7. Start warms the cache and cancels cleanly ---

func TestStartWarmsAndCancels(t *testing.T) {
	ts := newTimeServer()
	ts.spotBody.Store(`{"serverTime":` + itoa(fixedLocalMs+11) + `}`)
	ts.futuresBody.Store(`{"serverTime":` + itoa(fixedLocalMs+13) + `}`)
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()

	c := New(Config{HTTPClient: srv.Client(), SpotBaseURL: srv.URL, FuturesBaseURL: srv.URL})
	// Tiny interval so the ticker also fires within the test, exercising the loop.
	s := NewServerTimeSync(c, ServerTimeSyncOptions{Interval: 5 * time.Millisecond, Clock: fixedLocalClock()})

	ctx, cancel := context.WithCancel(context.Background())
	s.Start(ctx)

	// Wait for the immediate refresh to land.
	if !waitFor(func() bool { return s.SpotReady() && s.FuturesReady() }, time.Second) {
		t.Fatal("Start did not warm the cache within 1s")
	}
	if s.SpotOffsetMillis() != 11 || s.FuturesOffsetMillis() != 13 {
		t.Fatalf("offsets after Start = (%d,%d), want (11,13)",
			s.SpotOffsetMillis(), s.FuturesOffsetMillis())
	}

	// Cancel and confirm the ticker stops issuing calls. Sleep first so any
	// in-flight refresh that was already selected finishes before we sample.
	cancel()
	time.Sleep(40 * time.Millisecond)
	before := ts.spotHits.Load()
	time.Sleep(40 * time.Millisecond)
	after := ts.spotHits.Load()
	if after != before {
		t.Fatalf("ticker kept firing after cancel: hits %d → %d", before, after)
	}
}

// --- 8. nil client fails fast rather than panicking ---

func TestRefreshNilClient(t *testing.T) {
	s := NewServerTimeSync(nil, ServerTimeSyncOptions{Clock: fixedLocalClock()})
	if err := s.RefreshSpot(context.Background()); !errors.Is(err, ErrNilClient) {
		t.Fatalf("RefreshSpot err = %v, want ErrNilClient", err)
	}
	if err := s.RefreshFutures(context.Background()); !errors.Is(err, ErrNilClient) {
		t.Fatalf("RefreshFutures err = %v, want ErrNilClient", err)
	}
}

// --- 9. round-trip correction, slow-sample rejection, and retry ---
//
// The offset used to be `serverTime − localNowBeforeTheRequest`, so the ENTIRE
// round trip was folded into it as pure error and stayed there for a full
// refresh interval. An operator saw a multi-second gap between the server's
// local time and the reported Binance time with nothing marked wrong.

// scriptedClock returns base+offsets[i] on the i-th read (the last offset
// repeats), so a test can pin the exact round trip the refresh measures: it
// reads the clock immediately before the request and immediately after the
// response.
func scriptedClock(base time.Time, offsets ...time.Duration) Clock {
	var mu sync.Mutex
	i := 0
	return func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		d := time.Duration(0)
		if len(offsets) > 0 {
			if i < len(offsets) {
				d = offsets[i]
			} else {
				d = offsets[len(offsets)-1]
			}
		}
		i++
		return base.Add(d)
	}
}

func newSyncWithClock(srv *httptest.Server, clock Clock, maxRTT time.Duration) *ServerTimeSync {
	c := New(Config{HTTPClient: srv.Client(), SpotBaseURL: srv.URL, FuturesBaseURL: srv.URL})
	return NewServerTimeSync(c, ServerTimeSyncOptions{Clock: clock, MaxRTT: maxRTT})
}

func TestRefreshCorrectsForRoundTripLatency(t *testing.T) {
	ts := newTimeServer()
	const serverMs = fixedLocalMs + 4321
	ts.spotBody.Store(`{"serverTime":` + itoa(serverMs) + `}`)
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()

	base := time.UnixMilli(fixedLocalMs).UTC()
	// 200ms round trip: the server stamped serverTime somewhere inside it, so the
	// least-biased local instant to compare against is the MIDPOINT (+100ms).
	s := newSyncWithClock(srv, scriptedClock(base, 0, 200*time.Millisecond), time.Second)

	if err := s.RefreshSpot(context.Background()); err != nil {
		t.Fatalf("RefreshSpot: %v", err)
	}
	if got, want := s.SpotOffsetMillis(), int64(4321-100); got != want {
		t.Fatalf("spot offset = %d, want %d (serverTime − midpoint, NOT serverTime − t0)", got, want)
	}
}

func TestRefreshDiscardsASlowSampleAndTakesAFreshOne(t *testing.T) {
	ts := newTimeServer()
	const serverMs = fixedLocalMs + 4321
	ts.spotBody.Store(`{"serverTime":` + itoa(serverMs) + `}`)
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()

	base := time.UnixMilli(fixedLocalMs).UTC()
	// Attempt 1 takes 2s (over the cap → discarded); attempt 2 takes 100ms.
	s := newSyncWithClock(srv, scriptedClock(base,
		0, 2*time.Second,
		2*time.Second, 2*time.Second+100*time.Millisecond,
	), 500*time.Millisecond)

	if err := s.RefreshSpot(context.Background()); err != nil {
		t.Fatalf("RefreshSpot: %v", err)
	}
	if hits := ts.spotHits.Load(); hits != 2 {
		t.Fatalf("endpoint hits = %d, want 2 (the slow sample must be re-taken, not kept)", hits)
	}
	// midpoint of attempt 2 = base + 2s + 50ms.
	if got, want := s.SpotOffsetMillis(), int64(4321-2050); got != want {
		t.Fatalf("spot offset = %d, want %d (the SECOND sample's midpoint)", got, want)
	}
}

func TestRefreshKeepsTheLastGoodOffsetWhenEverySampleIsTooSlow(t *testing.T) {
	ts := newTimeServer()
	ts.spotBody.Store(`{"serverTime":` + itoa(fixedLocalMs+4321) + `}`)
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()

	base := time.UnixMilli(fixedLocalMs).UTC()
	// ONE sync instance: a fast refresh establishes a good offset, then every
	// later sample is slow. A stale-but-accurate offset beats a fresh inaccurate
	// one, so the established value must survive untouched.
	s := newSyncWithClock(srv, scriptedClock(base,
		// warm-up: 20ms round trip.
		0, 20*time.Millisecond,
		// then three rejected 2s samples.
		time.Second, 3*time.Second,
		3*time.Second, 5*time.Second,
		5*time.Second, 7*time.Second,
	), 500*time.Millisecond)

	if err := s.RefreshSpot(context.Background()); err != nil {
		t.Fatalf("warm-up RefreshSpot: %v", err)
	}
	established := s.SpotOffsetMillis()
	if established == 0 {
		t.Fatal("warm-up did not establish an offset; the keep-previous case would be vacuous")
	}
	warmUpHits := ts.spotHits.Load()

	if err := s.RefreshSpot(context.Background()); !errors.Is(err, ErrServerTimeSampleTooSlow) {
		t.Fatalf("RefreshSpot err = %v, want ErrServerTimeSampleTooSlow", err)
	}
	if got := s.SpotOffsetMillis(); got != established {
		t.Fatalf("a fully-rejected run replaced the last-good offset: %d, want %d", got, established)
	}
	if !s.SpotReady() {
		t.Fatal("a fully-rejected run must not un-ready an already-synced product")
	}
	if hits := ts.spotHits.Load() - warmUpHits; hits != serverTimeSampleAttempts {
		t.Fatalf("rejected run issued %d requests, want exactly %d bounded retries", hits, serverTimeSampleAttempts)
	}
}

func TestRefreshDoesNotRetryATransportOrInvalidResponseFailure(t *testing.T) {
	ts := newTimeServer()
	ts.spotStatus.Store(http.StatusInternalServerError)
	srv := httptest.NewServer(ts.handler())
	defer srv.Close()
	base := time.UnixMilli(fixedLocalMs).UTC()
	s := newSyncWithClock(srv, scriptedClock(base, 0, 10*time.Millisecond), time.Second)

	if err := s.RefreshSpot(context.Background()); err == nil {
		t.Fatal("an HTTP failure must surface as an error")
	}
	if hits := ts.spotHits.Load(); hits != 1 {
		t.Fatalf("HTTP failure issued %d requests, want 1 — the client owns retry/limiter policy, not this loop", hits)
	}

	ts.spotStatus.Store(http.StatusOK)
	ts.spotBody.Store(`{"serverTime":0}`)
	before := ts.spotHits.Load()
	if err := s.RefreshSpot(context.Background()); !errors.Is(err, ErrInvalidServerTime) {
		t.Fatalf("err = %v, want ErrInvalidServerTime", err)
	}
	if hits := ts.spotHits.Load() - before; hits != 1 {
		t.Fatalf("invalid serverTime issued %d requests, want 1 (never retried)", hits)
	}
}

// TestOffsetIsAnchoredToThePostResponseInstant pins the wall-clock frame the
// offset is expressed in.
//
// The elapsed round trip is monotonic and therefore correct whichever end it is
// measured from, but the WALL reading the midpoint is built on must be the
// freshest one: anchoring to the pre-request instant bakes a mid-request
// wall-clock adjustment straight into the cached offset (a 10s backward step
// would store an offset 10s too small, hiding the real drift until signed
// requests start failing with -1021). Every consumer adds this offset to a
// CURRENT local time, so it has to be expressed in the post-adjustment frame.
//
// The Go standard library gives no way to construct a Time whose monotonic and
// wall readings disagree, so the invariant is pinned at the source: the offset
// must be derived from the received instant, never from the sent one.
func TestOffsetIsAnchoredToThePostResponseInstant(t *testing.T) {
	src, err := os.ReadFile("servertime.go")
	if err != nil {
		t.Fatalf("read servertime.go: %v", err)
	}
	body := string(src)
	if !strings.Contains(body, "out.ServerTime - receivedAt.Add(-rtt/2).UnixMilli()") {
		t.Fatal("the offset must be anchored to the POST-RESPONSE instant (receivedAt - rtt/2)")
	}
	if strings.Contains(body, "sentAt.Add(") {
		t.Fatal("the offset must never be derived from the pre-request instant — a mid-request wall-clock step would be baked into it")
	}
}

// --- helpers ---

// itoa avoids importing strconv into every body literal above.
func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// waitFor polls cond until it is true or timeout elapses.
func waitFor(cond func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return cond()
}
