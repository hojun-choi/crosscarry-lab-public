package binance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	exchangecooldown "github.com/hojun-choi/crosscarry-lab-public/internal/platform/exchange/cooldown"
	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/ratelimit"
	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/systemfeed"
)

type binanceLifecycleClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *binanceLifecycleClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *binanceLifecycleClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type binanceLifecycleRecorder struct {
	mu     sync.Mutex
	events []systemfeed.Event
}

func (r *binanceLifecycleRecorder) Emit(_ context.Context, event systemfeed.Event) {
	r.mu.Lock()
	r.events = append(r.events, event)
	r.mu.Unlock()
}

func (r *binanceLifecycleRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.events)
}

func TestClientRESTLifecycleRejectsDelayedPreSignal2xx(t *testing.T) {
	clock := &binanceLifecycleClock{now: time.Date(2026, 7, 20, 11, 0, 0, 0, time.UTC)}
	recorder := &binanceLifecycleRecorder{}
	owner := exchangecooldown.NewLifecycleOwner(clock.Now, recorder)
	shared := ratelimit.NewCooldown(clock.Now)
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls atomic.Int32
	rt := roundTripFunc(func(*http.Request) (*http.Response, error) {
		switch calls.Add(1) {
		case 1:
			close(firstStarted)
			<-releaseFirst
			return respWith(http.StatusOK, nil, `{}`), nil
		case 2:
			return respWith(http.StatusTooManyRequests, nil, `{"code":-1003,"msg":"limited"}`), nil
		default:
			return respWith(http.StatusOK, nil, `{}`), nil
		}
	})
	client := New(Config{
		HTTPClient: &http.Client{Transport: rt}, SpotBaseURL: "https://spot.test",
		FuturesBaseURL: "https://futures.test", SharedCooldown: shared,
		Lifecycle: owner, Now: clock.Now,
	})
	spec := RequestSpec{Name: "time", Product: ProductSpot, Path: "/api/v3/time"}
	firstDone := make(chan error, 1)
	go func() {
		_, err := client.Do(context.Background(), spec)
		firstDone <- err
	}()
	<-firstStarted
	if _, err := client.Do(context.Background(), spec); err == nil {
		t.Fatal("429 was not classified")
	}
	if recorder.count() != 1 {
		t.Fatalf("429 produced %d lifecycle events, want one enter", recorder.count())
	}
	clock.Advance(exchangecooldown.BinanceMinimumIPBan + time.Second)
	close(releaseFirst)
	if err := <-firstDone; err != nil {
		t.Fatalf("delayed pre-signal request: %v", err)
	}
	if recorder.count() != 1 {
		t.Fatalf("delayed pre-signal 2xx recovered newer generation: events=%d", recorder.count())
	}
	if _, err := client.Do(context.Background(), spec); err != nil {
		t.Fatalf("fresh post-deadline 2xx: %v", err)
	}
	if recorder.count() != 2 || calls.Load() != 3 {
		t.Fatalf("fresh recovery mismatch: events=%d calls=%d", recorder.count(), calls.Load())
	}
}

func TestExecuteRESTLifecycleObservesSignedTransportBoundary(t *testing.T) {
	clock := &binanceLifecycleClock{now: time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)}
	recorder := &binanceLifecycleRecorder{}
	owner := exchangecooldown.NewLifecycleOwner(clock.Now, recorder)
	shared := ratelimit.NewCooldown(clock.Now)
	var calls atomic.Int32
	rt := roundTripFunc(func(*http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			return respWith(418, nil, `{"code":-1003,"msg":"banned"}`), nil
		}
		return respWith(http.StatusOK, nil, `{}`), nil
	})
	client := New(Config{
		HTTPClient: &http.Client{Transport: rt}, SpotBaseURL: "https://spot.test",
		SharedCooldown: shared, Lifecycle: owner, Now: clock.Now,
	})
	call := func() error {
		_, _, err := client.execute(context.Background(), ProductSAPI, http.MethodGet,
			"https://spot.test/sapi/v1/capital/config/getall", "key", nil, "")
		return err
	}
	if err := call(); err == nil {
		t.Fatal("418 was not classified")
	}
	if err := call(); err == nil {
		t.Fatal("active cooldown did not refuse execute")
	}
	if recorder.count() != 1 || calls.Load() != 1 {
		t.Fatalf("execute refusal created transport/evidence: events=%d calls=%d", recorder.count(), calls.Load())
	}
	clock.Advance(exchangecooldown.BinanceMinimumIPBan + time.Second)
	if err := call(); err != nil {
		t.Fatalf("fresh execute 2xx: %v", err)
	}
	if recorder.count() != 2 || calls.Load() != 2 {
		t.Fatalf("execute recovery mismatch: events=%d calls=%d", recorder.count(), calls.Load())
	}
}

// roundTripFunc lets a test drive the helper without a real server, and lets a
// test observe exactly how the injected client is used (counts, bytes read).
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// clientWith builds a Client whose http.Client uses rt, proving requests flow
// through the injected client and not any global.
func clientWith(rt roundTripFunc) *Client {
	return New(Config{HTTPClient: &http.Client{Transport: rt}})
}

func respWith(status int, hdr http.Header, body string) *http.Response {
	if hdr == nil {
		hdr = http.Header{}
	}
	return &http.Response{
		StatusCode: status,
		Header:     hdr,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// --- 1. successful public GET with JSON decode ---

func TestDoJSONSuccessDecodesBody(t *testing.T) {
	const payload = `{"timezone":"UTC","serverTime":123,"symbols":[{"symbol":"BTCUSDT"}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/exchangeInfo" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		_, _ = io.WriteString(w, payload)
	}))
	defer srv.Close()

	c := New(Config{HTTPClient: srv.Client(), FuturesBaseURL: srv.URL})

	var out struct {
		Timezone   string `json:"timezone"`
		ServerTime int64  `json:"serverTime"`
		Symbols    []struct {
			Symbol string `json:"symbol"`
		} `json:"symbols"`
	}
	res, err := c.DoJSON(context.Background(), RequestSpec{
		Name:    "futures_exchange_info",
		Product: ProductFutures,
		Path:    "/fapi/v1/exchangeInfo",
		Pool:    PoolFuturesIP,
	}, &out)
	if err != nil {
		t.Fatalf("DoJSON err: %v", err)
	}
	if res.StatusCode != 200 || res.Class != ClassOK {
		t.Fatalf("status/class = %d/%d", res.StatusCode, res.Class)
	}
	if out.Timezone != "UTC" || out.ServerTime != 123 || len(out.Symbols) != 1 || out.Symbols[0].Symbol != "BTCUSDT" {
		t.Fatalf("decode mismatch: %+v", out)
	}
}

// --- 2. non-2xx returns a safe bounded summary and does NOT read whole body ---

type countingReader struct {
	r io.Reader
	n *int
}

func (c countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	*c.n += n
	return n, err
}

func TestNon2xxBodyIsBoundedAndNotFullyRead(t *testing.T) {
	huge := strings.Repeat("x", 100_000)
	var read int
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Header:     http.Header{},
			Body:       io.NopCloser(countingReader{r: strings.NewReader(huge), n: &read}),
		}, nil
	})

	res, err := c.Do(context.Background(), RequestSpec{Name: "x", Path: "/x"})
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if read > maxErrorSnippetBytes+1 {
		t.Fatalf("read %d bytes; must not exceed %d (unbounded read)", read, maxErrorSnippetBytes+1)
	}
	if strings.Contains(res.BodySnippet, huge[:100]) {
		t.Fatalf("diagnostic field retained raw response material: %q", res.BodySnippet)
	}
	if res.BodySnippet != "reason=private_http_invalid_error_envelope" {
		t.Fatalf("malformed/truncated response must retain only a generic reason: %q", res.BodySnippet)
	}
}

// --- 3. Binance {"code","msg"} envelope parsed ---

func TestBinanceErrorEnvelopeParsed(t *testing.T) {
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusBadRequest, nil, `{"code":-1121,"msg":"Invalid symbol."}`), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if res.BinanceCode != -1121 || res.BinanceMsg != "Invalid symbol." {
		t.Fatalf("envelope mismatch: code=%d msg=%q", res.BinanceCode, res.BinanceMsg)
	}
	if res.Class != ClassClientError {
		t.Fatalf("expected ClassClientError, got %d", res.Class)
	}
}

// --- 4. 429 with Retry-After ⇒ cooldown with parsed duration ---

func Test429WithRetryAfter(t *testing.T) {
	h := http.Header{}
	h.Set("Retry-After", "120")
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusTooManyRequests, h, ``), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if res.Class != ClassRateLimited || !res.ShouldCooldown {
		t.Fatalf("class=%d cooldown=%v", res.Class, res.ShouldCooldown)
	}
	if !res.RetryAfterPresent || res.RetryAfter != 120*time.Second {
		t.Fatalf("retry-after present=%v dur=%v", res.RetryAfterPresent, res.RetryAfter)
	}
	if res.RetryAfterMissingFallbackRequired {
		t.Fatalf("fallback should not be required when Retry-After present")
	}
	if got := res.CooldownDuration(); got != 120*time.Second {
		t.Fatalf("cooldown duration = %v, want 120s", got)
	}
}

// --- 5. 429 without Retry-After ⇒ cooldown with fallback-required flag ---

func Test429WithoutRetryAfter(t *testing.T) {
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusTooManyRequests, nil, ``), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if !res.ShouldCooldown || res.RetryAfterPresent {
		t.Fatalf("cooldown=%v present=%v", res.ShouldCooldown, res.RetryAfterPresent)
	}
	if !res.RetryAfterMissingFallbackRequired {
		t.Fatalf("fallback-required flag should be set")
	}
	if got := res.CooldownDuration(); got != fallbackCooldown {
		t.Fatalf("cooldown duration = %v, want fallback %v", got, fallbackCooldown)
	}
}

// --- 6. 418 ⇒ ban/cooldown ---

func Test418IPBan(t *testing.T) {
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusTeapot, nil, ``), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if res.Class != ClassIPBanned || !res.ShouldCooldown {
		t.Fatalf("class=%d cooldown=%v", res.Class, res.ShouldCooldown)
	}
}

// TestPublicCall418UsesInjectedSharedCooldown is the Core-level regression for
// the Whole-Audit-2 defect. The real PublicCall path must trip the injected
// app owner (not the legacy package singleton), enforce the official two-minute
// floor with no timing, and reject subsequent I/O until fake-clock expiry.
func TestPublicCall418UsesInjectedSharedCooldown(t *testing.T) {
	exchangecooldown.ResetForTest(exchangecooldown.ExchangeBinance)
	t.Cleanup(func() { exchangecooldown.ResetForTest(exchangecooldown.ExchangeBinance) })

	clock := &fakeClock{t: baseTime}
	shared := ratelimit.NewCooldown(clock.now)
	calls := 0
	c := New(Config{
		HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				return respWith(http.StatusTeapot, nil, `{"code":-1003,"msg":"IP banned"}`), nil
			}
			return respWith(http.StatusOK, nil, `[]`), nil
		})},
		SharedCooldown: shared,
		Now:            clock.now,
	})
	if c.SharedCooldown() != shared {
		t.Fatal("Core must retain the exact injected shared cooldown object")
	}

	_, status, err := c.PublicCall(context.Background(), ProductFutures, http.MethodGet, "/fapi/v1/ticker/bookTicker", nil)
	if status != http.StatusTeapot || err == nil {
		t.Fatalf("trigger status/err = %d/%v, want 418 and shared-cooldown error", status, err)
	}
	wantUntil := baseTime.Add(exchangecooldown.BinanceMinimumIPBan)
	if got := shared.Until(); !got.Equal(wantUntil) {
		t.Fatalf("timing-less 418 banUntil=%s, want exact two-minute floor %s", got, wantUntil)
	}

	clock.t = wantUntil.Add(-time.Nanosecond)
	before := calls
	_, _, err = c.PublicCall(context.Background(), ProductSpot, http.MethodGet, "/api/v3/ticker/bookTicker", nil)
	var blocked *ratelimit.CooldownError
	if !errors.As(err, &blocked) {
		t.Fatalf("pre-expiry err=%T %v, want typed shared cooldown", err, err)
	}
	if calls != before {
		t.Fatalf("pre-expiry call performed network I/O: calls %d -> %d", before, calls)
	}

	clock.t = wantUntil
	_, status, err = c.PublicCall(context.Background(), ProductSpot, http.MethodGet, "/api/v3/ticker/bookTicker", nil)
	if err != nil || status != http.StatusOK || calls != before+1 {
		t.Fatalf("at-expiry call status/err/calls=%d/%v/%d, want 200/nil/%d", status, err, calls, before+1)
	}
}

// TestPublicCall418ConcurrentDeadlinesExtendOnly proves independently that
// multiple requests already in flight cannot race a shorter response over a
// longer observed ban. All calls pass admission before any response is released.
func TestPublicCall418ConcurrentDeadlinesExtendOnly(t *testing.T) {
	clock := &fakeClock{t: baseTime}
	shared := ratelimit.NewCooldown(clock.now)
	arrived := make(chan struct{}, 3)
	release := make(chan struct{})
	deadlines := []time.Time{baseTime.Add(3 * time.Minute), baseTime.Add(10 * time.Minute), baseTime.Add(5 * time.Minute)}

	var wg sync.WaitGroup
	for _, deadline := range deadlines {
		deadline := deadline
		c := New(Config{
			HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				arrived <- struct{}{}
				<-release
				body := `{"code":-1003,"msg":"IP banned until ` +
					fmt.Sprintf("%d", deadline.UnixMilli()) + `."}`
				return respWith(http.StatusTeapot, nil, body), nil
			})},
			SharedCooldown: shared,
			Now:            clock.now,
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, _ = c.PublicCall(context.Background(), ProductFutures, http.MethodGet, "/fapi/v1/ticker/bookTicker", nil)
		}()
	}
	for range deadlines {
		<-arrived
	}
	close(release)
	wg.Wait()

	want := deadlines[1]
	if got := shared.Until(); !got.Equal(want) {
		t.Fatalf("concurrent extend-only deadline=%s, want longest %s", got, want)
	}
	shared.Trip(baseTime.Add(4*time.Minute), "shorter-existing-signal")
	if got := shared.Until(); !got.Equal(want) {
		t.Fatalf("shorter repeated signal shortened deadline to %s, want %s", got, want)
	}
}

// TestPublicCall429PreservesExistingFloor pins the non-418 contract: injecting
// the shared owner changes topology, not the established 60-second 429 policy.
func TestPublicCall429PreservesExistingFloor(t *testing.T) {
	clock := &fakeClock{t: baseTime}
	shared := ratelimit.NewCooldown(clock.now)
	c := New(Config{
		HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return respWith(http.StatusTooManyRequests, nil, `{"code":-1003,"msg":"too many"}`), nil
		})},
		SharedCooldown: shared,
		Now:            clock.now,
	})
	_, status, err := c.PublicCall(context.Background(), ProductSpot, http.MethodGet, "/api/v3/ticker/bookTicker", nil)
	if status != http.StatusTooManyRequests || err == nil {
		t.Fatalf("429 status/err=%d/%v", status, err)
	}
	if got, want := shared.Until(), baseTime.Add(exchangecooldown.MinCooldown); !got.Equal(want) {
		t.Fatalf("429 deadline=%s, want preserved floor %s", got, want)
	}
}

// TestServerTimeUsesInjectedSharedCooldown is the server-time regression for
// the venue-wide owner contract. DoJSON is the path used by ServerTimeSync; a
// futures /time 418 must trip the exact injected owner, and every subsequent
// DoJSON/PublicCall must fail admission without reaching the transport until
// the fake-clock deadline expires.
func TestServerTimeUsesInjectedSharedCooldown(t *testing.T) {
	clock := &fakeClock{t: baseTime}
	shared := ratelimit.NewCooldown(clock.now)
	calls := 0
	c := New(Config{
		HTTPClient: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				if req.URL.Path != FuturesServerTimePath {
					t.Fatalf("first path=%q, want %q", req.URL.Path, FuturesServerTimePath)
				}
				return respWith(http.StatusTeapot, nil, `{"code":-1003,"msg":"IP banned"}`), nil
			}
			return respWith(http.StatusOK, nil, fmt.Sprintf(`{"serverTime":%d}`, clock.t.UnixMilli())), nil
		})},
		SharedCooldown: shared,
		Now:            clock.now,
	})
	syncer := NewServerTimeSync(c, ServerTimeSyncOptions{Clock: clock.now})

	if err := syncer.RefreshFutures(context.Background()); err == nil {
		t.Fatal("timing-less futures /time 418 returned nil error")
	}
	wantUntil := baseTime.Add(exchangecooldown.BinanceMinimumIPBan)
	if got := shared.Until(); !got.Equal(wantUntil) {
		t.Fatalf("server-time 418 banUntil=%s, want exact floor %s", got, wantUntil)
	}

	before := calls
	if err := syncer.RefreshSpot(context.Background()); err == nil {
		t.Fatal("spot /time admitted while shared ban was active")
	}
	if _, _, err := c.PublicCall(context.Background(), ProductFutures, http.MethodGet, "/fapi/v1/ticker/bookTicker", nil); err == nil {
		t.Fatal("Core PublicCall admitted while server-time-originated ban was active")
	}
	if calls != before {
		t.Fatalf("active server-time ban performed network I/O: calls %d -> %d", before, calls)
	}

	clock.t = wantUntil.Add(-time.Nanosecond)
	if err := syncer.RefreshSpot(context.Background()); err == nil {
		t.Fatal("spot /time admitted just before expiry")
	}
	if calls != before {
		t.Fatalf("pre-expiry refresh performed network I/O: calls %d -> %d", before, calls)
	}

	clock.t = wantUntil
	if err := syncer.RefreshSpot(context.Background()); err != nil {
		t.Fatalf("spot /time did not resume at expiry: %v", err)
	}
	if calls != before+1 {
		t.Fatalf("at-expiry calls=%d, want %d", calls, before+1)
	}
}

func TestServerTime429PreservesExistingFloor(t *testing.T) {
	clock := &fakeClock{t: baseTime}
	shared := ratelimit.NewCooldown(clock.now)
	c := New(Config{
		HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return respWith(http.StatusTooManyRequests, nil, `{"code":-1003,"msg":"too many"}`), nil
		})},
		SharedCooldown: shared,
		Now:            clock.now,
	})
	syncer := NewServerTimeSync(c, ServerTimeSyncOptions{Clock: clock.now})
	if err := syncer.RefreshSpot(context.Background()); err == nil {
		t.Fatal("server-time 429 returned nil error")
	}
	if got, want := shared.Until(), baseTime.Add(exchangecooldown.MinCooldown); !got.Equal(want) {
		t.Fatalf("server-time 429 deadline=%s, want preserved floor %s", got, want)
	}
}

// --- 7. 403 WAF-like classified separately ---

func Test403WAFForbidden(t *testing.T) {
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusForbidden, nil, `<html>blocked</html>`), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if res.Class != ClassWAFForbidden {
		t.Fatalf("expected ClassWAFForbidden, got %d", res.Class)
	}
	if !res.ShouldCooldown {
		t.Fatalf("403 should signal a conservative cooldown")
	}
}

// --- 8/9/10. error-code classification (-1003 / -1015 / -1008) ---

func TestErrorCodeClassification(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   ResponseClass
	}{
		{"-1003 rate limit", http.StatusTooManyRequests, `{"code":-1003,"msg":"Too much request weight used."}`, ClassRateLimited},
		{"-1015 order count", http.StatusBadRequest, `{"code":-1015,"msg":"Too many new orders."}`, ClassOrderLimited},
		{"-1008 futures overload", http.StatusBadRequest, `{"code":-1008,"msg":"Server is currently overloaded."}`, ClassServerOverloaded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := clientWith(func(*http.Request) (*http.Response, error) {
				return respWith(tc.status, nil, tc.body), nil
			})
			res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
			if res.Class != tc.want {
				t.Fatalf("class = %d, want %d", res.Class, tc.want)
			}
			if !res.ShouldCooldown {
				t.Fatalf("%s should signal cooldown", tc.name)
			}
		})
	}
}

// --- 5xx retryable server error ---

func Test5xxRetryable(t *testing.T) {
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusServiceUnavailable, nil, ``), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if res.Class != ClassServerError || !res.Retryable {
		t.Fatalf("class=%d retryable=%v", res.Class, res.Retryable)
	}
	if res.ShouldCooldown {
		t.Fatalf("5xx should use backoff, not a rate-limit cooldown")
	}
}

// --- 11/12/13/14. rate-limit header parsing ---

func TestWeightHeaderParsing(t *testing.T) {
	h := http.Header{}
	h.Set("X-MBX-USED-WEIGHT-1M", "57")
	h.Set("X-MBX-USED-WEIGHT-10S", "9")
	h.Set("X-MBX-ORDER-COUNT-1M", "12")
	h.Set("X-SAPI-USED-IP-WEIGHT-1M", "3400")
	h.Set("X-SAPI-USED-UID-WEIGHT-1M", "777")
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusOK, h, `{}`), nil
	})
	res, err := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	w := res.Weights
	if w.UsedWeight["1M"] != 57 || w.UsedWeight["10S"] != 9 {
		t.Fatalf("used-weight: %+v", w.UsedWeight)
	}
	if w.OrderCount["1M"] != 12 {
		t.Fatalf("order-count: %+v", w.OrderCount)
	}
	if !w.SAPIUsedIPPresent || w.SAPIUsedIPWeight1M != 3400 {
		t.Fatalf("sapi ip: present=%v val=%d", w.SAPIUsedIPPresent, w.SAPIUsedIPWeight1M)
	}
	if !w.SAPIUsedUIDPresent || w.SAPIUsedUIDWeight1M != 777 {
		t.Fatalf("sapi uid: present=%v val=%d", w.SAPIUsedUIDPresent, w.SAPIUsedUIDWeight1M)
	}
}

func TestSAPIWeightAbsentNotPresent(t *testing.T) {
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusOK, nil, `{}`), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if res.Weights.SAPIUsedIPPresent || res.Weights.SAPIUsedUIDPresent {
		t.Fatalf("SAPI weights should be absent")
	}
}

// --- 15. context cancellation respected ---

func TestContextCancellationRespected(t *testing.T) {
	c := clientWith(func(req *http.Request) (*http.Response, error) {
		// Honor the request context like a real transport would.
		return nil, req.Context().Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Do(ctx, RequestSpec{Path: "/x"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// --- 16. no global client: requests flow through the injected client ---

func TestInjectedClientIsUsedNoGlobal(t *testing.T) {
	calls := 0
	c := clientWith(func(*http.Request) (*http.Response, error) {
		calls++
		return respWith(http.StatusOK, nil, `{}`), nil
	})
	if _, err := c.Do(context.Background(), RequestSpec{Path: "/x"}); err != nil {
		t.Fatalf("err: %v", err)
	}
	if calls != 1 {
		t.Fatalf("injected transport used %d times, want 1", calls)
	}

	// A second Client is fully independent (no shared global state).
	other := New(Config{})
	if other.http == c.http {
		t.Fatalf("two Clients unexpectedly share an http.Client")
	}
	if other.spotBaseURL != DefaultSpotBaseURL || other.futuresBaseURL != DefaultFuturesBaseURL {
		t.Fatalf("default base URLs not applied: %q / %q", other.spotBaseURL, other.futuresBaseURL)
	}
}

// --- 17. request metadata carries the pool, host, query, signed/mutation flags ---

func TestRequestMetadataCarriesPoolAndHost(t *testing.T) {
	// pool is pure metadata the caller owns; the helper never rewrites it.
	specs := []struct {
		spec RequestSpec
		pool WeightPool
	}{
		{RequestSpec{Name: "spot_book", Product: ProductSpot, Pool: PoolSpotIP}, PoolSpotIP},
		{RequestSpec{Name: "fut_prem", Product: ProductFutures, Pool: PoolFuturesIP}, PoolFuturesIP},
		{RequestSpec{Name: "margin_pairs", Product: ProductSAPI, Pool: PoolSAPIIP}, PoolSAPIIP},
		{RequestSpec{Name: "margin_inv", Product: ProductSAPI, Pool: PoolSAPIUID}, PoolSAPIUID},
		{RequestSpec{Name: "new_order", Product: ProductSpot, Pool: PoolOrderCount}, PoolOrderCount},
	}
	for _, s := range specs {
		if s.spec.Pool != s.pool {
			t.Fatalf("%s pool = %d, want %d", s.spec.Name, s.spec.Pool, s.pool)
		}
	}

	// host selection: spot+SAPI use the spot base URL, futures uses the futures one.
	c := New(Config{SpotBaseURL: "https://spot.test", FuturesBaseURL: "https://fut.test"})
	if got := c.baseURL(ProductSpot); got != "https://spot.test" {
		t.Fatalf("spot host = %q", got)
	}
	if got := c.baseURL(ProductSAPI); got != "https://spot.test" {
		t.Fatalf("sapi host = %q (should share spot host)", got)
	}
	if got := c.baseURL(ProductFutures); got != "https://fut.test" {
		t.Fatalf("futures host = %q", got)
	}
}

// --- optional: query encoding lands on the wire ---

func TestQueryEncoding(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()

	c := New(Config{HTTPClient: srv.Client(), FuturesBaseURL: srv.URL})
	q := url.Values{}
	q.Set("symbol", "BTCUSDT")
	q.Set("limit", "100")
	if _, err := c.Do(context.Background(), RequestSpec{Product: ProductFutures, Path: "/fapi/v1/depth", Query: q}); err != nil {
		t.Fatalf("err: %v", err)
	}
	if gotQuery.Get("symbol") != "BTCUSDT" || gotQuery.Get("limit") != "100" {
		t.Fatalf("query not encoded: %v", gotQuery)
	}
}

// --- Do reads the full 2xx body unbounded (io.ReadAll, no cap) ---

// TestDoSuccessBodyUnboundedNoCap proves the Do/DoJSON path does not enforce a
// fixed response-size cap: a large 2xx body is read in full (never
// ErrResponseTooLarge, never truncated).
func TestDoSuccessBodyUnboundedNoCap(t *testing.T) {
	// 32 MiB + 4 KiB: comfortably above BOTH the old 16 MiB cap and the largest
	// real full-market Binance dump (~17 MB). This pins
	// "no cap" broadly — any reintroduced ceiling at or below 32 MiB fails here,
	// closing the gap where a cap between ~16.78 MB and ~17 MB could pass a
	// 16-MiB-sized test yet still bite a real full-market read.
	const size = (32 << 20) + 4096
	payload := strings.Repeat("a", size)
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusOK, nil, payload), nil
	})
	res, err := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if err != nil {
		t.Fatalf("large 2xx body must not error (unbounded read expected), got %v", err)
	}
	if len(res.Body) != size {
		t.Fatalf("body truncated: got %d bytes, want %d", len(res.Body), size)
	}
}

// --- optional: malformed JSON error body still classifies by status ---

func TestMalformedErrorBody(t *testing.T) {
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusTooManyRequests, nil, `not json at all`), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if res.BinanceCode != 0 || res.BinanceMsg != "" {
		t.Fatalf("malformed body should yield empty envelope: code=%d msg=%q", res.BinanceCode, res.BinanceMsg)
	}
	if res.Class != ClassRateLimited {
		t.Fatalf("status-based classification should still apply: class=%d", res.Class)
	}
}

// --- optional: Retry-After HTTP-date form ---

func TestRetryAfterHTTPDate(t *testing.T) {
	h := http.Header{}
	h.Set("Retry-After", time.Now().Add(90*time.Second).UTC().Format(http.TimeFormat))
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusTooManyRequests, h, ``), nil
	})
	res, _ := c.Do(context.Background(), RequestSpec{Path: "/x"})
	if !res.RetryAfterPresent {
		t.Fatalf("date-form Retry-After should be present")
	}
	// Allow for the second of clock drift between header build and parse.
	if res.RetryAfter < 80*time.Second || res.RetryAfter > 95*time.Second {
		t.Fatalf("date-form Retry-After parsed to %v, want ~90s", res.RetryAfter)
	}
}

// --- optional: fail-closed on signed + mutation ---

func TestFailClosedSignedAndMutation(t *testing.T) {
	calls := 0
	c := clientWith(func(*http.Request) (*http.Response, error) {
		calls++
		return respWith(http.StatusOK, nil, `{}`), nil
	})
	if _, err := c.Do(context.Background(), RequestSpec{Path: "/x", Signed: true}); !errors.Is(err, ErrSigningNotImplemented) {
		t.Fatalf("signed: expected ErrSigningNotImplemented, got %v", err)
	}
	if _, err := c.Do(context.Background(), RequestSpec{Path: "/x", Mutation: true}); !errors.Is(err, ErrMutationNotSupported) {
		t.Fatalf("mutation: expected ErrMutationNotSupported, got %v", err)
	}
	if calls != 0 {
		t.Fatalf("fail-closed rejections must not issue a request; got %d calls", calls)
	}
}
