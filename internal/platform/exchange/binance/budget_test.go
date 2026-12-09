package binance

import (
	"context"
	"net/http"
	"testing"
	"time"
)

// fakeClock is a deterministic, manually-advanced clock for the budget owner.
type fakeClock struct{ t time.Time }

func (f *fakeClock) now() time.Time { return f.t }

var baseTime = time.Date(2026, 6, 19, 0, 0, 0, 0, time.UTC)

// feed drives a fake response through Do (so the full header-parse / classify /
// cooldown path runs) and then ingests the Result into the owner under spec.
func feed(t *testing.T, o *BudgetOwner, spec RequestSpec, status int, hdr http.Header, body string) *Result {
	t.Helper()
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(status, hdr, body), nil
	})
	res, _ := c.Do(context.Background(), spec)
	o.Observe(spec, res)
	return res
}

func usedWeightHdr(values map[string]string) http.Header {
	h := http.Header{}
	for k, v := range values {
		h.Set(k, v)
	}
	return h
}

// --- 1. usage headers update the correct pool ---

func TestUsageHeadersUpdateCorrectPool(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)
	feed(t, o, RequestSpec{Path: "/fapi/v1/exchangeInfo", Product: ProductFutures, Pool: PoolFuturesIP},
		http.StatusOK, usedWeightHdr(map[string]string{"X-MBX-USED-WEIGHT-1M": "57"}), `{}`)

	snap := o.Snapshot()
	u, ok := snap.Usage[PoolFuturesIP]
	if !ok {
		t.Fatalf("futures IP usage not recorded")
	}
	if u.Used != 57 || u.Interval != "1M" || u.HeaderSource != "X-MBX-USED-WEIGHT-1M" {
		t.Fatalf("usage mismatch: %+v", u)
	}
	if u.ObservedAt != baseTime || u.UpdatedAt != baseTime {
		t.Fatalf("timestamps not from injected clock: %+v", u)
	}
	if _, other := snap.Usage[PoolSpotIP]; other {
		t.Fatalf("spot IP usage should be empty")
	}
}

// --- 2. spot API IP and futures API IP state do not mix ---

func TestSpotAndFuturesIPDoNotMix(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)
	// Both responses carry the SAME header name (X-MBX-USED-WEIGHT-1M); only the
	// declared pool distinguishes them.
	feed(t, o, RequestSpec{Path: "/api/v3/ticker/bookTicker", Product: ProductSpot, Pool: PoolSpotIP},
		http.StatusOK, usedWeightHdr(map[string]string{"X-MBX-USED-WEIGHT-1M": "10"}), `{}`)
	feed(t, o, RequestSpec{Path: "/fapi/v1/ticker/bookTicker", Product: ProductFutures, Pool: PoolFuturesIP},
		http.StatusOK, usedWeightHdr(map[string]string{"X-MBX-USED-WEIGHT-1M": "20"}), `{}`)

	snap := o.Snapshot()
	if snap.Usage[PoolSpotIP].Used != 10 {
		t.Fatalf("spot IP used = %d, want 10", snap.Usage[PoolSpotIP].Used)
	}
	if snap.Usage[PoolFuturesIP].Used != 20 {
		t.Fatalf("futures IP used = %d, want 20", snap.Usage[PoolFuturesIP].Used)
	}
}

// --- 3. SAPI IP and SAPI UID state do not mix ---

func TestSAPIIPAndUIDDoNotMix(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)
	// A response that carries BOTH SAPI weight headers. Observing under the IP
	// pool must record only the IP weight; the UID pool stays empty.
	both := usedWeightHdr(map[string]string{
		"X-SAPI-USED-IP-WEIGHT-1M":  "3400",
		"X-SAPI-USED-UID-WEIGHT-1M": "777",
	})
	feed(t, o, RequestSpec{Path: "/sapi/v1/margin/allPairs", Product: ProductSAPI, Pool: PoolSAPIIP},
		http.StatusOK, both, `{}`)

	snap := o.Snapshot()
	ip := snap.Usage[PoolSAPIIP]
	if ip.Used != 3400 || ip.HeaderSource != "X-SAPI-USED-IP-WEIGHT-1M" {
		t.Fatalf("SAPI IP usage mismatch: %+v", ip)
	}
	if _, ok := snap.Usage[PoolSAPIUID]; ok {
		t.Fatalf("observing under SAPI IP must not populate the SAPI UID pool")
	}

	// Now a UID-limited call records only the UID pool.
	feed(t, o, RequestSpec{Path: "/sapi/v1/margin/available-inventory", Product: ProductSAPI, Pool: PoolSAPIUID},
		http.StatusOK, both, `{}`)
	snap = o.Snapshot()
	uid := snap.Usage[PoolSAPIUID]
	if uid.Used != 777 || uid.HeaderSource != "X-SAPI-USED-UID-WEIGHT-1M" {
		t.Fatalf("SAPI UID usage mismatch: %+v", uid)
	}
	if snap.Usage[PoolSAPIIP].Used != 3400 {
		t.Fatalf("SAPI IP usage should be unchanged: %+v", snap.Usage[PoolSAPIIP])
	}
}

// --- 4. order-count state is independent from read-only weight pools ---

func TestOrderCountIndependent(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)
	// Response carries both an order-count and a used-weight header; observing
	// under the order-count pool records only order-count.
	h := usedWeightHdr(map[string]string{
		"X-MBX-ORDER-COUNT-1M": "12",
		"X-MBX-USED-WEIGHT-1M": "40",
	})
	feed(t, o, RequestSpec{Path: "/fapi/v1/order", Product: ProductFutures, Pool: PoolOrderCount},
		http.StatusOK, h, `{}`)

	snap := o.Snapshot()
	oc := snap.Usage[PoolOrderCount]
	if oc.Used != 12 || oc.HeaderSource != "X-MBX-ORDER-COUNT-1M" {
		t.Fatalf("order-count usage mismatch: %+v", oc)
	}
	if _, ok := snap.Usage[PoolSpotIP]; ok {
		t.Fatalf("spot IP pool should be untouched by an order-count observation")
	}
	if _, ok := snap.Usage[PoolFuturesIP]; ok {
		t.Fatalf("futures IP pool should be untouched by an order-count observation")
	}
}

// --- 5/6/7. status-driven cooldowns trip the intended pool ---

func TestStatusCooldownsTripIntendedPool(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		pool   WeightPool
		want   ResponseClass
	}{
		{"429 rate limit", http.StatusTooManyRequests, ``, PoolFuturesIP, ClassRateLimited},
		{"418 IP ban", http.StatusTeapot, ``, PoolSpotIP, ClassIPBanned},
		{"403 WAF", http.StatusForbidden, `<html>blocked</html>`, PoolSAPIIP, ClassWAFForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := &fakeClock{t: baseTime}
			o := NewBudgetOwner(clk.now)
			feed(t, o, RequestSpec{Path: "/x", Pool: tc.pool}, tc.status, nil, tc.body)

			if !o.InCooldown(tc.pool) {
				t.Fatalf("pool %d should be in cooldown", tc.pool)
			}
			snap := o.Snapshot()
			cd := snap.Cooldown[tc.pool]
			if cd.Class != tc.want {
				t.Fatalf("class = %d, want %d", cd.Class, tc.want)
			}
			if cd.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d", cd.StatusCode, tc.status)
			}
			// No other pool was tripped.
			for p := PoolSpotIP; p <= PoolOrderCount; p++ {
				if p != tc.pool && snap.InCooldown(p) {
					t.Fatalf("unexpected cooldown on pool %d", p)
				}
			}
		})
	}
}

// --- 8/9/10. Binance error-code cooldowns trip the intended pool ---

func TestErrorCodeCooldownsTripIntendedPool(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		pool   WeightPool
		code   int
		want   ResponseClass
	}{
		{"-1003 weight", http.StatusTooManyRequests, `{"code":-1003,"msg":"Too much request weight used."}`, PoolSpotIP, -1003, ClassRateLimited},
		{"-1015 orders", http.StatusBadRequest, `{"code":-1015,"msg":"Too many new orders."}`, PoolOrderCount, -1015, ClassOrderLimited},
		{"-1008 overload", http.StatusBadRequest, `{"code":-1008,"msg":"Server is currently overloaded."}`, PoolFuturesIP, -1008, ClassServerOverloaded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := &fakeClock{t: baseTime}
			o := NewBudgetOwner(clk.now)
			feed(t, o, RequestSpec{Path: "/x", Pool: tc.pool}, tc.status, nil, tc.body)

			if !o.InCooldown(tc.pool) {
				t.Fatalf("pool %d should be in cooldown after %s", tc.pool, tc.name)
			}
			cd := o.Snapshot().Cooldown[tc.pool]
			if cd.Class != tc.want || cd.BinanceCode != tc.code {
				t.Fatalf("class=%d code=%d, want class=%d code=%d", cd.Class, cd.BinanceCode, tc.want, tc.code)
			}
		})
	}
}

// --- 11. Retry-After seconds reflected ---

func TestRetryAfterSecondsReflected(t *testing.T) {
	clk := &fakeClock{t: baseTime}
	o := NewBudgetOwner(clk.now)
	h := http.Header{}
	h.Set("Retry-After", "120")
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolFuturesIP}, http.StatusTooManyRequests, h, ``)

	snap := o.Snapshot()
	cd := snap.Cooldown[PoolFuturesIP]
	if !cd.RetryAfterPresent || cd.RetryAfter != 120*time.Second {
		t.Fatalf("retry-after present=%v dur=%v", cd.RetryAfterPresent, cd.RetryAfter)
	}
	ends, ok := snap.CooldownEndsAt(PoolFuturesIP)
	if !ok || !ends.Equal(baseTime.Add(120*time.Second)) {
		t.Fatalf("ends-at = %v (ok=%v), want base+120s", ends, ok)
	}
}

// --- 12. Retry-After HTTP-date reflected ---

func TestRetryAfterHTTPDateReflected(t *testing.T) {
	clk := &fakeClock{t: baseTime}
	o := NewBudgetOwner(clk.now)
	h := http.Header{}
	// Retry-After parsing uses time.Until against the wall clock; build the
	// header ~90s into the real future so the parsed duration lands near 90s.
	h.Set("Retry-After", time.Now().Add(90*time.Second).UTC().Format(http.TimeFormat))
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSpotIP}, http.StatusTooManyRequests, h, ``)

	cd := o.Snapshot().Cooldown[PoolSpotIP]
	if !cd.RetryAfterPresent {
		t.Fatalf("date-form Retry-After should be present")
	}
	if cd.RetryAfter < 80*time.Second || cd.RetryAfter > 95*time.Second {
		t.Fatalf("date-form Retry-After = %v, want ~90s", cd.RetryAfter)
	}
	// Cooldown end is the injected-clock base plus the parsed duration.
	if !cd.EndsAt.After(baseTime.Add(80 * time.Second)) {
		t.Fatalf("ends-at %v should be > base+80s", cd.EndsAt)
	}
}

// --- 13. missing Retry-After uses the conservative fallback ---

func TestMissingRetryAfterFallback(t *testing.T) {
	clk := &fakeClock{t: baseTime}
	o := NewBudgetOwner(clk.now)
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSpotIP}, http.StatusTooManyRequests, nil, ``)

	snap := o.Snapshot()
	cd := snap.Cooldown[PoolSpotIP]
	if cd.RetryAfterPresent || cd.RetryAfter != 0 {
		t.Fatalf("retry-after should be absent: present=%v dur=%v", cd.RetryAfterPresent, cd.RetryAfter)
	}
	ends, _ := snap.CooldownEndsAt(PoolSpotIP)
	if !ends.Equal(baseTime.Add(fallbackCooldown)) {
		t.Fatalf("ends-at = %v, want base+fallback(%v)", ends, fallbackCooldown)
	}
}

// --- 14. 60-second floor: a short Retry-After is floored, raw value preserved ---

func TestSixtySecondFloor(t *testing.T) {
	clk := &fakeClock{t: baseTime}
	o := NewBudgetOwner(clk.now)
	h := http.Header{}
	h.Set("Retry-After", "5") // below the 60s floor
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolFuturesIP}, http.StatusTooManyRequests, h, ``)

	snap := o.Snapshot()
	cd := snap.Cooldown[PoolFuturesIP]
	// Raw Retry-After is preserved as observed...
	if cd.RetryAfter != 5*time.Second {
		t.Fatalf("raw Retry-After = %v, want 5s", cd.RetryAfter)
	}
	// ...but the effective cooldown end is floored to 60s.
	ends, _ := snap.CooldownEndsAt(PoolFuturesIP)
	if !ends.Equal(baseTime.Add(fallbackCooldown)) {
		t.Fatalf("ends-at = %v, want base+60s floor", ends)
	}
}

// --- 15. snapshot output cannot mutate internal owner state ---

func TestSnapshotIsIsolated(t *testing.T) {
	clk := &fakeClock{t: baseTime}
	o := NewBudgetOwner(clk.now)
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSpotIP},
		http.StatusOK, usedWeightHdr(map[string]string{"X-MBX-USED-WEIGHT-1M": "42"}), `{}`)
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolFuturesIP}, http.StatusTooManyRequests, nil, ``)

	snap := o.Snapshot()
	// Mutate the returned maps and struct values aggressively.
	delete(snap.Usage, PoolSpotIP)
	snap.Usage[PoolSpotIP] = PoolUsage{Used: -999}
	delete(snap.Cooldown, PoolFuturesIP)
	snap.Cooldown[PoolFuturesIP] = PoolCooldown{}
	snap.LastSignal = LimitSignal{}

	// A fresh snapshot must be unaffected.
	fresh := o.Snapshot()
	if fresh.Usage[PoolSpotIP].Used != 42 {
		t.Fatalf("owner usage was corrupted via snapshot: %+v", fresh.Usage[PoolSpotIP])
	}
	if !fresh.InCooldown(PoolFuturesIP) {
		t.Fatalf("owner cooldown was corrupted via snapshot")
	}
	if !fresh.LastSignal.Present || fresh.LastSignal.Pool != PoolFuturesIP {
		t.Fatalf("owner last-signal was corrupted via snapshot: %+v", fresh.LastSignal)
	}
}

// --- 16. deterministic clock makes active/expired checks stable ---

func TestDeterministicClockActiveExpired(t *testing.T) {
	clk := &fakeClock{t: baseTime}
	o := NewBudgetOwner(clk.now)
	// Trip a 60s-fallback cooldown at base.
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSpotIP}, http.StatusTooManyRequests, nil, ``)

	if !o.InCooldown(PoolSpotIP) {
		t.Fatalf("should be in cooldown at base")
	}

	clk.t = baseTime.Add(59 * time.Second)
	if !o.InCooldown(PoolSpotIP) {
		t.Fatalf("should still be in cooldown at base+59s")
	}
	if !o.Snapshot().InCooldown(PoolSpotIP) {
		t.Fatalf("snapshot should agree at base+59s")
	}

	clk.t = baseTime.Add(61 * time.Second)
	if o.InCooldown(PoolSpotIP) {
		t.Fatalf("cooldown should have expired at base+61s")
	}
	if o.Snapshot().InCooldown(PoolSpotIP) {
		t.Fatalf("snapshot should agree cooldown expired at base+61s")
	}
}

// --- extra: an already-active cooldown is never shortened ---

func TestCooldownNotShortened(t *testing.T) {
	clk := &fakeClock{t: baseTime}
	o := NewBudgetOwner(clk.now)

	long := http.Header{}
	long.Set("Retry-After", "300")
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSpotIP}, http.StatusTooManyRequests, long, ``)

	// A later, shorter signal must not pull the expiry in.
	clk.t = baseTime.Add(10 * time.Second)
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSpotIP}, http.StatusTooManyRequests, nil, ``)

	ends, _ := o.Snapshot().CooldownEndsAt(PoolSpotIP)
	if !ends.Equal(baseTime.Add(300 * time.Second)) {
		t.Fatalf("ends-at = %v, want base+300s (not shortened)", ends)
	}
}

// === BudgetOwner follow-up cases ===

// --- follow-up 1: Observe with a nil Result is a no-op and never panics ---

func TestObserveNilResultIsNoOp(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)
	o.Observe(RequestSpec{Path: "/x", Pool: PoolSpotIP}, nil) // must not panic

	snap := o.Snapshot()
	if len(snap.Usage) != 0 || len(snap.Cooldown) != 0 || snap.LastSignal.Present {
		t.Fatalf("Observe(nil) must record nothing: %+v", snap)
	}
}

// --- follow-up 2: a clean 2xx with no weight headers records no usage / no cooldown ---

func TestObserveMissingWeightMetadataIsNoOp(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)
	feed(t, o, RequestSpec{Path: "/fapi/v1/ping", Product: ProductFutures, Pool: PoolFuturesIP},
		http.StatusOK, nil, `{}`)

	snap := o.Snapshot()
	if _, ok := snap.Usage[PoolFuturesIP]; ok {
		t.Fatalf("no usage row should be created when weight headers are absent")
	}
	if snap.InCooldown(PoolFuturesIP) {
		t.Fatalf("a clean 2xx must not trip a cooldown")
	}
	if snap.LastSignal.Present {
		t.Fatalf("a clean 2xx must not register a limiting signal")
	}
}

// --- follow-up 3: empty / invalid weight metadata is handled safely ---

func TestObserveEmptyAndInvalidWeightMetadata(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)

	// A non-numeric header value is dropped by parseWeightHeaders, so the declared
	// pool sees no usable metadata and recordUsage is a no-op (no panic, and no
	// zero-value usage row is fabricated).
	feed(t, o, RequestSpec{Path: "/x", Product: ProductFutures, Pool: PoolFuturesIP},
		http.StatusOK, usedWeightHdr(map[string]string{"X-MBX-USED-WEIGHT-1M": "not-a-number"}), `{}`)
	if _, ok := o.Snapshot().Usage[PoolFuturesIP]; ok {
		t.Fatalf("an unparseable weight value must not record usage")
	}

	// primaryInterval over an empty / nil interval map reports ok=false rather than
	// panicking or inventing a value.
	if iv, used, ok := primaryInterval(map[string]int{}); ok || iv != "" || used != 0 {
		t.Fatalf("primaryInterval(empty) = (%q,%d,%v), want (\"\",0,false)", iv, used, ok)
	}
	if _, _, ok := primaryInterval(nil); ok {
		t.Fatalf("primaryInterval(nil) should report ok=false")
	}
}

// --- follow-up 3 (cont.): primaryInterval is deterministic ---

func TestPrimaryIntervalDeterministic(t *testing.T) {
	// The "1M" minute window always wins when present (the operational budget window).
	if iv, used, ok := primaryInterval(map[string]int{"1M": 5, "10S": 99}); !ok || iv != "1M" || used != 5 {
		t.Fatalf("1M should win: iv=%q used=%d ok=%v", iv, used, ok)
	}
	// Without 1M, the highest value wins; equal values tie-break on the sorted key
	// ("10S" sorts before "5S" because '1' < '5'), so the result is stable.
	if iv, used, ok := primaryInterval(map[string]int{"10S": 7, "5S": 7}); !ok || used != 7 || iv != "10S" {
		t.Fatalf("tie-break mismatch: iv=%q used=%d ok=%v", iv, used, ok)
	}
}

// --- follow-up 4: a retryable 5xx does NOT create cooldown state at this layer ---

func TestRetryable5xxDoesNotCreateCooldown(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)
	res := feed(t, o, RequestSpec{Path: "/x", Pool: PoolFuturesIP}, http.StatusServiceUnavailable, nil, ``)

	// classify marks 5xx as retryable backoff, NOT a rate-limit cooldown...
	if res.Class != ClassServerError || !res.Retryable || res.ShouldCooldown {
		t.Fatalf("5xx should be retryable, not a cooldown: %+v", res)
	}
	// ...so the BudgetOwner records no cooldown state and no limiting signal.
	snap := o.Snapshot()
	if snap.InCooldown(PoolFuturesIP) {
		t.Fatalf("retryable 5xx must not create cooldown state at the BudgetOwner layer")
	}
	if _, ok := snap.CooldownEndsAt(PoolFuturesIP); ok {
		t.Fatalf("no cooldown record should exist for a retryable 5xx")
	}
	if snap.LastSignal.Present {
		t.Fatalf("retryable 5xx must not register as a limiting signal")
	}
}

// --- follow-up 5: a later LONGER signal extends the cooldown (companion to
// TestCooldownNotShortened, which proves a shorter one never pulls it in) ---

func TestCooldownExtendedByLongerSignal(t *testing.T) {
	clk := &fakeClock{t: baseTime}
	o := NewBudgetOwner(clk.now)

	short := http.Header{}
	short.Set("Retry-After", "90")
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSpotIP}, http.StatusTooManyRequests, short, ``)
	if ends, _ := o.Snapshot().CooldownEndsAt(PoolSpotIP); !ends.Equal(baseTime.Add(90 * time.Second)) {
		t.Fatalf("initial ends-at = %v, want base+90s", ends)
	}

	// 10s later, a longer signal pushes the expiry out to now+300s.
	clk.t = baseTime.Add(10 * time.Second)
	long := http.Header{}
	long.Set("Retry-After", "300")
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSpotIP}, http.StatusTooManyRequests, long, ``)

	ends, _ := o.Snapshot().CooldownEndsAt(PoolSpotIP)
	if !ends.Equal(baseTime.Add(10*time.Second + 300*time.Second)) {
		t.Fatalf("ends-at = %v, want (base+10s)+300s (extended)", ends)
	}
}

// --- follow-up 6: all five pools maintain fully independent usage + cooldown ---

func TestAllFivePoolsIndependent(t *testing.T) {
	o := NewBudgetOwner((&fakeClock{t: baseTime}).now)

	pools := []WeightPool{PoolSpotIP, PoolFuturesIP, PoolSAPIIP, PoolSAPIUID, PoolOrderCount}
	hdr := map[WeightPool]http.Header{
		PoolSpotIP:     usedWeightHdr(map[string]string{"X-MBX-USED-WEIGHT-1M": "11"}),
		PoolFuturesIP:  usedWeightHdr(map[string]string{"X-MBX-USED-WEIGHT-1M": "22"}),
		PoolSAPIIP:     usedWeightHdr(map[string]string{"X-SAPI-USED-IP-WEIGHT-1M": "33"}),
		PoolSAPIUID:    usedWeightHdr(map[string]string{"X-SAPI-USED-UID-WEIGHT-1M": "44"}),
		PoolOrderCount: usedWeightHdr(map[string]string{"X-MBX-ORDER-COUNT-1M": "55"}),
	}
	want := map[WeightPool]int{PoolSpotIP: 11, PoolFuturesIP: 22, PoolSAPIIP: 33, PoolSAPIUID: 44, PoolOrderCount: 55}

	for _, p := range pools {
		feed(t, o, RequestSpec{Path: "/x", Pool: p}, http.StatusOK, hdr[p], `{}`)
	}
	snap := o.Snapshot()
	for _, p := range pools {
		if snap.Usage[p].Used != want[p] {
			t.Fatalf("pool %d used = %d, want %d (pools must not cross-contaminate)", p, snap.Usage[p].Used, want[p])
		}
	}

	// Tripping a cooldown on exactly one pool leaves the other four clear and
	// leaves every pool's usage untouched.
	feed(t, o, RequestSpec{Path: "/x", Pool: PoolSAPIUID}, http.StatusTooManyRequests, nil, ``)
	snap = o.Snapshot()
	for _, p := range pools {
		inCD := snap.InCooldown(p)
		if p == PoolSAPIUID && !inCD {
			t.Fatalf("PoolSAPIUID should be in cooldown")
		}
		if p != PoolSAPIUID && inCD {
			t.Fatalf("pool %d must not be in cooldown (only SAPIUID was tripped)", p)
		}
		if snap.Usage[p].Used != want[p] {
			t.Fatalf("pool %d usage changed after an unrelated cooldown: %d", p, snap.Usage[p].Used)
		}
	}
}
