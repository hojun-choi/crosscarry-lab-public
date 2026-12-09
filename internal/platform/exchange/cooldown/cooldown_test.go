package cooldown

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestTimedPolicyExtendsMonotonically(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 7, 18, 0, 0, 0, 0, time.UTC)}
	gate := NewGate(clock.Now)
	first := gate.TripTimed(ExchangeUpbit, clock.Now().Add(30*time.Second), 418, "live duration", "http-418", "upbit-correlation")
	gate.TripTimed(ExchangeUpbit, clock.Now().Add(10*time.Second), 418, "shorter", "http-418", "shorter-correlation")
	if got := gate.State(ExchangeUpbit); !got.BanUntil.Equal(first.BanUntil) || got.CorrelationID != first.CorrelationID {
		t.Fatalf("shorter response changed timed state: %+v", got)
	}
	gate.TripTimed(ExchangeUpbit, clock.Now().Add(2*time.Minute), 418, "longer", "http-418", "longer-correlation")
	if got := gate.State(ExchangeUpbit); !got.BanUntil.Equal(clock.Now().Add(2 * time.Minute)) {
		t.Fatalf("longer response did not extend: %+v", got)
	}
}

// the Bithumb venue-wide cooldown is FINITE, re-armed per repeat,
// and expiry auto-re-admits with exactly ONE recovery observation (never a
// restart requirement, never an unbounded state).
func TestBithumbVenueWideCooldownIsFiniteAndRecoversOnce(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 7, 18, 0, 0, 0, 0, time.UTC)}
	gate := NewGate(clock.Now)
	var observed []State
	gate.SetObserver(func(s State) { observed = append(observed, s) })

	armed := gate.TripBithumbVenueWide(429, "http-429", "documented-bithumb-block")
	if armed.Mode != ModeTimed || !armed.BanUntil.Equal(clock.Now().Add(BithumbDocumentedBlockCooldown)) {
		t.Fatalf("documented block must arm the finite venue cooldown: %+v", armed)
	}
	var blocked *CooldownError
	if err := gate.Check(ExchangeBithumb); !errors.As(err, &blocked) || blocked.Mode != ModeTimed {
		t.Fatalf("active finite cooldown must refuse: %v", err)
	}

	// A repeat documented block RE-ARMS (extends) the same finite window.
	clock.Advance(10 * time.Minute)
	rearmed := gate.TripBithumbVenueWide(429, "http-429", "documented-bithumb-block")
	if !rearmed.BanUntil.Equal(clock.Now().Add(BithumbDocumentedBlockCooldown)) {
		t.Fatalf("repeat block must re-arm the finite window: %+v", rearmed)
	}

	// Expiry: the FIRST admission check clears the state, admits, and reports
	// exactly one ModeRecovered observation.
	clock.Advance(BithumbDocumentedBlockCooldown + time.Second)
	if err := gate.Check(ExchangeBithumb); err != nil {
		t.Fatalf("expired cooldown must auto-re-admit without restart: %v", err)
	}
	if err := gate.Check(ExchangeBithumb); err != nil {
		t.Fatalf("post-recovery check must stay admitted: %v", err)
	}
	var recoveries int
	for _, s := range observed {
		if s.Mode == ModeRecovered {
			recoveries++
			if s.Venue != ExchangeBithumb || s.Reason != "http-429" || s.BanUntil.IsZero() {
				t.Fatalf("recovery observation lost its evidence fields: %+v", s)
			}
		}
	}
	if recoveries != 1 {
		t.Fatalf("expiry must produce exactly ONE recovery observation, got %d (%+v)", recoveries, observed)
	}
}

func TestExclusiveAdmissionCannotPassAConcurrentTrip(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 7, 18, 0, 0, 0, 0, time.UTC)}
	gate := NewGate(clock.Now)
	releaseFirst, err := gate.BeginExclusiveAdmission(ExchangeBithumb)
	if err != nil {
		t.Fatalf("first admission: %v", err)
	}
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		close(started)
		release, err := gate.BeginExclusiveAdmission(ExchangeBithumb)
		if err == nil {
			release()
		}
		result <- err
	}()
	<-started
	gate.TripBithumbVenueWide(429, "blocked", "http-429")
	releaseFirst()
	var blocked *CooldownError
	if err := <-result; !errors.As(err, &blocked) || blocked.Mode != ModeTimed {
		t.Fatalf("waiting caller bypassed the venue cooldown: %v", err)
	}

	// A held Bithumb request does not serialize an unrelated venue.
	fresh := NewGate(clock.Now)
	releaseBithumb, err := fresh.BeginExclusiveAdmission(ExchangeBithumb)
	if err != nil {
		t.Fatalf("Bithumb admission: %v", err)
	}
	releaseUpbit, err := fresh.BeginExclusiveAdmission(ExchangeUpbit)
	if err != nil {
		t.Fatalf("unrelated Upbit admission: %v", err)
	}
	releaseUpbit()
	releaseBithumb()
}

// shutdown-joins-waiters: a waiter behind an in-flight admission is
// released either by the holder's release or by its OWN ctx ending — never a
// stuck goroutine.
func TestExclusiveAdmissionContextWaiterJoinsOnCancel(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 7, 18, 0, 0, 0, 0, time.UTC)}
	gate := NewGate(clock.Now)
	releaseFirst, err := gate.BeginExclusiveAdmission(ExchangeBithumb)
	if err != nil {
		t.Fatalf("first admission: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	waiterDone := make(chan error, 1)
	go func() {
		_, err := gate.BeginExclusiveAdmissionContext(ctx, ExchangeBithumb)
		waiterDone <- err
	}()
	cancel()
	if err := <-waiterDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter must join with ctx error, got %v", err)
	}

	// The holder's slot is unaffected; release re-admits the next waiter.
	releaseFirst()
	release, err := gate.BeginExclusiveAdmissionContext(context.Background(), ExchangeBithumb)
	if err != nil {
		t.Fatalf("post-release admission: %v", err)
	}
	release()
	release() // idempotent double-release must not corrupt the slot
	releaseAgain, err := gate.BeginExclusiveAdmission(ExchangeBithumb)
	if err != nil {
		t.Fatalf("slot corrupted after double release: %v", err)
	}
	releaseAgain()
}

// owner-scope registry: same-scope exclusivity, different scopes
// coexist, one owner's stop releases only its own scope.
func TestOwnerScopesExclusivityAndIndependence(t *testing.T) {
	scopes := NewOwnerScopes()

	releaseNotice, err := scopes.Acquire(ScopeBithumbNoticeFeed, "listing-notice-monitor")
	if err != nil {
		t.Fatalf("notice-feed acquire: %v", err)
	}
	// Test 5: duplicate notice-feed owner → second Acquire rejected.
	if _, err := scopes.Acquire(ScopeBithumbNoticeFeed, "rogue-second-monitor"); err == nil {
		t.Fatal("second owner of the SAME scope must be rejected")
	}
	// Test 6: notice-feed + public-marketdata owners → both admitted.
	releaseMarket, err := scopes.Acquire(ScopeBithumbPublicMarketdata, "strategy-public-tick")
	if err != nil {
		t.Fatalf("different scopes must coexist: %v", err)
	}
	releasePrivate, err := scopes.Acquire(ScopeBithumbPrivateAccount, "kimchi-private-poll")
	if err != nil {
		t.Fatalf("private scope must coexist: %v", err)
	}

	// Test 7: one owner's shutdown releases ONLY its own scope.
	releaseNotice()
	if _, held := scopes.Holder(ScopeBithumbNoticeFeed); held {
		t.Fatal("released scope must be free")
	}
	if holder, held := scopes.Holder(ScopeBithumbPublicMarketdata); !held || holder != "strategy-public-tick" {
		t.Fatal("unrelated owner must be unaffected by another scope's release")
	}
	if holder, held := scopes.Holder(ScopeBithumbPrivateAccount); !held || holder != "kimchi-private-poll" {
		t.Fatal("private owner must be unaffected")
	}
	// Ownership is re-acquirable after release (it is ownership, not cooldown).
	releaseNotice() // idempotent
	if _, err := scopes.Acquire(ScopeBithumbNoticeFeed, "listing-notice-monitor"); err != nil {
		t.Fatalf("released scope must be re-acquirable: %v", err)
	}
	releaseMarket()
	releasePrivate()
}

func TestUpbit418TimingContract(t *testing.T) {
	now := time.Date(2026, 7, 18, 1, 2, 3, 0, time.UTC)
	resp := &http.Response{Header: http.Header{"Retry-After": []string{"75"}}}
	until, reason := UpbitBanUntil(now, resp, nil)
	if !until.Equal(now.Add(75*time.Second)) || !strings.Contains(reason, "retry-after") {
		t.Fatalf("Retry-After result = %s %q", until, reason)
	}
	until, reason = UpbitBanUntil(now, nil, []byte(`{"error":{"name":"too_many_requests","message":"IP blocked. Retry after 2 minutes 15 seconds."}}`))
	if !until.Equal(now.Add(2*time.Minute+15*time.Second)) || !strings.Contains(reason, "message") {
		t.Fatalf("message duration = %s %q", until, reason)
	}
	deadline := now.Add(3 * time.Hour)
	until, reason = UpbitBanUntil(now, nil, []byte(`{"error":{"message":"IP blocked until `+strconv.FormatInt(deadline.UnixMilli(), 10)+`."}}`))
	if !until.Equal(deadline) || !strings.Contains(reason, "deadline") {
		t.Fatalf("absolute deadline = %s %q", until, reason)
	}
	until, reason = UpbitBanUntil(now, nil, []byte(`{"error":{"message":"retry later"}}`))
	if !until.Equal(now.Add(UpbitMalformed418Fallback)) || !strings.Contains(reason, "fail-closed") {
		t.Fatalf("malformed timing must fail closed: %s %q", until, reason)
	}
}

func TestBinance418MinimumAndOfficialTiming(t *testing.T) {
	now := time.Date(2026, 7, 18, 1, 2, 3, 0, time.UTC)
	until, _ := BinanceBanUntil(now, nil, nil, http.StatusTeapot, 10*time.Second)
	if !until.Equal(now.Add(BinanceMinimumIPBan)) {
		t.Fatalf("no-timing 418 = %s, want two-minute minimum", until)
	}
	until, _ = BinanceBanUntil(now, http.Header{"Retry-After": []string{"30"}}, nil, http.StatusTeapot, 10*time.Second)
	if !until.Equal(now.Add(BinanceMinimumIPBan)) {
		t.Fatalf("short Retry-After bypassed minimum: %s", until)
	}
	until, _ = BinanceBanUntil(now, http.Header{"Retry-After": []string{"900"}}, nil, http.StatusTeapot, 10*time.Second)
	if !until.Equal(now.Add(15 * time.Minute)) {
		t.Fatalf("long Retry-After not honored: %s", until)
	}
	bannedUntil := now.Add(3 * time.Hour).UnixMilli()
	body := []byte(`{"code":-1003,"msg":"Way too much request weight used; IP banned until ` + strconv.FormatInt(bannedUntil, 10) + `."}`)
	until, _ = BinanceBanUntil(now, nil, body, http.StatusTeapot, 10*time.Second)
	if !until.Equal(now.Add(3 * time.Hour)) {
		t.Fatalf("-1003 banned-until not honored: %s", until)
	}
}

func TestBithumbDocumentedBlockedVariants(t *testing.T) {
	blocked := []struct {
		status int
		body   string
	}{
		{429, `{}`},
		{200, `{"status":"5600","message":"too many connections"}`},
		{200, `{"status":"5600","message":"Please try again"}`},
		{200, `{"status":"5600","message":"특정 IP 차단 (일반적인 유저에게는 나타날 수 없음)"}`},
		{200, `{"status":"5600","message":"접속 차단된 IP입니다."}`},
		{200, `{"status":"5600","message":"접속 차단된 사용자 입니다. 관리자에게 문의하세요."}`},
		{200, `{"status":"5600","message":"휴대폰 차단된 사용자 입니다. 관리자에게 문의하세요."}`},
	}
	for _, test := range blocked {
		if ok, reason := BithumbCooldownReason(test.status, []byte(test.body)); !ok || reason == "" {
			t.Errorf("documented blocked response not classified: status=%d body=%s reason=%q", test.status, test.body, reason)
		}
	}
	ordinary := []string{
		`{"status":"5400","message":"Database Fail"}`,
		`{"status":"5500","message":"Invalid Parameter"}`,
		`{"status":"5600","message":"시스템이 원활하지 않습니다. 잠시 후 다시 시도해 주세요."}`,
		`{"error":{"name":"server_error","message":"Please try again"}}`,
	}
	for _, body := range ordinary {
		if ok, reason := BithumbCooldownReason(500, []byte(body)); ok {
			t.Errorf("ordinary error latched: body=%s reason=%q", body, reason)
		}
	}
}
