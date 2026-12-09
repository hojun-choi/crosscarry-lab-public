package ratelimit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestOwnerReservationSharesOneAggregateWithOrdinaryTraffic(t *testing.T) {
	owner := NewOwner(OwnerConfig{AggregateCapacity: 2, AggregateWindow: time.Minute})
	release, err := owner.Reserve(t.Context(), "r12-command", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := owner.Admit(t.Context(), "r11-public", 1); err != nil {
		t.Fatal(err)
	}
	blocked, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := owner.Admit(blocked, "r11-public", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("combined/pool admitted above capacity: %v", err)
	}
	if err := owner.AdmitReserved(t.Context(), "r12-private", 1, "r12-command"); err != nil {
		t.Fatalf("secured token must remain usable: %v", err)
	}
}

func TestOwnerReleaseReturnsAnUnusedSharedHeadroomHold(t *testing.T) {
	owner := NewOwner(OwnerConfig{AggregateCapacity: 1, AggregateWindow: time.Minute})
	release, err := owner.Reserve(t.Context(), "unused", 1)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if err := owner.Admit(t.Context(), "r11-public", 1); err != nil {
		t.Fatalf("unused shared hold was not returned: %v", err)
	}
}

func TestOwnerLiveCapacityShrinkInvalidatesUnsafeCommandHold(t *testing.T) {
	owner := NewOwner(OwnerConfig{AggregateCapacity: 10, AggregateWindow: time.Minute})
	release, err := owner.Reserve(t.Context(), "before-live-shrink", 8)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	owner.SetAggregateCapacity(4)
	if err := owner.AdmitReserved(t.Context(), "r12-private", 1, "before-live-shrink"); !errors.Is(err, ErrReservationMiss) {
		t.Fatalf("reservation survived an unsafe live shrink: %v", err)
	}
	if err := owner.Admit(t.Context(), "r11-public", 4); err != nil {
		t.Fatalf("invalidated hold was not returned to the shared pool: %v", err)
	}
}

func TestOwnerOversizedSharedReservationFailsImmediately(t *testing.T) {
	owner := NewOwner(OwnerConfig{AggregateCapacity: 4, AggregateWindow: time.Minute})
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := owner.Reserve(ctx, "oversized", 5); !errors.Is(err, ErrReservationMiss) {
		t.Fatalf("oversized shared reserve = %v, want immediate reservation miss", err)
	}
}

func TestSharedReservationRenewsOnTheSameOfficialWindow(t *testing.T) {
	clk := &mockClock{now: time.Unix(0, 0)}
	owner := NewOwner(OwnerConfig{
		AggregateCapacity: 1,
		AggregateWindow:   time.Second,
		Now:               clk.Now,
	})
	release, err := owner.Reserve(t.Context(), "rolling-shared", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	if err := owner.AdmitReserved(t.Context(), "reconcile", 1, "rolling-shared"); err != nil {
		t.Fatal(err)
	}
	clk.advance(time.Second + time.Millisecond)
	if err := owner.AdmitReserved(t.Context(), "reconcile", 1, "rolling-shared"); err != nil {
		t.Fatalf("same live reservation did not renew after its official window: %v", err)
	}
}

// TestCooldownErrorClassificationContract freezes the typed-error
// contract: TripClassified trips the shared Cooldown extend-only AND returns a
// *CooldownError that satisfies errors.As, errors.Is on the venue sentinel it
// wraps, and errors.Is on the original cause — all from the SAME call.
func TestCooldownErrorClassificationContract(t *testing.T) {
	clk := &mockClock{now: time.Unix(0, 0)}
	cd := NewCooldown(clk.Now)
	sentinel := errors.New("venue cooldown active")
	cause := errors.New("http 429")

	until := clk.Now().Add(DefaultCooldownFallback)
	err := cd.TripClassified("bybit", until, "429", sentinel, cause)

	if got := cd.Until(); !got.Equal(until) {
		t.Fatalf("TripClassified must trip the cooldown at the classifying call: got %v want %v", got, until)
	}
	var typed *CooldownError
	if !errors.As(err, &typed) {
		t.Fatal("classification must be discoverable via errors.As(*CooldownError)")
	}
	if typed.Venue != "bybit" || !typed.Until.Equal(until) || typed.Reason != "429" {
		t.Fatalf("typed fields mismatch: %+v", typed)
	}
	if !errors.Is(err, sentinel) {
		t.Fatal("errors.Is must keep matching the venue sentinel through CooldownError (backward compat)")
	}
	if !errors.Is(err, cause) {
		t.Fatal("errors.Is must reach the original triggering cause through CooldownError")
	}

	// Extend-only: an earlier deadline from a second classification never
	// shrinks the shared cooldown.
	earlier := clk.Now().Add(time.Second)
	_ = cd.TripClassified("bybit", earlier, "429 again", sentinel, nil)
	if got := cd.Until(); !got.Equal(until) {
		t.Fatalf("a shorter second classification must not shrink the cooldown: got %v want %v", got, until)
	}
}

// mockClock is a manually advanced clock for deterministic pool/cooldown tests.
type mockClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *mockClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *mockClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestOwnerAdmitAggregateAndEndpointBothMustPass(t *testing.T) {
	clk := &mockClock{now: time.Unix(0, 0)}
	o := NewOwner(OwnerConfig{
		AggregateCapacity: 3,
		AggregateWindow:   time.Second,
		Endpoints: map[string]EndpointConfig{
			"books": {Capacity: 1, Window: time.Second},
		},
		Now: clk.Now,
	})
	ctx := context.Background()

	// First books admit consumes the endpoint pool (cap 1) and 1 of aggregate 3.
	if err := o.Admit(ctx, "books", 1); err != nil {
		t.Fatalf("first books admit: %v", err)
	}
	// A different endpoint still admits (aggregate has room; no endpoint pool).
	if err := o.Admit(ctx, "tickers", 1); err != nil {
		t.Fatalf("tickers admit: %v", err)
	}

	// A second books admit must BLOCK on the endpoint pool even though the
	// aggregate still has room — prove it does not return before the window.
	done := make(chan error, 1)
	go func() { done <- o.Admit(ctx, "books", 1) }()
	select {
	case err := <-done:
		t.Fatalf("second books admit returned early (endpoint pool leak): %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	// Advance past the window so the first books event drains; it now admits.
	clk.advance(time.Second + time.Millisecond)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("books admit after drain: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("books admit never unblocked after the endpoint window drained")
	}
}

func TestOwnerCooldownGatesAdmissionBeforeIO(t *testing.T) {
	clk := &mockClock{now: time.Unix(0, 0)}
	o := NewOwner(OwnerConfig{AggregateCapacity: 100, AggregateWindow: time.Second, Now: clk.Now})
	ctx := context.Background()

	o.Trip(clk.Now().Add(500*time.Millisecond), "429")
	done := make(chan error, 1)
	go func() { done <- o.Admit(ctx, "books", 1) }()
	select {
	case <-done:
		t.Fatal("admit must not proceed while the cooldown is active")
	case <-time.After(40 * time.Millisecond):
	}
	clk.advance(600 * time.Millisecond)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("admit after cooldown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("admit never proceeded after cooldown cleared")
	}
}

func TestSharedVenueCooldownAcrossOwners(t *testing.T) {
	clk := &mockClock{now: time.Unix(0, 0)}
	vc := NewVenueCooldowns(clk.Now)
	// Two Binance hosts (spot + fapi) share the one venue cooldown.
	spot := NewOwner(OwnerConfig{AggregateCapacity: 100, AggregateWindow: time.Second, Now: clk.Now, Cooldown: vc.For("binance")})
	fapi := NewOwner(OwnerConfig{AggregateCapacity: 100, AggregateWindow: time.Second, Now: clk.Now, Cooldown: vc.For("binance")})

	// A 418 classified on the fapi owner cools spot AND the manager's view.
	fapi.Trip(clk.Now().Add(time.Minute), "418 ip ban")
	if got := vc.Until("binance"); !got.Equal(clk.Now().Add(time.Minute)) {
		t.Fatalf("venue cooldown not visible to the WS manager: %v", got)
	}
	if d, _ := spot.SharedCooldown().Remaining(); d <= 0 {
		t.Fatal("spot owner must observe the shared cooldown tripped via fapi")
	}
}

func TestOwnerDynamicCapacityPreserveLastGood(t *testing.T) {
	clk := &mockClock{now: time.Unix(0, 0)}
	o := NewOwner(OwnerConfig{AggregateCapacity: 2, AggregateWindow: time.Second, Now: clk.Now})
	ctx := context.Background()
	// A non-positive live update is ignored (preserve last good).
	o.SetAggregateCapacity(0)
	o.SetAggregateCapacity(-5)
	if err := o.Admit(ctx, "x", 2); err != nil {
		t.Fatalf("admit at preserved capacity 2: %v", err)
	}
	// Raise capacity live; the next admit uses the new headroom.
	o.SetAggregateCapacity(5)
	if err := o.Admit(ctx, "x", 3); err != nil {
		t.Fatalf("admit at raised capacity: %v", err)
	}
}
