package privatebudget

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestReserveBundleRejectsADepletedEndpointBeforeAnyReservedCall(t *testing.T) {
	owner, err := NewOwner(Config{
		Aggregate: Pool{Capacity: 100, Window: time.Minute},
		Endpoints: map[string]Pool{
			"/submit": {Capacity: 1, Window: time.Minute},
		},
		QueueSize: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Close)
	if err := owner.Admit(t.Context(), "/submit", 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := owner.ReserveBundle(ctx, "cmd-endpoint", []BundleClaim{{Endpoint: "/submit", Cost: 1}}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ReserveBundle error = %v, want endpoint-capacity refusal before physical I/O", err)
	}
}

func TestReserveBundleConvertsExactEndpointHoldsAndReleasesUnusedCapacity(t *testing.T) {
	owner, err := NewOwner(Config{
		Aggregate: Pool{Capacity: 4, Window: time.Minute},
		Endpoints: map[string]Pool{
			"/submit":    {Capacity: 1, Window: time.Minute},
			"/reconcile": {Capacity: 2, Window: time.Minute},
		},
		QueueSize: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Close)
	release, err := owner.ReserveBundle(t.Context(), "cmd-bundle", []BundleClaim{
		{Endpoint: "/submit", Cost: 1},
		{Endpoint: "/reconcile", Cost: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	command := WithCommand(t.Context(), "cmd-bundle")
	if err := owner.Admit(command, "/submit", 1); err != nil {
		t.Fatalf("reserved submit must not wait: %v", err)
	}
	release()

	// The two unused reconciliation holds are returned immediately. Only the
	// actual submit remains charged in the official windows.
	release2, err := owner.ReserveBundle(t.Context(), "cmd-after-release", []BundleClaim{
		{Endpoint: "/reconcile", Cost: 2},
	})
	if err != nil {
		t.Fatalf("unused endpoint holds were not released: %v", err)
	}
	release2()
}

func TestReserveBundleRejectsOversizedAxisWithoutWaiting(t *testing.T) {
	owner, err := NewOwner(Config{
		Aggregate: Pool{Capacity: 10, Window: time.Minute},
		Endpoints: map[string]Pool{"/orders": {Capacity: 2, Window: time.Second}},
		QueueSize: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := owner.ReserveBundle(ctx, "oversized", []BundleClaim{{Endpoint: "/orders", Cost: 3}}); !errors.Is(err, ErrCostTooLarge) {
		t.Fatalf("oversized endpoint reserve = %v, want immediate cost error", err)
	}
}

func TestLiveAggregateShrinkInvalidatesUnsafePrivateCommandHold(t *testing.T) {
	owner, err := NewOwner(Config{
		Aggregate: Pool{Capacity: 10, Window: time.Minute},
		QueueSize: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	release, err := owner.Reserve(t.Context(), "live-shrink", 8)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := owner.SetAggregateCapacity(t.Context(), 4); err != nil {
		t.Fatal(err)
	}
	command := WithCommand(t.Context(), "live-shrink")
	if err := owner.Admit(command, "/api/v3/order", 1); !errors.Is(err, ErrReservationMiss) {
		t.Fatalf("reservation survived unsafe live capacity shrink: %v", err)
	}
	if err := owner.Admit(t.Context(), "/ordinary", 4); err != nil {
		t.Fatalf("invalidated private hold was not returned: %v", err)
	}
}

type advancingClock struct {
	mu    sync.Mutex
	now   time.Time
	waits []time.Duration
}

func newAdvancingClock() *advancingClock {
	return &advancingClock{now: time.Unix(1_700_000_000, 0).UTC()}
}

func (c *advancingClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *advancingClock) Wait(ctx context.Context, delay time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	c.mu.Lock()
	c.waits = append(c.waits, delay)
	c.now = c.now.Add(delay)
	c.mu.Unlock()
	return nil
}

func (c *advancingClock) recordedWaits() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.waits...)
}

func TestOwnerProtectsPriorityHeadroomFromRepairAndFunding(t *testing.T) {
	clock := newAdvancingClock()
	owner, err := NewOwner(Config{
		Aggregate:         Pool{Capacity: 6, Window: time.Second},
		BackgroundReserve: 2,
		QueueSize:         16,
		Clock:             clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()

	background := WithClass(context.Background(), ClassBackground)
	for i := 0; i < 4; i++ {
		if err := owner.Admit(background, "repair", 1); err != nil {
			t.Fatal(err)
		}
	}
	if waits := clock.recordedWaits(); len(waits) != 0 {
		t.Fatalf("first four background calls unexpectedly waited: %v", waits)
	}
	if err := owner.Admit(WithClass(context.Background(), ClassPriority), "submit", 1); err != nil {
		t.Fatal(err)
	}
	if err := owner.Admit(WithClass(context.Background(), ClassPriority), "reconcile", 1); err != nil {
		t.Fatal(err)
	}
	if waits := clock.recordedWaits(); len(waits) != 0 {
		t.Fatalf("protected priority calls unexpectedly waited: %v", waits)
	}
	if err := owner.Admit(background, "repair", 1); err != nil {
		t.Fatal(err)
	}
	if waits := clock.recordedWaits(); len(waits) != 1 || waits[0] != time.Second {
		t.Fatalf("background wait = %v, want exactly one window", waits)
	}
}

func TestCommandBundleReservationPrecedesAndCoversPhysicalCalls(t *testing.T) {
	clock := newAdvancingClock()
	owner, err := NewOwner(Config{
		Aggregate:         Pool{Capacity: 8, Window: time.Second},
		BackgroundReserve: 2,
		QueueSize:         16,
		Clock:             clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()

	release, err := owner.Reserve(context.Background(), "cmd-1", 6)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	commandCtx := WithCommand(context.Background(), "cmd-1")
	for i := 0; i < 6; i++ {
		if err := owner.Admit(commandCtx, "command-stage", 1); err != nil {
			t.Fatalf("command call %d: %v", i, err)
		}
	}
	if waits := clock.recordedWaits(); len(waits) != 0 {
		t.Fatalf("reserved command calls unexpectedly waited: %v", waits)
	}

	// A live rolling reservation keeps renewing its protected headroom. Return
	// it at the terminal/handoff boundary; the six physical calls still remain
	// charged until their official window expires.
	release()
	if err := owner.Admit(WithClass(context.Background(), ClassBackground), "repair", 1); err != nil {
		t.Fatal(err)
	}
	if waits := clock.recordedWaits(); len(waits) != 1 || waits[0] != time.Second {
		t.Fatalf("repair did not yield to the command reservation: %v", waits)
	}
}

func TestCommandBundleReservationRenewsProtectedHeadroomAcrossWindows(t *testing.T) {
	clock := newAdvancingClock()
	owner, err := NewOwner(Config{
		Aggregate: Pool{Capacity: 2, Window: time.Second},
		Endpoints: map[string]Pool{
			"/reconcile": {Capacity: 1, Window: time.Second},
		},
		QueueSize: 8,
		Clock:     clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()

	release, err := owner.ReserveBundle(t.Context(), "rolling-command", []BundleClaim{
		{Endpoint: "/reconcile", Cost: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	command := WithCommand(t.Context(), "rolling-command")
	for pass := 0; pass < 20; pass++ {
		if err := owner.Admit(command, "/reconcile", 1); err != nil {
			t.Fatalf("reconciliation pass %d lost its protected reservation: %v", pass+1, err)
		}
	}
	if waits := clock.recordedWaits(); len(waits) != 19 {
		t.Fatalf("rolling reservation waits = %d, want one window renewal between 20 passes: %v", len(waits), waits)
	}
}

func TestOwnerIsFIFOAndCloseRejectsNewWork(t *testing.T) {
	clock := newAdvancingClock()
	owner, err := NewOwner(Config{
		Aggregate: Pool{Capacity: 1, Window: time.Second},
		QueueSize: 2,
		Clock:     clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.Admit(context.Background(), "first", 1); err != nil {
		t.Fatal(err)
	}
	completed := make(chan int, 2)
	for i := 1; i <= 2; i++ {
		go func(id int) {
			_ = owner.Admit(context.Background(), "queued", 1)
			completed <- id
		}(i)
	}
	first, second := <-completed, <-completed
	if first == second {
		t.Fatalf("completion identities are not distinct: %d/%d", first, second)
	}
	owner.Close()
	if err := owner.Admit(context.Background(), "closed", 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close admit = %v, want ErrClosed", err)
	}
}

func TestBackgroundCallLargerThanUnreservedCapacityFailsWithoutWaitingForever(t *testing.T) {
	clock := newAdvancingClock()
	owner, err := NewOwner(Config{
		Aggregate:         Pool{Capacity: 10, Window: time.Second},
		BackgroundReserve: 6,
		QueueSize:         4,
		Clock:             clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()

	err = owner.Admit(WithClass(t.Context(), ClassBackground), "history", 5)
	if !errors.Is(err, ErrCostTooLarge) {
		t.Fatalf("background oversize error = %v, want ErrCostTooLarge", err)
	}
	if waits := clock.recordedWaits(); len(waits) != 0 {
		t.Fatalf("impossible request waited instead of failing: %v", waits)
	}
}
