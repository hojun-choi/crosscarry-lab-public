package openorders

import (
	"fmt"
	"sync"
	"testing"
)

// ---- fixtures ----------------------------------------------------------------

// newScopedOrderProjection returns a projection whose symbol scope is already
// injected, because an unscoped projection is deliberately closed to everything
// (TestOpenOrderProjectionWithoutASymbolScopeRefusesToProveEmptiness pins that).
func newScopedOrderProjection(t *testing.T, symbols ...string) *Projection {
	t.Helper()
	if len(symbols) == 0 {
		symbols = []string{"XRPUSDT"}
	}
	p := New()
	if !p.setSymbolScope(1, symbols) {
		t.Fatalf("the first symbol scope injection must be accepted")
	}
	return p
}

func TestFullPositionCloseIsSufficientAndSurvivesProjectionMerge(t *testing.T) {
	p := newScopedOrderProjection(t, "BTCUSDT")
	if got := p.Apply(OrderEvent{
		Venue: "binance_usdm", MarketType: "usdm", Symbol: "BTCUSDT", VenueOrderID: "algo:991",
		Side: "buy", PositionSide: "short", FullPositionClose: TriTrue,
		EconomicGroupID: "test-group", EconomicGroupParent: true, VenueAlgoID: "991", VenueAlgoClientID: "client-991",
		LinkedOrderIDs: "123", LinkedAlgoIDs: "992", AdvanceOrderType: "chase", VenueOrderSource: "34",
		Conditional: TriTrue, ReduceOnly: TriTrue, State: OrderStateOpen, ReceivedAtMs: 100,
	}); got != OrderApplied {
		t.Fatalf("quantityless Close-All apply = %v", got)
	}
	p.Apply(OrderEvent{
		Venue: "binance_usdm", MarketType: "usdm", Symbol: "BTCUSDT", VenueOrderID: "algo:991",
		State: OrderStateOpen, ReceivedAtMs: 101,
	})
	view := p.Snapshot()
	if len(view.Orders) != 1 || view.Orders[0].FullPositionClose != TriTrue ||
		view.Orders[0].OriginalQty != "" || view.Orders[0].RemainingQty != "" ||
		view.Orders[0].EconomicGroupID != "test-group" || !view.Orders[0].EconomicGroupParent ||
		view.Orders[0].VenueAlgoID != "991" || view.Orders[0].VenueAlgoClientID != "client-991" || view.Orders[0].LinkedOrderIDs != "123" ||
		view.Orders[0].LinkedAlgoIDs != "992" || view.Orders[0].AdvanceOrderType != "chase" ||
		view.Orders[0].VenueOrderSource != "34" {
		t.Fatalf("Close-All projection = %+v", view)
	}
}

// orderEvent builds a COMPLETE delta; each test mutates only the members it is
// actually about, so an assertion can never pass because an unrelated field was
// accidentally empty.
func orderEvent(id string, state OrderState, timeMs int64, mutate ...func(*OrderEvent)) OrderEvent {
	ev := OrderEvent{
		Venue:         "binance_usdm",
		MarketType:    "usdm",
		Symbol:        "XRPUSDT",
		VenueOrderID:  id,
		ClientOrderID: "cc-" + id,
		Side:          "sell",
		PositionSide:  "both",
		OrderType:     "limit",
		TimeInForce:   "GTC",
		Price:         "2.5",
		OriginalQty:   "10",
		FilledQty:     "0",
		RemainingQty:  "10",
		ReduceOnly:    TriFalse,
		State:         state,
		EventTimeMs:   timeMs,
		ReceivedAtMs:  timeMs,
		Source:        OrderSourceStream,
	}
	for _, m := range mutate {
		m(&ev)
	}
	return ev
}

// snapshotRow is the same row as the venue's periodic re-read would report it.
func snapshotRow(id string, timeMs int64, mutate ...func(*OrderEvent)) OrderEvent {
	return orderEvent(id, OrderStateOpen, timeMs, append([]func(*OrderEvent){
		func(e *OrderEvent) { e.Source = OrderSourceSnapshot },
	}, mutate...)...)
}

// goLive drives the projection through one successful window so the tests that
// are about the live state do not each re-implement the bootstrap.
func goLive(t *testing.T, p *Projection, rows []OrderEvent, readStartedMs, readCompletedMs int64) {
	t.Helper()
	gen := p.BeginWindow()
	if got := p.ApplySnapshot(gen, rows, readStartedMs, readCompletedMs, true); got != SnapshotApplied {
		t.Fatalf("bootstrap snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	if state := p.Snapshot().State; state != ProjectionLive {
		t.Fatalf("state after a complete snapshot = %q, want %q", state, ProjectionLive)
	}
}

func rowByID(t *testing.T, v View, id string) OrderEvent {
	t.Helper()
	for _, row := range v.Orders {
		if row.VenueOrderID == id {
			return row
		}
	}
	t.Fatalf("order %q is not in the view %+v", id, v.Orders)
	return OrderEvent{}
}

// bufferedCount / tombstoneCount read the two bounded internals the projection
// deliberately does not publish: they are memory-safety facts, not display
// facts, and only these tests have a reason to look at them.
func (p *Projection) bufferedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.buffer)
}

func (p *Projection) tombstoneCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.tombstones)
}

func orderIDs(v View) []string {
	out := make([]string, 0, len(v.Orders))
	for _, row := range v.Orders {
		out = append(out, row.VenueOrderID)
	}
	return out
}

// ---- bootstrap / emptiness honesty -------------------------------------------

// A projection that has never completed a read holds nothing AND proves nothing.
// The distinction is the whole point: "the venue was read and is resting no
// orders" is a different fact from "we have not read the venue yet", and a
// screen that renders the second as the first tells the operator their book is
// clear when it may not be.
func TestOpenOrderProjectionStartsUnprovenRatherThanEmpty(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	v := p.Snapshot()
	if v.State != ProjectionBootstrapping {
		t.Fatalf("initial state = %q, want %q", v.State, ProjectionBootstrapping)
	}
	if len(v.Orders) != 0 {
		t.Fatalf("a fresh projection must hold no rows, got %+v", v.Orders)
	}
	if v.Complete() {
		t.Fatal("a projection with no completed read must never prove 'no resting orders'")
	}
}

// A SUCCESSFUL empty read and a FAILED read produce the same zero rows and must
// still be told apart.
func TestOpenOrderEmptyReadIsProvenButAFailedReadIsNot(t *testing.T) {
	t.Parallel()

	empty := newScopedOrderProjection(t)
	goLive(t, empty, nil, 900, 1_000)
	if v := empty.Snapshot(); !v.Complete() || len(v.Orders) != 0 {
		t.Fatalf("a completed empty read must prove emptiness, got %+v", v)
	}

	failed := newScopedOrderProjection(t)
	gen := failed.BeginWindow()
	if got := failed.ApplySnapshot(gen, []OrderEvent{snapshotRow("1", 800)}, 900, 1_000, false); got != SnapshotRefusedIncomplete {
		t.Fatalf("incomplete snapshot outcome = %q, want %q", got, SnapshotRefusedIncomplete)
	}
	v := failed.Snapshot()
	if v.State != ProjectionDegraded || v.Complete() {
		t.Fatalf("a refused snapshot must leave the projection unproven, got %+v", v)
	}
	if len(v.Orders) != 0 {
		t.Fatalf("a refused snapshot must not adopt its own rows, got %+v", v.Orders)
	}
	if v.Reason != orderReasonSnapshotIncomplete {
		t.Fatalf("reason = %q, want %q", v.Reason, orderReasonSnapshotIncomplete)
	}
	if !v.ResyncRequired {
		t.Fatal("a refused snapshot must ask for another window")
	}
}

// ---- the window: buffer + replay ---------------------------------------------

// An order PLACED while the re-read is in flight is missing from the response by
// construction. Without the replay it would vanish from the screen for a whole
// re-read period — the operator's own resting order, invisible.
func TestOpenOrderWindowReplayKeepsAnOrderPlacedDuringTheRead(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	gen := p.BeginWindow()
	if got := p.Apply(orderEvent("1", OrderStateOpen, 1_000)); got != OrderBuffered {
		t.Fatalf("apply during an open window = %q, want %q", got, OrderBuffered)
	}
	if v := p.Snapshot(); len(v.Orders) != 0 {
		t.Fatalf("a buffered event must not reach the live rows before the swap, got %+v", v.Orders)
	}
	if got := p.ApplySnapshot(gen, nil, 900, 1_100, true); got != SnapshotApplied {
		t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	v := p.Snapshot()
	if len(v.Orders) != 1 || v.Orders[0].VenueOrderID != "1" {
		t.Fatalf("the order placed during the read must survive the swap, got %v", orderIDs(v))
	}
	if v.State != ProjectionLive {
		t.Fatalf("state = %q, want %q", v.State, ProjectionLive)
	}
}

// The mirror case: an order CANCELLED while the re-read is in flight is still
// listed as resting by the response. Replaying the terminal is what removes it.
func TestOpenOrderWindowReplayDropsAnOrderCancelledDuringTheRead(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	gen := p.BeginWindow()
	if got := p.Apply(orderEvent("1", OrderStateTerminal, 1_000)); got != OrderBuffered {
		t.Fatalf("apply during an open window = %q, want %q", got, OrderBuffered)
	}
	if got := p.ApplySnapshot(gen, []OrderEvent{snapshotRow("1", 800)}, 900, 1_100, true); got != SnapshotApplied {
		t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	v := p.Snapshot()
	if len(v.Orders) != 0 {
		t.Fatalf("the order cancelled during the read must be gone, got %v", orderIDs(v))
	}
	if !v.Complete() {
		t.Fatal("a completed window must still prove its result")
	}
}

// A routine reconcile temporarily hides every delta in its replay buffer. The
// last published rows may still be useful, but they are not a complete answer
// while an upsert or terminal is waiting behind the snapshot cut.
func TestOpenOrderRoutineWindowNeverClaimsBufferedRowsAreComplete(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		rows []OrderEvent
		ev   OrderEvent
	}{
		{name: "upsert", ev: orderEvent("new", OrderStateOpen, 2_000)},
		{name: "terminal", rows: []OrderEvent{snapshotRow("old", 1_000)}, ev: orderEvent("old", OrderStateTerminal, 2_000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newScopedOrderProjection(t)
			goLive(t, p, tc.rows, 900, 1_000)
			gen := p.BeginWindow()
			if got := p.Apply(tc.ev); got != OrderBuffered {
				t.Fatalf("delta during routine window = %q, want %q", got, OrderBuffered)
			}
			if v := p.Snapshot(); v.Complete() {
				t.Fatalf("view with a buffered %s claimed completeness: %+v", tc.name, v)
			}
			if got := p.ApplySnapshot(gen, tc.rows, 1_900, 2_100, true); got != SnapshotApplied {
				t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
			}
			if v := p.Snapshot(); !v.Complete() {
				t.Fatalf("completed replay did not restore completeness: %+v", v)
			}
		})
	}
}

// The read boundary is stamped by the local process while EventTimeMs belongs
// to the venue. Clock skew must not make a delta received during the window look
// older than that local boundary.
func TestOpenOrderWindowReplayDoesNotCompareVenueTimeToLocalReadClock(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	gen := p.BeginWindow()
	if got := p.Apply(orderEvent("skewed", OrderStateOpen, 500, func(e *OrderEvent) { e.ReceivedAtMs = 10_050 })); got != OrderBuffered {
		t.Fatalf("delta during bootstrap = %q, want %q", got, OrderBuffered)
	}
	if got := p.ApplySnapshot(gen, nil, 10_000, 10_100, true); got != SnapshotApplied {
		t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	if got := orderIDs(p.Snapshot()); len(got) != 1 || got[0] != "skewed" {
		t.Fatalf("venue/local clock skew dropped a post-window event: %v", got)
	}
}

// Replay must not resurrect. An event RECEIVED locally before the read started
// is already covered by the response even if its venue timestamp is far ahead
// because the two machines' clocks are skewed. The same-clock local receipt
// floor is the single owner of that rule.
func TestOpenOrderWindowReplaySkipsEventsThePriorReadAlreadyCovers(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	gen := p.BeginWindow()
	// Received locally at 500 — before the read started at 900 — while the venue
	// clock says 20_000. Only ReceivedAtMs may be compared with the read boundary.
	if got := p.Apply(orderEvent("1", OrderStateOpen, 20_000, func(e *OrderEvent) { e.ReceivedAtMs = 500 })); got != OrderBuffered {
		t.Fatalf("apply during an open window = %q, want %q", got, OrderBuffered)
	}
	if got := p.ApplySnapshot(gen, nil, 900, 1_100, true); got != SnapshotApplied {
		t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	if v := p.Snapshot(); len(v.Orders) != 0 {
		t.Fatalf("an event the read already covers must not be replayed, got %v", orderIDs(v))
	}
}

// A response that answers an ABANDONED window is a late frame. It carries the
// venue's truth as of a moment the projection has already moved past, so it must
// change nothing at all — not the rows, not the state, and not the buffer.
func TestOpenOrderProjectionDiscardsASnapshotFromAnAbandonedWindow(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	first := p.BeginWindow()
	if got := p.Apply(orderEvent("2", OrderStateOpen, 1_000)); got != OrderBuffered {
		t.Fatalf("apply during an open window = %q, want %q", got, OrderBuffered)
	}
	second := p.BeginWindow()
	if first == second {
		t.Fatal("each window must carry its own generation")
	}
	if got := p.ApplySnapshot(first, []OrderEvent{snapshotRow("1", 800)}, 900, 1_000, true); got != SnapshotStaleWindow {
		t.Fatalf("late snapshot outcome = %q, want %q", got, SnapshotStaleWindow)
	}
	if v := p.Snapshot(); v.State != ProjectionBootstrapping || len(v.Orders) != 0 {
		t.Fatalf("a discarded snapshot must change nothing, got %+v", v)
	}
	// The buffer belongs to the projection, not to the abandoned window: the
	// second window's swap must still replay it.
	if got := p.ApplySnapshot(second, nil, 900, 1_100, true); got != SnapshotApplied {
		t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	if v := p.Snapshot(); len(v.Orders) != 1 || v.Orders[0].VenueOrderID != "2" {
		t.Fatalf("the buffer must survive an abandoned window, got %v", orderIDs(v))
	}
}

// A refused swap must not lose the deltas that arrived during its window: they
// are the only record of what happened while the failed read was in flight.
func TestOpenOrderRefusedSnapshotKeepsRowsAndDrainsItsBuffer(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 800)}, 700, 900)

	gen := p.BeginWindow()
	if got := p.Apply(orderEvent("2", OrderStateOpen, 3_000)); got != OrderBuffered {
		t.Fatalf("apply during an open window = %q, want %q", got, OrderBuffered)
	}
	if got := p.ApplySnapshot(gen, nil, 2_900, 3_100, false); got != SnapshotRefusedIncomplete {
		t.Fatalf("incomplete snapshot outcome = %q, want %q", got, SnapshotRefusedIncomplete)
	}
	v := p.Snapshot()
	if v.State != ProjectionDegraded {
		t.Fatalf("state = %q, want %q", v.State, ProjectionDegraded)
	}
	if got := orderIDs(v); len(got) != 2 {
		t.Fatalf("a refused swap must keep the last rows and drain its buffer, got %v", got)
	}
	rowByID(t, v, "1")
	rowByID(t, v, "2")
	// The window is over: its generation can no longer be completed.
	if got := p.ApplySnapshot(gen, nil, 2_900, 3_100, true); got != SnapshotStaleWindow {
		t.Fatalf("a refused window must not accept a second answer, got %q", got)
	}
}

// The bound exists so a runaway stream cannot grow the buffer without limit. What
// it must NEVER do is quietly drop part of the sequence and then swap in a
// response as if the replay had been complete — the rows would be a mix of two
// moments with no marker saying so.
func TestOpenOrderBufferOverflowAbandonsTheWindowInsteadOfGoingLive(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	gen := p.BeginWindow()
	for i := 0; i < maxBufferedOrderEvents; i++ {
		if got := p.Apply(orderEvent(fmt.Sprintf("b%d", i), OrderStateOpen, int64(1_000+i))); got != OrderBuffered {
			t.Fatalf("event %d outcome = %q, want %q", i, got, OrderBuffered)
		}
	}
	if got := p.Apply(orderEvent("overflow", OrderStateOpen, 9_000)); got != OrderWindowOverflowed {
		t.Fatalf("the overflowing event outcome = %q, want %q", got, OrderWindowOverflowed)
	}
	v := p.Snapshot()
	if v.State != ProjectionDegraded {
		t.Fatalf("state after overflow = %q, want %q", v.State, ProjectionDegraded)
	}
	if v.Reason != orderReasonWindowOverflow {
		t.Fatalf("reason = %q, want %q", v.Reason, orderReasonWindowOverflow)
	}
	if !v.ResyncRequired {
		t.Fatal("an overflowed window must ask for another snapshot")
	}
	// Nothing was silently dropped: every event that arrived is a row.
	if len(v.Orders) != maxBufferedOrderEvents+1 {
		t.Fatalf("rows after overflow = %d, want %d", len(v.Orders), maxBufferedOrderEvents+1)
	}
	// And the window it poisoned can never complete.
	if got := p.ApplySnapshot(gen, nil, 900, 9_500, true); got != SnapshotStaleWindow {
		t.Fatalf("the abandoned window accepted a snapshot: %q", got)
	}
	if state := p.Snapshot().State; state == ProjectionLive {
		t.Fatal("an overflowed window must never reach LIVE without a fresh snapshot")
	}
}

// ---- ordering / idempotency ---------------------------------------------------

// Private streams deliver at least once and can reorder. A redelivered event
// must be a no-op and an older one must not undo a newer one — otherwise a
// filled quantity walks backwards on the screen.
func TestOpenOrderApplyIsIdempotentAndRejectsBackwardsRevisions(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, nil, 700, 800)

	first := orderEvent("1", OrderStateOpen, 1_000, func(e *OrderEvent) { e.VenueVersion = "5" })
	if got := p.Apply(first); got != OrderApplied {
		t.Fatalf("first delta outcome = %q, want %q", got, OrderApplied)
	}
	if got := p.Apply(first); got != OrderIgnoredDuplicate {
		t.Fatalf("redelivery outcome = %q, want %q", got, OrderIgnoredDuplicate)
	}

	backwards := orderEvent("1", OrderStatePartial, 900, func(e *OrderEvent) {
		e.VenueVersion = "4"
		e.FilledQty = "9"
		e.RemainingQty = "1"
	})
	if got := p.Apply(backwards); got != OrderIgnoredStale {
		t.Fatalf("backwards delta outcome = %q, want %q", got, OrderIgnoredStale)
	}
	if row := rowByID(t, p.Snapshot(), "1"); row.RemainingQty != "10" || row.FilledQty != "0" {
		t.Fatalf("a backwards delta changed the row: %+v", row)
	}

	forward := orderEvent("1", OrderStatePartial, 1_100, func(e *OrderEvent) {
		e.VenueVersion = "6"
		e.FilledQty = "7"
		e.RemainingQty = "3"
	})
	if got := p.Apply(forward); got != OrderApplied {
		t.Fatalf("forward delta outcome = %q, want %q", got, OrderApplied)
	}
	row := rowByID(t, p.Snapshot(), "1")
	if row.RemainingQty != "3" || row.FilledQty != "7" || row.State != OrderStatePartial {
		t.Fatalf("the forward delta did not land: %+v", row)
	}
}

// A venue revision marker is a DECIMAL NUMBER carried as text. Compared as text
// "10" sorts before "9", so revision 10 would be discarded as older than 9 and
// the row would freeze one update behind for the rest of the session. Both
// statements below carry the SAME event time, so nothing but the marker can
// order them.
func TestOpenOrderRevisionsAreComparedNumericallyNotAsText(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, nil, 700, 800)

	nine := orderEvent("1", OrderStateOpen, 1_000, func(e *OrderEvent) { e.VenueVersion = "9" })
	if got := p.Apply(nine); got != OrderApplied {
		t.Fatalf("revision 9 outcome = %q, want %q", got, OrderApplied)
	}
	ten := orderEvent("1", OrderStatePartial, 1_000, func(e *OrderEvent) {
		e.VenueVersion = "10"
		e.FilledQty = "5"
		e.RemainingQty = "5"
	})
	if got := p.Apply(ten); got != OrderApplied {
		t.Fatalf("revision 10 outcome = %q, want %q", got, OrderApplied)
	}
	if row := rowByID(t, p.Snapshot(), "1"); row.RemainingQty != "5" || row.VenueVersion != "10" {
		t.Fatalf("revision 10 was treated as older than 9: %+v", row)
	}
}

// A marker that is not a number orders nothing, but two IDENTICAL ones still
// prove the same statement was delivered twice.
func TestOpenOrderOpaqueRevisionStillProvesARedelivery(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, nil, 700, 800)
	ev := orderEvent("1", OrderStateOpen, 1_000, func(e *OrderEvent) { e.VenueVersion = "rev-a" })
	if got := p.Apply(ev); got != OrderApplied {
		t.Fatalf("first delivery outcome = %q, want %q", got, OrderApplied)
	}
	if got := p.Apply(ev); got != OrderIgnoredDuplicate {
		t.Fatalf("redelivery outcome = %q, want %q", got, OrderIgnoredDuplicate)
	}
}

// A venue that publishes no per-order revision is ordered by its event time
// alone, and the same rule must hold there.
func TestOpenOrderRevisionFallsBackToEventTimeWhenTheVenuePublishesNoVersion(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, nil, 700, 800)
	if got := p.Apply(orderEvent("1", OrderStateOpen, 2_000)); got != OrderApplied {
		t.Fatalf("first delta outcome = %q, want %q", got, OrderApplied)
	}
	stale := orderEvent("1", OrderStatePartial, 1_500, func(e *OrderEvent) { e.RemainingQty = "1" })
	if got := p.Apply(stale); got != OrderIgnoredStale {
		t.Fatalf("older-by-time delta outcome = %q, want %q", got, OrderIgnoredStale)
	}
	if row := rowByID(t, p.Snapshot(), "1"); row.RemainingQty != "10" {
		t.Fatalf("an older-by-time delta changed the row: %+v", row)
	}
}

// A REST response is not automatically newer than what the stream already
// delivered: the read can be answered from a lagging replica, and a swap that
// simply overwrote the row would walk a fill backwards.
func TestOpenOrderSnapshotDoesNotOverwriteANewerStreamRow(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 1_000, func(e *OrderEvent) { e.VenueVersion = "1" })}, 900, 1_000)

	fresher := orderEvent("1", OrderStatePartial, 2_000, func(e *OrderEvent) {
		e.VenueVersion = "9"
		e.FilledQty = "6"
		e.RemainingQty = "4"
	})
	if got := p.Apply(fresher); got != OrderApplied {
		t.Fatalf("stream delta outcome = %q, want %q", got, OrderApplied)
	}

	lagging := snapshotRow("1", 1_500, func(e *OrderEvent) {
		e.VenueVersion = "3"
		e.FilledQty = "0"
		e.RemainingQty = "10"
	})
	gen := p.BeginWindow()
	if got := p.ApplySnapshot(gen, []OrderEvent{lagging}, 2_100, 2_200, true); got != SnapshotApplied {
		t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	row := rowByID(t, p.Snapshot(), "1")
	if row.RemainingQty != "4" || row.FilledQty != "6" || row.VenueVersion != "9" {
		t.Fatalf("a lagging response overwrote a newer stream row: %+v", row)
	}
}

// ---- deltas that do not carry a whole row -------------------------------------

// Venues publish order updates, not order rows: a partial-fill frame may carry
// only the quantities. Overwriting the stored row with it would blank the price,
// the side and the client id the operator needs to act on the order.
func TestOpenOrderIncompleteDeltaMergesIntoTheStoredRow(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 1_000, func(e *OrderEvent) {
		e.RawQty = "10"
		e.RawQtyUnit = "contracts"
		e.Conditional = TriTrue
	})}, 900, 1_000)

	delta := OrderEvent{
		MarketType:   "usdm",
		Symbol:       "XRPUSDT",
		VenueOrderID: "1",
		State:        OrderStatePartial,
		EventTimeMs:  2_000,
		FilledQty:    "4",
		RemainingQty: "6",
		Source:       OrderSourceStream,
	}
	if got := p.Apply(delta); got != OrderApplied {
		t.Fatalf("partial delta outcome = %q, want %q", got, OrderApplied)
	}
	row := rowByID(t, p.Snapshot(), "1")
	if row.FilledQty != "4" || row.RemainingQty != "6" || row.State != OrderStatePartial {
		t.Fatalf("the delta did not land: %+v", row)
	}
	if row.Price != "2.5" || row.Side != "sell" || row.ClientOrderID != "cc-1" ||
		row.OriginalQty != "10" || row.TimeInForce != "GTC" || row.ReduceOnly != TriFalse ||
		row.RawQty != "10" || row.RawQtyUnit != "contracts" || row.Conditional != TriTrue {
		t.Fatalf("the merge blanked members the delta did not carry: %+v", row)
	}
}

// The same frame about an order the projection has never seen cannot be merged
// into anything, and inventing a row from it would put a sideless, priceless
// order on the screen. It asks for a re-read instead.
func TestOpenOrderUnknownIncompleteDeltaAsksForAResnapshot(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, nil, 900, 1_000)

	got := p.Apply(OrderEvent{
		MarketType:   "usdm",
		Symbol:       "XRPUSDT",
		VenueOrderID: "77",
		State:        OrderStatePartial,
		EventTimeMs:  2_000,
		Source:       OrderSourceStream,
	})
	if got != OrderResyncRequired {
		t.Fatalf("unknown incomplete delta outcome = %q, want %q", got, OrderResyncRequired)
	}
	v := p.Snapshot()
	if len(v.Orders) != 0 {
		t.Fatalf("no row may be invented from an unusable delta, got %+v", v.Orders)
	}
	if !v.ResyncRequired {
		t.Fatal("an unusable delta must ask for another window")
	}
	if v.Complete() {
		t.Fatal("a projection that knows it missed an order must not prove its row set")
	}
}

// An unknown order whose frame DOES carry the whole row is adopted: the stream
// is the fast path, and waiting a whole re-read period to show an order that
// arrived complete would defeat the point.
func TestOpenOrderUnknownCompleteDeltaIsAdopted(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, nil, 900, 1_000)
	if got := p.Apply(orderEvent("77", OrderStateOpen, 2_000)); got != OrderApplied {
		t.Fatalf("unknown complete delta outcome = %q, want %q", got, OrderApplied)
	}
	if row := rowByID(t, p.Snapshot(), "77"); row.Price != "2.5" {
		t.Fatalf("the adopted row lost its payload: %+v", row)
	}
}

// A delta the projection cannot key is not a state change, it is a broken row.
func TestOpenOrderMalformedDeltaIsRejectedBeforeItReachesTheBuffer(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	p.BeginWindow()
	for name, ev := range map[string]OrderEvent{
		"no market type":    orderEvent("1", OrderStateOpen, 1_000, func(e *OrderEvent) { e.MarketType = "" }),
		"no symbol":         orderEvent("1", OrderStateOpen, 1_000, func(e *OrderEvent) { e.Symbol = "" }),
		"no venue order id": orderEvent("1", OrderStateOpen, 1_000, func(e *OrderEvent) { e.VenueOrderID = "" }),
		"unknown state":     orderEvent("1", OrderState("resting"), 1_000),
	} {
		if got := p.Apply(ev); got != OrderRejectedMalformed {
			t.Errorf("%s: outcome = %q, want %q", name, got, OrderRejectedMalformed)
		}
	}
	if n := p.bufferedCount(); n != 0 {
		t.Fatalf("malformed events reached the buffer: %d", n)
	}
}

// Rejecting an event is not enough: once an authenticated adapter produced an
// event the projection cannot fold, its old rows are no longer a complete
// answer and the current snapshot window must be burned.
func TestOpenOrderMalformedDeltaFailsClosedAndBurnsAnOpenWindow(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		openWindow bool
		ev         OrderEvent
	}{
		{name: "invalid state while live", ev: orderEvent("1", OrderState("working"), 2_000)},
		{name: "missing identity during window", openWindow: true, ev: orderEvent("1", OrderStateOpen, 2_000, func(e *OrderEvent) { e.VenueOrderID = "" })},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newScopedOrderProjection(t)
			goLive(t, p, nil, 900, 1_000)
			var gen uint64
			if tc.openWindow {
				gen = p.BeginWindow()
			}
			if got := p.Apply(tc.ev); got != OrderRejectedMalformed {
				t.Fatalf("malformed outcome = %q, want %q", got, OrderRejectedMalformed)
			}
			v := p.Snapshot()
			if v.Complete() || !v.ResyncRequired || v.State != ProjectionDegraded {
				t.Fatalf("malformed event did not fail closed: %+v", v)
			}
			if tc.openWindow {
				if v.WindowOpen {
					t.Fatal("malformed event left its snapshot window open")
				}
				if got := p.ApplySnapshot(gen, nil, 1_900, 2_100, true); got != SnapshotStaleWindow {
					t.Fatalf("burned window accepted a late response: %q", got)
				}
			}
		})
	}
}

// ---- terminal rows: removal and the tombstone ---------------------------------

// A terminal removes the row, and a LATER-ARRIVING but OLDER open frame for the
// same order must not bring it back — a cancelled order that reappears is an
// order the operator will try to cancel again.
func TestOpenOrderTerminalTombstoneBlocksAResurrectingDelta(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 1_000)}, 900, 1_000)

	if got := p.Apply(orderEvent("1", OrderStateTerminal, 2_000)); got != OrderRemoved {
		t.Fatalf("terminal outcome = %q, want %q", got, OrderRemoved)
	}
	if v := p.Snapshot(); len(v.Orders) != 0 {
		t.Fatalf("a terminal must remove the row, got %v", orderIDs(v))
	}
	if got := p.Apply(orderEvent("1", OrderStateOpen, 1_500)); got != OrderIgnoredStale {
		t.Fatalf("a delta older than the terminal outcome = %q, want %q", got, OrderIgnoredStale)
	}
	if v := p.Snapshot(); len(v.Orders) != 0 {
		t.Fatalf("a stale delta resurrected a terminal order: %v", orderIDs(v))
	}
	// A strictly NEWER frame is a different statement and is allowed through: the
	// tombstone orders events, it does not ban an id forever.
	if got := p.Apply(orderEvent("1", OrderStateOpen, 2_500)); got != OrderApplied {
		t.Fatalf("a delta newer than the terminal outcome = %q, want %q", got, OrderApplied)
	}
}

// A lagging REST replica is not allowed to undo a terminal the stream has
// already proven. Only a snapshot row with a provably newer venue revision may
// reopen the same venue order id.
func TestOpenOrderSnapshotCannotResurrectATerminalWithoutNewerEvidence(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		revision    string
		eventTimeMs int64
		wantOpen    bool
	}{
		{name: "older revision", revision: "9", eventTimeMs: 1_500},
		{name: "equal revision", revision: "10", eventTimeMs: 2_000},
		{name: "unorderable", revision: "", eventTimeMs: 0},
		{name: "newer revision", revision: "11", eventTimeMs: 2_500, wantOpen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newScopedOrderProjection(t)
			goLive(t, p, []OrderEvent{snapshotRow("1", 1_000, func(e *OrderEvent) { e.VenueVersion = "8" })}, 900, 1_000)
			terminal := orderEvent("1", OrderStateTerminal, 2_000, func(e *OrderEvent) { e.VenueVersion = "10" })
			if got := p.Apply(terminal); got != OrderRemoved {
				t.Fatalf("terminal outcome = %q, want %q", got, OrderRemoved)
			}

			gen := p.BeginWindow()
			row := snapshotRow("1", tc.eventTimeMs, func(e *OrderEvent) { e.VenueVersion = tc.revision })
			if got := p.ApplySnapshot(gen, []OrderEvent{row}, 3_000, 3_100, true); got != SnapshotApplied {
				t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
			}
			v := p.Snapshot()
			if gotOpen := len(v.Orders) == 1; gotOpen != tc.wantOpen {
				t.Fatalf("open after %s snapshot = %v, want %v; rows=%+v", tc.name, gotOpen, tc.wantOpen, v.Orders)
			}
			if tc.wantOpen {
				if n := p.tombstoneCount(); n != 0 {
					t.Fatalf("provably newer row left %d tombstones, want 0", n)
				}
			} else if n := p.tombstoneCount(); n != 1 {
				t.Fatalf("unsafe snapshot discarded terminal evidence: tombstones=%d, want 1", n)
			}
		})
	}
}

// A completed read may prune a tombstone only when the row it carries proves a
// newer incarnation of the same venue order id. Mere completion is not an
// ordering fact against a lagging replica.
func TestOpenOrderTombstonesArePrunedByACompletedRead(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 1_000, func(e *OrderEvent) { e.VenueVersion = "1" })}, 900, 1_000)
	if got := p.Apply(orderEvent("1", OrderStateTerminal, 2_000, func(e *OrderEvent) { e.VenueVersion = "2" })); got != OrderRemoved {
		t.Fatalf("terminal outcome = %q, want %q", got, OrderRemoved)
	}
	if n := p.tombstoneCount(); n != 1 {
		t.Fatalf("tombstones after a terminal = %d, want 1", n)
	}
	goLive(t, p, []OrderEvent{snapshotRow("1", 3_000, func(e *OrderEvent) { e.VenueVersion = "3" })}, 3_000, 3_100)
	if n := p.tombstoneCount(); n != 0 {
		t.Fatalf("tombstones after a provably newer completed read = %d, want 0", n)
	}
	// The newer snapshot row now owns the ordering evidence.
	if got := p.Apply(orderEvent("1", OrderStateOpen, 1_500)); got != OrderIgnoredStale {
		t.Fatalf("a delta older than the newer snapshot outcome = %q, want %q", got, OrderIgnoredStale)
	}
	if v := p.Snapshot(); len(v.Orders) != 1 {
		t.Fatalf("the newer snapshot row was lost: %v", orderIDs(v))
	}
}

// A terminal the venue stamped with neither a time nor a revision leaves a
// marker that an equally unorderable or empty snapshot cannot safely outrank.
// Retaining it is fail-closed; the bounded tombstone set prevents memory growth.
func TestOpenOrderUncomparableTombstoneSurvivesAnUnorderableCompletedRead(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 1_000)}, 900, 1_000)

	blind := orderEvent("1", OrderStateTerminal, 0, func(e *OrderEvent) { e.VenueVersion = "" })
	if got := p.Apply(blind); got != OrderRemoved {
		t.Fatalf("unstamped terminal outcome = %q, want %q", got, OrderRemoved)
	}
	// While the marker stands, nothing can reopen the id — not even a later frame.
	if got := p.Apply(orderEvent("1", OrderStateOpen, 2_000)); got != OrderIgnoredStale {
		t.Fatalf("delta against an uncomparable marker outcome = %q, want %q", got, OrderIgnoredStale)
	}

	goLive(t, p, nil, 3_000, 3_100)
	if n := p.tombstoneCount(); n != 1 {
		t.Fatalf("uncomparable marker was discarded without newer evidence: %d", n)
	}
	if got := p.Apply(orderEvent("1", OrderStateOpen, 3_500)); got != OrderIgnoredStale {
		t.Fatalf("unproven reopen against an uncomparable marker = %q, want %q", got, OrderIgnoredStale)
	}
}

// ---- symbol scope --------------------------------------------------------------

// The projection holds one account's orders, and the account trades symbols this
// hedge session never asked about. Carrying them would put unrelated positions on
// the operator's screen and let an unrelated venue's order flow exhaust the
// window buffer.
func TestOpenOrderProjectionIgnoresSymbolsOutsideItsScope(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t, "XRPUSDT")
	goLive(t, p, nil, 900, 1_000)

	outside := orderEvent("1", OrderStateOpen, 2_000, func(e *OrderEvent) { e.Symbol = "DOGEUSDT" })
	if got := p.Apply(outside); got != OrderIgnoredOutOfScope {
		t.Fatalf("out-of-scope delta outcome = %q, want %q", got, OrderIgnoredOutOfScope)
	}
	if v := p.Snapshot(); len(v.Orders) != 0 {
		t.Fatalf("an out-of-scope order entered the projection: %v", orderIDs(v))
	}
	// A read that answers wider than the scope is normal (an account-wide venue
	// endpoint); the extra rows are dropped, not treated as a failure.
	gen := p.BeginWindow()
	rows := []OrderEvent{snapshotRow("1", 2_000), snapshotRow("2", 2_000, func(e *OrderEvent) { e.Symbol = "DOGEUSDT" })}
	if got := p.ApplySnapshot(gen, rows, 2_100, 2_200, true); got != SnapshotApplied {
		t.Fatalf("wider-than-scope snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	if got := orderIDs(p.Snapshot()); len(got) != 1 || got[0] != "1" {
		t.Fatalf("the swap kept out-of-scope rows: %v", got)
	}
}

// The scope arrives from the hub's refcounted instrument union, which has its own
// generation. An update that is older than the one already installed is a late
// frame and must not shrink a scope that has since grown.
func TestOpenOrderSymbolScopeUpdatesAreOrderedByGeneration(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t, "XRPUSDT")
	if !p.setSymbolScope(2, []string{"XRPUSDT", "DOGEUSDT"}) {
		t.Fatal("a newer scope generation must be accepted")
	}
	if p.setSymbolScope(1, []string{"XRPUSDT"}) {
		t.Fatal("an older scope generation must be refused")
	}
	goLive(t, p, nil, 900, 1_000)
	inside := orderEvent("1", OrderStateOpen, 2_000, func(e *OrderEvent) { e.Symbol = "DOGEUSDT" })
	if got := p.Apply(inside); got != OrderApplied {
		t.Fatalf("a delta inside the widened scope outcome = %q, want %q", got, OrderApplied)
	}
	if v := p.Snapshot(); v.SymbolScopeGeneration != 2 {
		t.Fatalf("scope generation = %d, want 2", v.SymbolScopeGeneration)
	}
}

// A live receipt covered only the old union. Widening that union cannot claim
// that the newly added symbols were read until a matching complete snapshot
// lands.
func TestOpenOrderScopeExpansionInvalidatesCompletenessUntilMatchingRead(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t, "XRPUSDT")
	goLive(t, p, nil, 900, 1_000)
	if !p.setSymbolScope(2, []string{"XRPUSDT", "DOGEUSDT"}) {
		t.Fatal("scope expansion was refused")
	}
	v := p.Snapshot()
	if v.Complete() || !v.ResyncRequired {
		t.Fatalf("expanded-but-unread scope claimed completeness: %+v", v)
	}
}

// A response belongs to both the projection window and the exact scope
// generation present when the read began. A late old-scope answer may not prove
// the widened scope empty.
func TestOpenOrderSnapshotIsRejectedWhenScopeChangesDuringItsWindow(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t, "XRPUSDT")
	goLive(t, p, nil, 900, 1_000)
	gen := p.BeginWindow()
	if !p.setSymbolScope(2, []string{"XRPUSDT", "DOGEUSDT"}) {
		t.Fatal("scope expansion was refused")
	}
	if got := p.ApplySnapshot(gen, nil, 2_000, 2_100, true); got == SnapshotApplied {
		t.Fatal("an old-scope response published the widened scope as complete")
	}
	if v := p.Snapshot(); v.Complete() || !v.ResyncRequired {
		t.Fatalf("scope-mismatched response restored false completeness: %+v", v)
	}
}

// When the union shrinks, the rows it no longer covers must go with it: nothing
// will ever refresh them again, so they would sit on the screen forever.
func TestOpenOrderNarrowedSymbolScopeEvictsTheRowsItNoLongerCovers(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t, "XRPUSDT", "DOGEUSDT")
	goLive(t, p, []OrderEvent{
		snapshotRow("1", 1_000),
		snapshotRow("2", 1_000, func(e *OrderEvent) { e.Symbol = "DOGEUSDT" }),
	}, 900, 1_000)
	if !p.setSymbolScope(2, []string{"XRPUSDT"}) {
		t.Fatal("a newer scope generation must be accepted")
	}
	if got := orderIDs(p.Snapshot()); len(got) != 1 || got[0] != "1" {
		t.Fatalf("rows after narrowing = %v, want only the in-scope one", got)
	}
}

// A projection whose scope was never injected knows nothing about which symbols
// it covers. Swapping in a read there would render "no resting orders" for an
// account whose orders were all filtered away by an empty union.
func TestOpenOrderProjectionWithoutASymbolScopeRefusesToProveEmptiness(t *testing.T) {
	t.Parallel()

	p := New()
	gen := p.BeginWindow()
	if got := p.ApplySnapshot(gen, []OrderEvent{snapshotRow("1", 1_000)}, 900, 1_000, true); got != SnapshotRefusedScopeUnset {
		t.Fatalf("unscoped snapshot outcome = %q, want %q", got, SnapshotRefusedScopeUnset)
	}
	v := p.Snapshot()
	if v.State != ProjectionDegraded || v.Complete() {
		t.Fatalf("an unscoped projection must stay unproven, got %+v", v)
	}
	if v.Reason != orderReasonScopeUnset {
		t.Fatalf("reason = %q, want %q", v.Reason, orderReasonScopeUnset)
	}
}

// ---- degradation ---------------------------------------------------------------

// Degradation is a FRESHNESS statement. Clearing the rows would turn "these are
// the last orders we could prove" into "there are no orders", which is the one
// claim a degraded projection may never make.
func TestOpenOrderMarkDegradedKeepsTheLastRowsAndOnlyLowersTheirStanding(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 1_000)}, 900, 1_000)
	p.MarkDegraded("private_transport_stale")

	v := p.Snapshot()
	if v.State != ProjectionDegraded {
		t.Fatalf("state = %q, want %q", v.State, ProjectionDegraded)
	}
	if v.Reason != "private_transport_stale" {
		t.Fatalf("reason = %q, want the caller's reason", v.Reason)
	}
	if len(v.Orders) != 1 {
		t.Fatalf("degrading dropped the last rows: %v", orderIDs(v))
	}
	if v.Complete() {
		t.Fatal("a degraded projection must not prove its row set")
	}
	if v.SnapshotCompletedAtMs != 1_000 {
		t.Fatalf("the last proven read marker = %d, want 1000", v.SnapshotCompletedAtMs)
	}
}

// Degrading ends whatever window was open — the read that window was waiting for
// is exactly what failed — and the deltas it had buffered are applied rather than
// thrown away.
func TestOpenOrderMarkDegradedEndsTheOpenWindowWithoutLosingItsBuffer(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, nil, 700, 800)
	gen := p.BeginWindow()
	if got := p.Apply(orderEvent("1", OrderStateOpen, 2_000)); got != OrderBuffered {
		t.Fatalf("apply during an open window = %q, want %q", got, OrderBuffered)
	}
	p.MarkDegraded("repair_failed")
	if v := p.Snapshot(); len(v.Orders) != 1 {
		t.Fatalf("the buffered delta was lost: %v", orderIDs(v))
	}
	if got := p.ApplySnapshot(gen, nil, 1_900, 2_100, true); got != SnapshotStaleWindow {
		t.Fatalf("a degraded window accepted its answer: %q", got)
	}
}

// Re-reading after a degradation is its own state: the rows are last-good and a
// fresh read is already in flight, which is neither "live" nor "nothing is being
// done about it".
func TestOpenOrderWindowAfterDegradationReportsResnapshotInProgress(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 1_000)}, 900, 1_000)
	p.MarkDegraded("private_transport_stale")
	gen := p.BeginWindow()
	v := p.Snapshot()
	if v.State != ProjectionRecovering {
		t.Fatalf("state = %q, want %q", v.State, ProjectionRecovering)
	}
	if v.Complete() {
		t.Fatal("an in-flight re-read proves nothing until it completes")
	}
	if got := p.ApplySnapshot(gen, nil, 2_000, 2_100, true); got != SnapshotApplied {
		t.Fatalf("snapshot outcome = %q, want %q", got, SnapshotApplied)
	}
	if v := p.Snapshot(); v.State != ProjectionLive || v.Reason != "" {
		t.Fatalf("a completed re-read must clear the degradation, got %+v", v)
	}
	// A periodic re-read of a HEALTHY projection is not a degradation.
	p.BeginWindow()
	if state := p.Snapshot().State; state != ProjectionLive {
		t.Fatalf("state during a routine window = %q, want %q", state, ProjectionLive)
	}
}

// ---- read shape -----------------------------------------------------------------

// The rows are read out of a map, so without an explicit order the screen would
// reshuffle on every poll and a diff of two reads would be meaningless.
func TestOpenOrderRowsAreReturnedInAStableOrder(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t, "XRPUSDT", "DOGEUSDT")
	goLive(t, p, []OrderEvent{
		snapshotRow("9", 1_000, func(e *OrderEvent) { e.Symbol = "DOGEUSDT" }),
		snapshotRow("2", 1_000),
		snapshotRow("10", 1_000),
		snapshotRow("1", 1_000, func(e *OrderEvent) { e.MarketType = "spot" }),
	}, 900, 1_000)

	// market ("spot" < "usdm"), then symbol, then side, then id as text.
	want := []string{"1", "9", "10", "2"}
	for i := 0; i < 8; i++ {
		if got := orderIDs(p.Snapshot()); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("read %d order = %v, want %v", i, got, want)
		}
	}
}

// The view is a copy. A consumer that sorts, truncates or edits what it was
// handed must not be editing the projection's own rows.
func TestOpenOrderViewIsACopyOfTheProjection(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 1_000)}, 900, 1_000)
	v := p.Snapshot()
	v.Orders[0].RemainingQty = "0"
	if row := rowByID(t, p.Snapshot(), "1"); row.RemainingQty != "10" {
		t.Fatalf("the view aliased the projection's rows: %+v", row)
	}
}

// ---- concurrency ------------------------------------------------------------------

// The hub applies deltas on its stream goroutine, runs the periodic window on its
// repair goroutine, and the HTTP surface reads while both run.
func TestOpenOrderProjectionIsSafeUnderConcurrentUse(t *testing.T) {
	t.Parallel()

	p := newScopedOrderProjection(t)
	goLive(t, p, nil, 0, 100)

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				p.Apply(orderEvent(fmt.Sprintf("w%d-%d", w, i), OrderStateOpen, int64(1_000+i)))
				p.Apply(orderEvent(fmt.Sprintf("w%d-%d", w, i), OrderStateTerminal, int64(2_000+i)))
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = p.Snapshot()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			gen := p.BeginWindow()
			p.ApplySnapshot(gen, nil, int64(3_000+i), int64(3_100+i), true)
			p.MarkDegraded("repair_failed")
			p.setSymbolScope(uint64(2+i), []string{"XRPUSDT"})
		}
	}()
	wg.Wait()
}

// setSymbolScope is the venue-agnostic test/helper seam. An empty market type is
// a wildcard for the named symbol; production hubs use SetScope so a
// multi-product account can never collapse spot and derivatives coverage.
func (p *Projection) setSymbolScope(generation uint64, symbols []string) bool {
	next := make([]Scope, 0, len(symbols))
	for _, symbol := range symbols {
		next = append(next, Scope{Symbol: symbol})
	}
	return p.SetScope(generation, next)
}

func TestMarketScopedReplay(t *testing.T) {
	p := New()
	p.SetScope(1, []Scope{{MarketType: "usdm", AllSymbols: true}})
	gen := p.BeginWindow()
	a := orderEvent("same-id", OrderStateOpen, 20)
	b := a
	b.MarketType = "spot"
	if p.Apply(a) != OrderBuffered || p.Apply(b) != OrderIgnoredOutOfScope {
		t.Fatal("mixed market coverage")
	}
	p.ApplySnapshot(gen, []OrderEvent{b}, 10, 30, true)
	if v := p.Snapshot(); !v.Complete() || len(v.Orders) != 1 || v.Orders[0] != a {
		t.Fatalf("unexpected market view: %+v", v)
	}
}

func TestRESTOnlySnapshotHasNoStreamGuarantee(t *testing.T) {
	p := newScopedOrderProjection(t)
	goLive(t, p, []OrderEvent{snapshotRow("1", 100)}, 90, 110)
	p.MarkRESTReconciled("rest_only")
	v := p.Snapshot()
	if v.Complete() || v.State != ProjectionDegraded || v.ResyncRequired || len(v.Orders) != 1 {
		t.Fatalf("unexpected REST-only view: %+v", v)
	}
}
