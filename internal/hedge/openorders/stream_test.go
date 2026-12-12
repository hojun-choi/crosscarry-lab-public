package openorders

import (
	"testing"
	"time"
)

func TestStreamReconnectRejectsOldCallbacksDuringNewRead(t *testing.T) {
	p := newScopedOrderProjection(t)
	s := NewStream(p, func() time.Time { return time.UnixMilli(110) })
	first := s.BeginStreamGeneration()
	oldRead := p.BeginWindow()
	second := s.BeginStreamGeneration()
	if first == second || !p.Snapshot().ResyncRequired {
		t.Fatal("reconnect must invalidate the previous connection and request a read")
	}

	read := p.BeginWindow()
	// The old socket sends a later venue timestamp, then closes late.
	s.ApplyStreamEvents(first, []OrderEvent{orderEvent("old", OrderStateOpen, 200)})
	s.EndStreamGeneration(first, "late_disconnect")
	if got := p.ApplySnapshot(oldRead, nil, 10, 20, true); got != SnapshotStaleWindow {
		t.Fatalf("old read = %q", got)
	}
	events := []OrderEvent{orderEvent("new", OrderStateOpen, 3)}
	s.ApplyStreamEvents(second, events)
	if got := p.ApplySnapshot(read, nil, 100, 120, true); got != SnapshotApplied {
		t.Fatalf("current read = %q", got)
	}
	v := p.Snapshot()
	if !v.Complete() || len(v.Orders) != 1 || v.Orders[0].VenueOrderID != "new" {
		t.Fatalf("unexpected view after reconnect: %+v", v)
	}
	if v.Orders[0].ReceivedAtMs != 110 || v.Orders[0].EventTimeMs != 3 || events[0].ReceivedAtMs != 3 {
		t.Fatal("stamp the local copy while preserving venue time and input")
	}
}

func TestStreamDisconnectInvalidatesReadAndRejectsMoreEvents(t *testing.T) {
	p := newScopedOrderProjection(t)
	s := NewStream(p, nil)
	gen := s.BeginStreamGeneration()
	goLive(t, p, []OrderEvent{snapshotRow("A", 1)}, 1, 2)
	read := p.BeginWindow()
	s.EndStreamGeneration(gen, "")
	s.ApplyStreamEvents(gen, []OrderEvent{orderEvent("A", OrderStateTerminal, 3)})
	if got := p.ApplySnapshot(read, nil, 3, 4, true); got != SnapshotStaleWindow {
		t.Fatalf("interrupted read = %q", got)
	}
	v := p.Snapshot()
	if v.Complete() || !v.ResyncRequired || v.Reason != "private_transport_disconnected" || len(v.Orders) != 1 {
		t.Fatalf("expected last known row and a resync request: %+v", v)
	}
}
