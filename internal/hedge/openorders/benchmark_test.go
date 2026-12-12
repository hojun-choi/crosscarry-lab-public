package openorders

import (
	"strconv"
	"testing"
)

// BenchmarkSnapshotReplay measures one read window, including replay.
// Construction of input events and sorting the display copy are outside the timer.
func BenchmarkSnapshotReplay(b *testing.B) {
	p := New()
	p.SetScope(1, []Scope{{MarketType: "usdm", Symbol: "XRPUSDT"}})
	rows := make([]OrderEvent, 100)
	for i := range rows {
		rows[i] = snapshotRow(strconv.Itoa(i), 1)
	}
	var updates [20]OrderEvent
	for i := range updates {
		updates[i] = orderEvent(strconv.Itoa(i), OrderStatePartial, 1)
		updates[i].FilledQty = "1"
		updates[i].RemainingQty = "9"
	}
	b.ReportAllocs()
	var start int64
	for b.Loop() {
		start += 100
		generation := p.BeginWindow()
		for i := range updates {
			updates[i].ReceivedAtMs = start + 10
			updates[i].EventTimeMs = start + 10
			p.Apply(updates[i])
		}
		if p.ApplySnapshot(generation, rows, start, start+20, true) != SnapshotApplied {
			b.Fatal("snapshot refused")
		}
	}
	view := p.Snapshot()
	if !view.Complete() || len(view.Orders) != len(rows) {
		b.Fatal("incomplete view")
	}
	for _, ev := range view.Orders {
		id, err := strconv.Atoi(ev.VenueOrderID)
		if err != nil || id < len(updates) && (ev.RemainingQty != "9" || ev.EventTimeMs != start+10) {
			b.Fatalf("unexpected order after replay: %+v", ev)
		}
	}
}
