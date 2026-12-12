package cooldown

import (
	"testing"
	"time"
)

// BenchmarkCooldown measures concurrent reads mixed with late signals that
// must leave the active deadline unchanged.
func BenchmarkCooldown(b *testing.B) {
	now := time.Unix(100, 0)
	until := now.Add(time.Minute)
	stale := until.Add(-time.Second)
	g := NewGate(func() time.Time { return now })
	g.states["demo"] = State{Venue: "demo", Mode: ModeTimed, BanUntil: until, StatusCode: 429}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for i := 0; pb.Next(); i++ {
			var state State
			if i%10 == 0 {
				state = g.TripTimed("demo", stale, 429, "quota", "http", "late")
			} else {
				state = g.State("demo")
			}
			if !state.BanUntil.Equal(until) {
				b.Error("deadline changed")
				return
			}
		}
	})
}
