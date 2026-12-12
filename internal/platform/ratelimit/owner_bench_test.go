package ratelimit

import (
	"testing"
	"time"
)

// Short windows bound retained history. High limits isolate admission cost
// including contention and pruning, without intentional quota waits.
func BenchmarkRateLimiter(b *testing.B) {
	o := NewOwner(OwnerConfig{
		AggregateCapacity: 1_000_000,
		AggregateWindow:   time.Millisecond,
		Endpoints: map[string]EndpointConfig{
			"books": {Capacity: 500_000, Window: time.Millisecond},
		},
	})
	ctx := b.Context()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := o.Admit(ctx, "books", 1); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
