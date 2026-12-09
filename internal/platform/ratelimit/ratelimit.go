package ratelimit

import (
	"context"
	"sync"
	"time"
)

type RateLimiter struct {
	mu       sync.Mutex
	maxRPS   int
	next     time.Time
	interval time.Duration
}

func NewRateLimiter(maxRPS int) *RateLimiter {
	rl := &RateLimiter{maxRPS: maxRPS}
	if maxRPS > 0 {
		rl.interval = time.Second / time.Duration(maxRPS)
	}
	return rl
}

func (r *RateLimiter) Acquire(ctx context.Context) error {
	if r == nil || r.maxRPS <= 0 {
		return nil
	}

	r.mu.Lock()
	now := time.Now()
	if r.next.Before(now) {
		r.next = now
	}
	wait := r.next.Sub(now)
	r.next = r.next.Add(r.interval)
	r.mu.Unlock()

	if wait <= 0 {
		return nil
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
