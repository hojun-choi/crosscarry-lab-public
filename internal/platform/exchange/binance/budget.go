package binance

import (
	"sort"
	"sync"
	"time"
)

// BudgetOwner is the stateful per-pool cooldown / weight-budget state owner. It
// consumes the metadata that Do already parses into a *Result (used weight,
// order-count, SAPI IP/UID weight, cooldown signal, Retry-After) and maintains
// per-pool usage and cooldown state across requests. It is a neutral leaf
// component:
//
//   - It imports only the standard library and the existing binancehttp types
//     in this package. It does NOT import app, venue runtime, collector runtime,
//     Redis, server, harness, or forwarder code.
//   - It is NOT wired into any runtime path. Nothing polls, sleeps, blocks, or
//     mutates a request because of this state. The owner is for observability
//     and future wiring only; it records signals and answers
//     read-only questions ("is this pool cooling down at time T?").
//   - It performs no I/O and no clock reads except through an injectable clock,
//     so tests drive it deterministically.
//
// The five pools (WeightPool: PoolSpotIP / PoolFuturesIP / PoolSAPIIP /
// PoolSAPIUID / PoolOrderCount) are distinct counters: /api/* IP and /sapi/* IP
// are never merged, and SAPI UID is account-bound. The caller declares which pool
// a request drew from (via RequestSpec.Pool), so spot IP vs futures IP, and SAPI
// IP vs SAPI UID, never mix even though some share a header name.
//
// Cooldown timing reuses Result.CooldownDuration, which floors at fallbackCooldown
// (60s) and uses Retry-After when present — so this owner never re-parses
// Retry-After and never shortens an already-active cooldown.

// Clock returns the current time. NewBudgetOwner injects one so cooldown
// active/expired checks are deterministic in tests.
type Clock func() time.Time

// PoolUsage is the most recent observed usage signal for one weight pool. It is
// a pure value (no pointers/slices/maps), so copying it is a safe deep copy.
type PoolUsage struct {
	// Pool is the weight pool this usage belongs to.
	Pool WeightPool
	// HeaderSource is the response header the value came from
	// (e.g. "X-MBX-USED-WEIGHT-1M", "X-SAPI-USED-IP-WEIGHT-1M").
	HeaderSource string
	// Interval is the window suffix when available ("1M", "10S"); "" if not.
	Interval string
	// Used is the observed used amount in that window.
	Used int
	// ObservedAt is when the signal that produced this value was observed.
	ObservedAt time.Time
	// UpdatedAt is when this record was last written.
	UpdatedAt time.Time
}

// PoolCooldown is the cooldown state for one weight pool. It is a pure value
// (no pointers/slices/maps), so copying it is a safe deep copy.
type PoolCooldown struct {
	// Pool is the weight pool this cooldown belongs to.
	Pool WeightPool
	// StartedAt is when the current cooldown began. Zero if never tripped.
	StartedAt time.Time
	// EndsAt is when the cooldown expires. Zero if never tripped.
	EndsAt time.Time
	// Reason is the human-readable cooldown reason (Result.CooldownReason).
	Reason string
	// Class is the response classification that tripped the cooldown.
	Class ResponseClass
	// StatusCode is the HTTP status that tripped the cooldown (0 if none).
	StatusCode int
	// BinanceCode is the Binance error code that tripped the cooldown (0 if none).
	BinanceCode int
	// RetryAfter is the Retry-After-derived duration (0 if absent/unparseable).
	RetryAfter time.Duration
	// RetryAfterPresent reports whether a Retry-After header was present.
	RetryAfterPresent bool
	// ObservedAt is when the tripping response was observed.
	ObservedAt time.Time
}

// ActiveAt reports whether the cooldown is in effect at time at.
func (c PoolCooldown) ActiveAt(at time.Time) bool {
	return !c.EndsAt.IsZero() && at.Before(c.EndsAt)
}

// LimitSignal is the most recent limiting (cooldown-tripping) signal observed
// across all pools, for "last observed limiting signal" observability.
type LimitSignal struct {
	// Present is false until any limiting signal has been observed.
	Present bool
	// Pool is the pool the signal tripped.
	Pool WeightPool
	// Class is the response classification.
	Class ResponseClass
	// Reason is the human-readable reason.
	Reason string
	// StatusCode / BinanceCode are the source status and Binance error code.
	StatusCode  int
	BinanceCode int
	// ObservedAt is when the signal was observed.
	ObservedAt time.Time
}

// BudgetOwner maintains per-pool usage and cooldown state from observed Binance
// responses. It owns no goroutine and performs no I/O; callers feed it Results
// via Observe and read state via Snapshot / InCooldown.
type BudgetOwner struct {
	clock Clock

	mu         sync.Mutex
	usage      map[WeightPool]PoolUsage
	cooldown   map[WeightPool]PoolCooldown
	lastSignal LimitSignal
}

// NewBudgetOwner builds a BudgetOwner with an injected clock. A nil clock
// defaults to time.Now.
func NewBudgetOwner(clock Clock) *BudgetOwner {
	if clock == nil {
		clock = time.Now
	}
	return &BudgetOwner{
		clock:    clock,
		usage:    make(map[WeightPool]PoolUsage),
		cooldown: make(map[WeightPool]PoolCooldown),
	}
}

// Observe ingests one response. The pool is taken from spec.Pool (the caller
// declares which budget the request drew from), so signals are always recorded
// against the intended pool and pools that share a header name never mix. It
// records the pool's usage headers (when present) and, when res.ShouldCooldown
// is set, trips/extends that pool's cooldown. A nil res is ignored.
func (o *BudgetOwner) Observe(spec RequestSpec, res *Result) {
	if res == nil {
		return
	}
	now := o.clock()

	o.mu.Lock()
	defer o.mu.Unlock()

	o.recordUsage(spec.Pool, res.Weights, now)
	if res.ShouldCooldown {
		o.tripCooldown(spec.Pool, res, now)
	}
}

// recordUsage writes the pool's observed usage from the response headers, using
// only the header that belongs to the declared pool. It stores observed usage
// conservatively and never derives or hardcodes an absolute ceiling.
func (o *BudgetOwner) recordUsage(pool WeightPool, w WeightHeaders, now time.Time) {
	var (
		source   string
		interval string
		used     int
		ok       bool
	)
	switch pool {
	case PoolSpotIP, PoolFuturesIP:
		interval, used, ok = primaryInterval(w.UsedWeight)
		if ok {
			source = "X-MBX-USED-WEIGHT-" + interval
		}
	case PoolOrderCount:
		interval, used, ok = primaryInterval(w.OrderCount)
		if ok {
			source = "X-MBX-ORDER-COUNT-" + interval
		}
	case PoolSAPIIP:
		if w.SAPIUsedIPPresent {
			interval, used, ok, source = "1M", w.SAPIUsedIPWeight1M, true, "X-SAPI-USED-IP-WEIGHT-1M"
		}
	case PoolSAPIUID:
		if w.SAPIUsedUIDPresent {
			interval, used, ok, source = "1M", w.SAPIUsedUIDWeight1M, true, "X-SAPI-USED-UID-WEIGHT-1M"
		}
	}
	if !ok {
		return
	}
	o.usage[pool] = PoolUsage{
		Pool:         pool,
		HeaderSource: source,
		Interval:     interval,
		Used:         used,
		ObservedAt:   now,
		UpdatedAt:    now,
	}
}

// tripCooldown sets or extends the cooldown for pool. The effective duration is
// Result.CooldownDuration (Retry-After floored at 60s, or the 60s fallback when
// Retry-After is absent). An already-active cooldown is never shortened
// (fail-closed): the later of the existing and new expiry wins.
func (o *BudgetOwner) tripCooldown(pool WeightPool, res *Result, now time.Time) {
	end := now.Add(res.CooldownDuration())

	cd := o.cooldown[pool]
	if cd.ActiveAt(now) {
		if cd.EndsAt.After(end) {
			end = cd.EndsAt
		}
	} else {
		cd.StartedAt = now
	}
	cd.Pool = pool
	cd.EndsAt = end
	cd.Reason = res.CooldownReason
	cd.Class = res.Class
	cd.StatusCode = res.StatusCode
	cd.BinanceCode = res.BinanceCode
	cd.RetryAfter = res.RetryAfter
	cd.RetryAfterPresent = res.RetryAfterPresent
	cd.ObservedAt = now
	o.cooldown[pool] = cd

	o.lastSignal = LimitSignal{
		Present:     true,
		Pool:        pool,
		Class:       res.Class,
		Reason:      res.CooldownReason,
		StatusCode:  res.StatusCode,
		BinanceCode: res.BinanceCode,
		ObservedAt:  now,
	}
}

// InCooldown reports whether pool is in cooldown at the owner's current clock time.
func (o *BudgetOwner) InCooldown(pool WeightPool) bool {
	now := o.clock()
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.cooldown[pool].ActiveAt(now)
}

// Snapshot is an immutable, read-only view of the owner's state at a point in
// time. Its maps are fresh copies of value types, so a caller can read or even
// mutate the returned maps without affecting the owner.
type Snapshot struct {
	// At is the clock time the snapshot was taken (used by the active checks).
	At time.Time
	// Usage is the per-pool usage state.
	Usage map[WeightPool]PoolUsage
	// Cooldown is the per-pool cooldown state.
	Cooldown map[WeightPool]PoolCooldown
	// LastSignal is the most recent limiting signal across all pools.
	LastSignal LimitSignal
}

// Snapshot returns a deep copy of the current state. Because PoolUsage and
// PoolCooldown are pure value types, copying the maps fully isolates the caller
// from the owner's internal state.
func (o *BudgetOwner) Snapshot() Snapshot {
	now := o.clock()
	o.mu.Lock()
	defer o.mu.Unlock()

	usage := make(map[WeightPool]PoolUsage, len(o.usage))
	for k, v := range o.usage {
		usage[k] = v
	}
	cooldown := make(map[WeightPool]PoolCooldown, len(o.cooldown))
	for k, v := range o.cooldown {
		cooldown[k] = v
	}
	return Snapshot{
		At:         now,
		Usage:      usage,
		Cooldown:   cooldown,
		LastSignal: o.lastSignal,
	}
}

// InCooldown reports whether pool is in cooldown at the snapshot's time.
func (s Snapshot) InCooldown(pool WeightPool) bool {
	cd, ok := s.Cooldown[pool]
	return ok && cd.ActiveAt(s.At)
}

// CooldownEndsAt returns the cooldown expiry for pool and whether a cooldown has
// ever been recorded for it.
func (s Snapshot) CooldownEndsAt(pool WeightPool) (time.Time, bool) {
	cd, ok := s.Cooldown[pool]
	if !ok || cd.EndsAt.IsZero() {
		return time.Time{}, false
	}
	return cd.EndsAt, true
}

// primaryInterval picks the representative window from an interval→value map:
// the "1M" minute window when present (the operationally relevant budget
// window), otherwise the highest observed value with a deterministic tie-break
// on the sorted interval key. Returns ok=false for an empty/nil map.
func primaryInterval(m map[string]int) (interval string, used int, ok bool) {
	if len(m) == 0 {
		return "", 0, false
	}
	if v, present := m["1M"]; present {
		return "1M", v, true
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	bestK, bestV := keys[0], m[keys[0]]
	for _, k := range keys[1:] {
		if m[k] > bestV {
			bestK, bestV = k, m[k]
		}
	}
	return bestK, bestV, true
}
