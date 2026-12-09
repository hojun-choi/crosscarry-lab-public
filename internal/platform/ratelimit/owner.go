package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrDuplicateReservation = errors.New("rate limit owner duplicate reservation")
	ErrReservationMiss      = errors.New("rate limit owner call is outside the reserved bundle")
)

// This file extends the package (the simple RateLimiter pacer stays for
// remaining callers) with the shared venue budget model:
// per official rate window "pools", a shared response-driven cooldown, and an
// Owner that admits a request only when BOTH the endpoint pool and the
// venue-wide aggregate pool have room — reserving both ATOMICALLY so an
// aggregate block never leaks endpoint capacity. The generic package never
// classifies venue error codes: the venue adapters do that and call Trip /
// SetAggregateCapacity / SetEndpointCapacity.

// window is one official rate window (a sliding count of cost over span).
// Capacity is dynamic (live REQUEST_WEIGHT / documented limit) with
// preserve-last-good: a non-positive update is ignored; a shrink below current
// usage simply blocks new admission until the window drains (history intact).
type window struct {
	capacity int
	span     time.Duration
	events   []winEvent
	used     int
	holds    int
}

type winEvent struct {
	at            time.Time
	cost          int
	reservationID string
}

func (w *window) prune(now time.Time) []winEvent {
	cutoff := now.Add(-w.span)
	i := 0
	for i < len(w.events) && !w.events[i].at.After(cutoff) {
		w.used -= w.events[i].cost
		i++
	}
	var expired []winEvent
	if i > 0 {
		expired = append(expired, w.events[:i]...)
		w.events = append(w.events[:0], w.events[i:]...)
	}
	return expired
}

func (w *window) canReserve(cost int) bool { return w.used+w.holds+cost <= w.capacity }

func (w *window) reserve(now time.Time, cost int) {
	w.reserveFor(now, cost, "")
}

func (w *window) reserveFor(now time.Time, cost int, reservationID string) {
	w.events = append(w.events, winEvent{at: now, cost: cost, reservationID: reservationID})
	w.used += cost
}

func (w *window) waitForReservation(now time.Time, reservationID string, available, cost int) time.Duration {
	freed := available
	for _, event := range w.events {
		if event.reservationID != reservationID {
			continue
		}
		freed += event.cost
		if freed >= cost {
			return event.at.Add(w.span).Sub(now)
		}
	}
	return 0
}

// waitFor returns how long until this window has room for cost (0 = has room
// now, or would never fit — the caller floors that to a small retry).
func (w *window) waitFor(now time.Time, cost int) time.Duration {
	if w.canReserve(cost) {
		return 0
	}
	// Draining events front-to-back frees capacity in arrival order.
	freed := 0
	for _, e := range w.events {
		freed += e.cost
		if w.used-freed+w.holds+cost <= w.capacity {
			return e.at.Add(w.span).Sub(now)
		}
	}
	return w.span // cost exceeds capacity outright: retry after a full window
}

// Cooldown is an extend-only response-driven deadline shared between a venue's
// REST collectors and its WS lanes (a 429/403/venue-code trips it; a refused
// caller returns before any I/O). Concurrency-safe.
type Cooldown struct {
	mu     sync.Mutex
	until  time.Time
	reason string
	now    func() time.Time
}

// NewCooldown builds a cooldown with an injectable clock (nil = time.Now).
func NewCooldown(now func() time.Time) *Cooldown {
	if now == nil {
		now = time.Now
	}
	return &Cooldown{now: now}
}

// Trip extends the cooldown to at least until (extend-only) with provenance.
func (c *Cooldown) Trip(until time.Time, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if until.After(c.until) {
		c.until = until
		c.reason = reason
	}
}

// Until returns the current deadline (zero when clear/expired-in-effect).
func (c *Cooldown) Until() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.until
}

// Remaining returns the wait left (<=0 when clear) and the reason.
func (c *Cooldown) Remaining() (time.Duration, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.until.Sub(c.now()), c.reason
}

// TripClassified trips the cooldown (same extend-only semantics as Trip) and
// returns the typed CooldownError classification in one step, so a
// venue client trips the SHARED cooldown and returns a typed error from the
// SAME call site that classified the triggering response — never a later
// refused call. sentinel is the venue package's existing exported
// ErrVenueCooldown value so errors.Is(err, sentinel) keeps working through
// CooldownError.Unwrap for callers that only check the sentinel; cause is the
// original triggering response error (diagnostic only, may be nil).
func (c *Cooldown) TripClassified(venue string, until time.Time, reason string, sentinel, cause error) *CooldownError {
	c.Trip(until, reason)
	return &CooldownError{Venue: venue, Until: until, Reason: reason, Err: sentinel, Cause: cause}
}

// DefaultCooldownFallback is the generic cooldown wait applied when a venue
// rate-limit response carries no official retry-after/reset signal. A
// venue-specific official signal (e.g. Bybit's X-Bapi-Limit-Reset-Timestamp
// header, or the >=10-minute 403 floor) always takes precedence over this
// fallback when available.
const DefaultCooldownFallback = 10 * time.Second

// CooldownError is the ONE exported typed classification for a venue
// rate-limit response, discoverable via errors.As. A venue client
// constructs one the INSTANT it classifies a triggering response
// (403/429/retCode/errCode) and trips the shared Cooldown it wraps in the
// SAME call — never a later refused call. Unwrap exposes both Err (the
// venue's own unexported ErrVenueCooldown sentinel, for errors.Is
// backward-compat) and Cause (the original triggering response error,
// diagnostic only) via Go's multi-error Unwrap.
type CooldownError struct {
	// Venue is the venueCooldowns key ("bybit"/"okx"/"hyperliquid"/"binance").
	Venue string
	// Until is the computed cooldown deadline (official signal when available,
	// else DefaultCooldownFallback or a venue-specific documented floor).
	Until time.Time
	// Reason is a short human-readable classification (also the Cooldown's
	// stored reason).
	Reason string
	// Err is the venue package's exported ErrVenueCooldown sentinel, wrapped so
	// existing errors.Is(err, venue.ErrVenueCooldown) call sites keep working.
	Err error
	// Cause is the original triggering transport/response error, when known.
	Cause error
}

func (e *CooldownError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s venue cooldown until %s (%s): %s", e.Venue, e.Until.Format(time.RFC3339), e.Reason, e.Cause.Error())
	}
	return fmt.Sprintf("%s venue cooldown until %s: %s", e.Venue, e.Until.Format(time.RFC3339), e.Reason)
}

// Unwrap exposes both the venue sentinel and the original cause (Go 1.20+
// multi-error unwrap), so both errors.Is(err, venue.ErrVenueCooldown) and
// errors.As(err, &specificCauseType) succeed through a CooldownError.
func (e *CooldownError) Unwrap() []error {
	if e.Cause != nil {
		return []error{e.Err, e.Cause}
	}
	return []error{e.Err}
}

// Owner is one venue budget scope (an official host/weight pool, e.g.
// "binance-fapi"): a venue-wide aggregate pool, optional per-endpoint pools,
// and a shared cooldown. Admit reserves aggregate+endpoint atomically.
type Owner struct {
	mu           sync.Mutex
	aggregate    *window
	endpoints    map[string]*window
	cooldown     *Cooldown
	now          func() time.Time
	reservations map[string]*sharedReservation
}

type sharedReservation struct {
	capacity  int
	available int
}

// OwnerConfig configures an Owner.
type OwnerConfig struct {
	// AggregateCapacity / AggregateWindow define the venue-wide pool.
	AggregateCapacity int
	AggregateWindow   time.Duration
	// Endpoints define per-endpoint sub-pools (key = endpoint id).
	Endpoints map[string]EndpointConfig
	// Now injects the clock (nil = time.Now); the SAME clock backs the shared
	// cooldown.
	Now func() time.Time
	// Cooldown, when set, is the SHARED venue cooldown (e.g. from a
	// VenueCooldowns so the WS manager and every REST owner of the venue cool
	// together on an IP-wide 418/403). nil = the Owner creates its own.
	Cooldown *Cooldown
}

// EndpointConfig is one endpoint sub-pool.
type EndpointConfig struct {
	Capacity int
	Window   time.Duration
}

// NewOwner builds a venue budget owner. The returned Owner shares its Cooldown
// (accessible via SharedCooldown) so the WS manager and REST collectors cool
// the venue together.
func NewOwner(cfg OwnerConfig) *Owner {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	cd := cfg.Cooldown
	if cd == nil {
		cd = NewCooldown(now)
	}
	o := &Owner{
		aggregate:    &window{capacity: cfg.AggregateCapacity, span: cfg.AggregateWindow},
		endpoints:    make(map[string]*window, len(cfg.Endpoints)),
		cooldown:     cd,
		now:          now,
		reservations: make(map[string]*sharedReservation),
	}
	for id, ep := range cfg.Endpoints {
		o.endpoints[id] = &window{capacity: ep.Capacity, span: ep.Window}
	}
	return o
}

func (o *Owner) pruneAggregate(now time.Time) {
	for _, event := range o.aggregate.prune(now) {
		if event.reservationID == "" {
			continue
		}
		reservation := o.reservations[event.reservationID]
		if reservation == nil {
			continue
		}
		refill := event.cost
		if maximum := reservation.capacity - reservation.available; refill > maximum {
			refill = maximum
		}
		if refill > 0 {
			reservation.available += refill
			o.aggregate.holds += refill
		}
	}
}

// SharedCooldown returns the venue cooldown to share with the WS manager.
func (o *Owner) SharedCooldown() *Cooldown { return o.cooldown }

// Admit blocks until BOTH the endpoint pool and the aggregate pool admit cost
// AND the shared cooldown is clear, then reserves both atomically. It returns
// ctx.Err() if the context ends first. An unknown endpoint uses the aggregate
// pool only.
func (o *Owner) Admit(ctx context.Context, endpoint string, cost int) error {
	if cost <= 0 {
		cost = 1
	}
	for {
		o.mu.Lock()
		now := o.now()
		if cd := o.cooldown.Until().Sub(now); cd > 0 {
			o.mu.Unlock()
			if err := sleepCtx(ctx, cd); err != nil {
				return err
			}
			continue
		}
		ep := o.endpoints[endpoint]
		o.pruneAggregate(now)
		if ep != nil {
			_ = ep.prune(now)
		}
		aggOK := o.aggregate.canReserve(cost)
		epOK := ep == nil || ep.canReserve(cost)
		if aggOK && epOK {
			o.aggregate.reserve(now, cost)
			if ep != nil {
				ep.reserve(now, cost)
			}
			o.mu.Unlock()
			return nil
		}
		// Wait until every blocking window has room (the max blocking wait).
		var wait time.Duration
		if !aggOK {
			wait = o.aggregate.waitFor(now, cost)
		}
		if ep != nil && !epOK {
			if w := ep.waitFor(now, cost); w > wait {
				wait = w
			}
		}
		o.mu.Unlock()
		if wait <= 0 {
			wait = time.Millisecond
		}
		if err := sleepCtx(ctx, wait); err != nil {
			return err
		}
	}
}

// Reserve holds aggregate capacity for one command on the exact shared
// /IP-weight owner. Ordinary Admit calls see the hold and cannot
// consume it. A physical call converts the hold into a window event; when
// that event ages out, the same live reservation regains the protected
// headroom until its exact-once release boundary.
func (o *Owner) Reserve(ctx context.Context, reservationID string, cost int) (func(), error) {
	if cost <= 0 {
		return func() {}, nil
	}
	if reservationID == "" {
		return nil, ErrReservationMiss
	}
	for {
		o.mu.Lock()
		now := o.now()
		if _, exists := o.reservations[reservationID]; exists {
			o.mu.Unlock()
			return nil, ErrDuplicateReservation
		}
		if cd := o.cooldown.Until().Sub(now); cd > 0 {
			o.mu.Unlock()
			if err := sleepCtx(ctx, cd); err != nil {
				return nil, err
			}
			continue
		}
		o.pruneAggregate(now)
		if cost > o.aggregate.capacity {
			o.mu.Unlock()
			return nil, ErrReservationMiss
		}
		if o.aggregate.canReserve(cost) {
			o.aggregate.holds += cost
			o.reservations[reservationID] = &sharedReservation{capacity: cost, available: cost}
			o.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					o.mu.Lock()
					if reservation, ok := o.reservations[reservationID]; ok {
						o.aggregate.holds -= reservation.available
						delete(o.reservations, reservationID)
					}
					o.mu.Unlock()
				})
			}, nil
		}
		wait := o.aggregate.waitFor(now, cost)
		o.mu.Unlock()
		if wait <= 0 {
			wait = time.Millisecond
		}
		if err := sleepCtx(ctx, wait); err != nil {
			return nil, err
		}
	}
}

// AdmitReserved converts one command hold into an actual aggregate event and
// then applies any endpoint pool. A missing/undersized hold fails immediately
// before network I/O; it never falls back to ordinary capacity.
func (o *Owner) AdmitReserved(ctx context.Context, endpoint string, cost int, reservationID string) error {
	if cost <= 0 {
		return nil
	}
	for {
		o.mu.Lock()
		now := o.now()
		if cd := o.cooldown.Until().Sub(now); cd > 0 {
			o.mu.Unlock()
			if err := sleepCtx(ctx, cd); err != nil {
				return err
			}
			continue
		}
		o.pruneAggregate(now)
		reservation, ok := o.reservations[reservationID]
		if !ok {
			o.mu.Unlock()
			return ErrReservationMiss
		}
		if reservation.available < cost {
			wait := o.aggregate.waitForReservation(now, reservationID, reservation.available, cost)
			o.mu.Unlock()
			if wait <= 0 {
				return ErrReservationMiss
			}
			if err := sleepCtx(ctx, wait); err != nil {
				return err
			}
			continue
		}
		ep := o.endpoints[endpoint]
		if ep != nil {
			_ = ep.prune(now)
			if !ep.canReserve(cost) {
				wait := ep.waitFor(now, cost)
				o.mu.Unlock()
				if wait <= 0 {
					wait = time.Millisecond
				}
				if err := sleepCtx(ctx, wait); err != nil {
					return err
				}
				continue
			}
		}
		reservation.available -= cost
		o.aggregate.holds -= cost
		o.aggregate.reserveFor(now, cost, reservationID)
		if ep != nil {
			ep.reserve(now, cost)
		}
		o.mu.Unlock()
		return nil
	}
}

// Trip trips the shared cooldown (venue adapters call this after classifying a
// 429/403/venue-specific response — the generic package never classifies).
func (o *Owner) Trip(until time.Time, reason string) { o.cooldown.Trip(until, reason) }

// SetAggregateCapacity updates the venue-wide capacity from a live limit
// (preserve-last-good: non-positive is ignored).
func (o *Owner) SetAggregateCapacity(capacity int) {
	if capacity <= 0 {
		return
	}
	o.mu.Lock()
	o.pruneAggregate(o.now())
	if o.aggregate.used+o.aggregate.holds > capacity {
		// A live downward update supersedes speculative command headroom. Keep
		// physical history, but invalidate every unused hold so a later private
		// call fails closed rather than exceeding the newly proven venue pool.
		o.aggregate.holds = 0
		o.reservations = make(map[string]*sharedReservation)
	}
	o.aggregate.capacity = capacity
	o.mu.Unlock()
}

// SetEndpointCapacity updates one endpoint pool's capacity (preserve-last-good).
func (o *Owner) SetEndpointCapacity(endpoint string, capacity int) {
	if capacity <= 0 {
		return
	}
	o.mu.Lock()
	if ep := o.endpoints[endpoint]; ep != nil {
		ep.capacity = capacity
	}
	o.mu.Unlock()
}

// VenueCooldowns holds one shared Cooldown per venue (keyed by the venue string
// the WS manager uses: "binance"/"bybit"/"okx"/"hyperliquid"). It implements the
// subscriptions manager's VenueCooldown contract (Until/Trip) so a WS rate-limit
// and a REST 429 for the same venue cool together — an IP-wide ban is venue-wide.
// Concurrency-safe.
type VenueCooldowns struct {
	mu  sync.Mutex
	now func() time.Time
	m   map[string]*Cooldown
}

// NewVenueCooldowns builds the set with an injectable clock (nil = time.Now).
func NewVenueCooldowns(now func() time.Time) *VenueCooldowns {
	if now == nil {
		now = time.Now
	}
	return &VenueCooldowns{now: now, m: make(map[string]*Cooldown)}
}

// For returns (creating on demand) the shared Cooldown for a venue, to inject
// into that venue's REST Owner(s) via OwnerConfig.Cooldown.
func (v *VenueCooldowns) For(venue string) *Cooldown {
	v.mu.Lock()
	defer v.mu.Unlock()
	c := v.m[venue]
	if c == nil {
		c = NewCooldown(v.now)
		v.m[venue] = c
	}
	return c
}

// Until implements subscriptions.VenueCooldown.
func (v *VenueCooldowns) Until(venue string) time.Time {
	v.mu.Lock()
	c := v.m[venue]
	v.mu.Unlock()
	if c == nil {
		return time.Time{}
	}
	return c.Until()
}

// Trip implements subscriptions.VenueCooldown (create-on-demand so a WS trip for
// a venue with no REST owner still holds).
func (v *VenueCooldowns) Trip(venue string, until time.Time, reason string) {
	v.For(venue).Trip(until, reason)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
