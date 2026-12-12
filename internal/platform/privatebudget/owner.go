package privatebudget

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrClosed          = errors.New("private request budget closed")
	ErrQueueFull       = errors.New("private request budget queue full")
	ErrCostTooLarge    = errors.New("private request budget cost exceeds capacity")
	ErrDuplicate       = errors.New("private request budget duplicate command reservation")
	ErrReservationMiss = errors.New("private request budget call is outside the reserved command bundle")
)

type Class uint8

const (
	ClassNormal Class = iota
	ClassBackground
	ClassPriority
)

type contextKey uint8

const (
	classKey contextKey = iota
	commandKey
)

func WithClass(ctx context.Context, class Class) context.Context {
	return context.WithValue(ctx, classKey, class)
}

func ClassFromContext(ctx context.Context) Class {
	class, _ := ctx.Value(classKey).(Class)
	return class
}

func WithCommand(ctx context.Context, commandID string) context.Context {
	return context.WithValue(ctx, commandKey, commandID)
}

func CommandFromContext(ctx context.Context) string {
	commandID, _ := ctx.Value(commandKey).(string)
	return commandID
}

type Clock interface {
	Now() time.Time
	Wait(context.Context, time.Duration) error
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }
func (realClock) Wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type Pool struct {
	Capacity int
	Window   time.Duration
}

// BundleClaim is one physical-call axis secured before command preflight.
// Endpoint="" reserves aggregate-only capacity for compatibility with callers
// that have no endpoint sub-pool. Production command bundles name every
// endpoint so endpoint capacity cannot first block after one paired leg has
// already submitted. Cost is protected headroom in each official window for
// the reservation's lifetime; consumed headroom renews only after its physical
// request ages out of that same window.
type BundleClaim struct {
	Endpoint string
	Cost     int
}

type Config struct {
	Aggregate         Pool
	Endpoints         map[string]Pool
	DefaultEndpoint   Pool
	BackgroundReserve int
	QueueSize         int
	Clock             Clock
	CooldownRemaining func() (time.Duration, string)
}

type event struct {
	at            time.Time
	cost          int
	reservationID string
	claimEndpoint string
}

type window struct {
	capacity int
	span     time.Duration
	events   []event
	used     int
	holds    int
}

func (w *window) prune(now time.Time) []event {
	cutoff := now.Add(-w.span)
	index := 0
	for index < len(w.events) && !w.events[index].at.After(cutoff) {
		w.used -= w.events[index].cost
		index++
	}
	var expired []event
	if index > 0 {
		expired = append(expired, w.events[:index]...)
		w.events = append(w.events[:0], w.events[index:]...)
	}
	return expired
}

func (w *window) waitFor(now time.Time, cost, capacity int) time.Duration {
	if w.used+w.holds+cost <= capacity {
		return 0
	}
	freed := 0
	for _, item := range w.events {
		freed += item.cost
		if w.used-freed+w.holds+cost <= capacity {
			return item.at.Add(w.span).Sub(now)
		}
	}
	return w.span
}

func (w *window) reserve(now time.Time, cost int) {
	w.reserveFor(now, cost, "", "")
}

func (w *window) reserveFor(now time.Time, cost int, reservationID, claimEndpoint string) {
	w.events = append(w.events, event{
		at: now, cost: cost, reservationID: reservationID, claimEndpoint: claimEndpoint,
	})
	w.used += cost
}

func (w *window) waitForReservation(
	now time.Time,
	reservationID string,
	claimEndpoint *string,
	available int,
	cost int,
) time.Duration {
	freed := available
	for _, item := range w.events {
		if item.reservationID != reservationID {
			continue
		}
		if claimEndpoint != nil && item.claimEndpoint != *claimEndpoint {
			continue
		}
		freed += item.cost
		if freed >= cost {
			return item.at.Add(w.span).Sub(now)
		}
	}
	return 0
}

type requestKind uint8

const (
	requestAdmit requestKind = iota
	requestReserve
	requestRelease
	requestUpdateCapacity
)

type request struct {
	ctx       context.Context
	kind      requestKind
	endpoint  string
	cost      int
	class     Class
	commandID string
	bundle    []BundleClaim
	capacity  int
	result    chan error
}

type reservation struct {
	remaining      int
	totalLimit     int
	generic        int
	genericLimit   int
	endpoints      map[string]int
	endpointLimits map[string]int
}

// Owner is the sole proactive scheduler for one typed credential scope. Its
// bounded input queue and single state actor provide deterministic reservation
// ownership; blocked background work is skipped when a later command can use
// protected headroom, while FIFO order is retained among admissible requests.
type Owner struct {
	ctx          context.Context
	cancel       context.CancelFunc
	clock        Clock
	cooldown     func() (time.Duration, string)
	requests     chan request
	wakeCanceled chan struct{}
	done         chan struct{}
	startOnce    sync.Once
	closeOnce    sync.Once

	aggregate         *window
	endpoints         map[string]*window
	defaultEndpoint   Pool
	backgroundReserve int
	reservations      map[string]*reservation
}

func NewOwner(cfg Config) (*Owner, error) {
	if cfg.Aggregate.Capacity <= 0 || cfg.Aggregate.Window <= 0 {
		return nil, errors.New("private request budget requires a positive aggregate pool")
	}
	if cfg.BackgroundReserve < 0 || cfg.BackgroundReserve >= cfg.Aggregate.Capacity {
		return nil, errors.New("private request budget has an invalid background reserve")
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 128
	}
	if cfg.Clock == nil {
		cfg.Clock = realClock{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	owner := &Owner{
		ctx: ctx, cancel: cancel, clock: cfg.Clock, cooldown: cfg.CooldownRemaining,
		requests:          make(chan request, cfg.QueueSize),
		wakeCanceled:      make(chan struct{}, 1),
		done:              make(chan struct{}),
		aggregate:         &window{capacity: cfg.Aggregate.Capacity, span: cfg.Aggregate.Window},
		endpoints:         make(map[string]*window, len(cfg.Endpoints)),
		defaultEndpoint:   cfg.DefaultEndpoint,
		backgroundReserve: cfg.BackgroundReserve,
		reservations:      make(map[string]*reservation),
	}
	for endpoint, pool := range cfg.Endpoints {
		if pool.Capacity <= 0 || pool.Window <= 0 {
			cancel()
			return nil, errors.New("private request budget endpoint pool must be positive")
		}
		owner.endpoints[endpoint] = &window{capacity: pool.Capacity, span: pool.Window}
	}
	if (cfg.DefaultEndpoint.Capacity == 0) != (cfg.DefaultEndpoint.Window == 0) ||
		cfg.DefaultEndpoint.Capacity < 0 || cfg.DefaultEndpoint.Window < 0 {
		cancel()
		return nil, errors.New("private request budget default endpoint pool must be positive or omitted")
	}
	return owner, nil
}

func (o *Owner) pruneAggregate(now time.Time) {
	for _, item := range o.aggregate.prune(now) {
		if item.reservationID == "" {
			continue
		}
		reserved := o.reservations[item.reservationID]
		if reserved == nil {
			continue
		}
		refill := item.cost
		if maximum := reserved.totalLimit - reserved.remaining; refill > maximum {
			refill = maximum
		}
		if refill > 0 {
			reserved.remaining += refill
			o.aggregate.holds += refill
		}
		if item.claimEndpoint == "" {
			genericRefill := item.cost
			if maximum := reserved.genericLimit - reserved.generic; genericRefill > maximum {
				genericRefill = maximum
			}
			if genericRefill > 0 {
				reserved.generic += genericRefill
			}
		}
	}
}

func (o *Owner) pruneEndpoint(name string, endpoint *window, now time.Time) {
	if endpoint == nil {
		return
	}
	for _, item := range endpoint.prune(now) {
		if item.reservationID == "" {
			continue
		}
		reserved := o.reservations[item.reservationID]
		if reserved == nil {
			continue
		}
		refill := item.cost
		if maximum := reserved.endpointLimits[name] - reserved.endpoints[name]; refill > maximum {
			refill = maximum
		}
		if refill > 0 {
			reserved.endpoints[name] += refill
			endpoint.holds += refill
		}
	}
}

func (o *Owner) Admit(ctx context.Context, endpoint string, cost int) error {
	if o == nil {
		return nil
	}
	return o.enqueue(request{
		ctx: ctx, kind: requestAdmit, endpoint: endpoint, cost: normalizeCost(cost),
		class: ClassFromContext(ctx), commandID: CommandFromContext(ctx),
		result: make(chan error, 1),
	})
}

func (o *Owner) Reserve(ctx context.Context, commandID string, cost int) (func(), error) {
	return o.ReserveBundle(ctx, commandID, []BundleClaim{{Cost: cost}})
}

// SetAggregateCapacity applies a live venue-published capacity while
// preserving physical history. A shrink below used+held capacity invalidates
// unused command holds so later calls fail closed under the new contract.
func (o *Owner) SetAggregateCapacity(ctx context.Context, capacity int) error {
	if o == nil || capacity <= 0 {
		return nil
	}
	return o.enqueue(request{
		ctx: ctx, kind: requestUpdateCapacity, capacity: capacity,
		class: ClassPriority, result: make(chan error, 1),
	})
}

// ReserveBundle atomically secures aggregate and endpoint headroom for a
// command. An Admit converts a hold into a physical rate-window event; when
// that event ages out, the same live reservation regains the hold. Release
// stops renewal and returns every currently unused hold.
func (o *Owner) ReserveBundle(ctx context.Context, commandID string, claims []BundleClaim) (func(), error) {
	if o == nil {
		return func() {}, nil
	}
	normalized := normalizeBundle(claims)
	if len(normalized) == 0 {
		return func() {}, nil
	}
	req := request{
		ctx: ctx, kind: requestReserve, commandID: commandID,
		bundle: normalized, class: ClassPriority, result: make(chan error, 1),
	}
	if err := o.enqueue(req); err != nil {
		return nil, err
	}
	release := sync.OnceFunc(func() {
		_ = o.enqueue(request{
			ctx: context.Background(), kind: requestRelease, commandID: commandID,
			class: ClassPriority, result: make(chan error, 1),
		})
	})
	// A cancellation can arrive while the actor is applying the reservation.
	// Return the capacity before reporting cancellation to the caller.
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func normalizeBundle(claims []BundleClaim) []BundleClaim {
	combined := make(map[string]int, len(claims))
	for _, claim := range claims {
		if claim.Cost > 0 {
			combined[claim.Endpoint] += claim.Cost
		}
	}
	endpoints := make([]string, 0, len(combined))
	for endpoint := range combined {
		endpoints = append(endpoints, endpoint)
	}
	sort.Strings(endpoints)
	out := make([]BundleClaim, 0, len(endpoints))
	for _, endpoint := range endpoints {
		out = append(out, BundleClaim{Endpoint: endpoint, Cost: combined[endpoint]})
	}
	return out
}

func normalizeCost(cost int) int {
	if cost <= 0 {
		return 1
	}
	return cost
}

func (o *Owner) enqueue(req request) error {
	o.startOnce.Do(func() { go o.run() })
	if req.kind == requestRelease {
		select {
		case <-o.ctx.Done():
			return ErrClosed
		case <-req.ctx.Done():
			return req.ctx.Err()
		case o.requests <- req:
		}
	} else {
		select {
		case <-o.ctx.Done():
			return ErrClosed
		case <-req.ctx.Done():
			return req.ctx.Err()
		case o.requests <- req:
		default:
			return ErrQueueFull
		}
	}
	select {
	case <-o.ctx.Done():
		return ErrClosed
	case <-req.ctx.Done():
		if req.kind != requestReserve {
			return req.ctx.Err()
		}
		// The actor owns this request now. Wake it if waiting for capacity,
		// then settle the result so ReserveBundle cannot lose a live hold.
		select {
		case o.wakeCanceled <- struct{}{}:
		default:
		}
		select {
		case <-o.ctx.Done():
			return ErrClosed
		case err := <-req.result:
			return err
		}
	case err := <-req.result:
		return err
	}
}

func (o *Owner) Close() {
	if o == nil {
		return
	}
	o.closeOnce.Do(func() {
		o.cancel()
		o.startOnce.Do(func() { close(o.done) })
		<-o.done
	})
}

func (o *Owner) run() {
	defer close(o.done)
	var pending []request
	for {
		o.rejectCanceled(&pending)
		if index := o.firstAdmissible(pending); index >= 0 {
			req := pending[index]
			pending = append(pending[:index], pending[index+1:]...)
			req.result <- o.apply(req)
			continue
		}

		if len(pending) == 0 {
			select {
			case <-o.ctx.Done():
				o.rejectPending(pending)
				o.rejectQueued()
				return
			case req := <-o.requests:
				pending = append(pending, req)
			}
			continue
		}

		delay := o.minimumWait(pending)
		if delay <= 0 {
			delay = time.Millisecond
		}
		waitCtx, cancel := context.WithCancel(o.ctx)
		waitDone := make(chan error, 1)
		go func() { waitDone <- o.clock.Wait(waitCtx, delay) }()
		select {
		case <-o.ctx.Done():
			cancel()
			o.rejectPending(pending)
			o.rejectQueued()
			return
		case req := <-o.requests:
			cancel()
			pending = append(pending, req)
		case <-o.wakeCanceled:
			cancel()
		case <-waitDone:
			cancel()
		}
	}
}

func (o *Owner) rejectCanceled(pending *[]request) {
	kept := (*pending)[:0]
	for _, req := range *pending {
		if err := req.ctx.Err(); err != nil {
			req.result <- err
			continue
		}
		kept = append(kept, req)
	}
	*pending = kept
}

func (o *Owner) firstAdmissible(pending []request) int {
	for index, req := range pending {
		if req.kind == requestRelease || req.kind == requestUpdateCapacity || o.waitFor(req) <= 0 {
			return index
		}
	}
	return -1
}

func (o *Owner) minimumWait(pending []request) time.Duration {
	var minimum time.Duration
	for _, req := range pending {
		wait := o.waitFor(req)
		if wait <= 0 {
			return 0
		}
		if minimum == 0 || wait < minimum {
			minimum = wait
		}
	}
	return minimum
}

func (o *Owner) waitFor(req request) time.Duration {
	if req.kind == requestRelease || req.kind == requestUpdateCapacity {
		return 0
	}
	if o.cooldown != nil {
		if remaining, _ := o.cooldown(); remaining > 0 {
			return remaining
		}
	}
	if req.cost > o.requestCapacity(req) {
		return 0
	}
	now := o.clock.Now().UTC()
	o.pruneAggregate(now)

	if req.kind == requestReserve {
		total := 0
		var wait time.Duration
		for _, claim := range req.bundle {
			total += claim.Cost
			if claim.Endpoint == "" {
				continue
			}
			if endpoint := o.endpointWindow(claim.Endpoint); endpoint != nil {
				o.pruneEndpoint(claim.Endpoint, endpoint, now)
				if claim.Cost > endpoint.capacity {
					return 0
				}
				if endpointWait := endpoint.waitFor(now, claim.Cost, endpoint.capacity); endpointWait > wait {
					wait = endpointWait
				}
			}
		}
		if total > o.aggregate.capacity {
			return 0
		}
		if aggregateWait := o.aggregate.waitFor(now, total, o.aggregate.capacity); aggregateWait > wait {
			wait = aggregateWait
		}
		return wait
	}

	commandReservation := o.reservations[req.commandID]
	if req.kind == requestAdmit && req.commandID != "" && commandReservation == nil {
		return 0
	}
	exactAllowed := commandReservation != nil && commandReservation.endpointLimits[req.endpoint] > 0
	genericAllowed := commandReservation != nil && commandReservation.genericLimit > 0
	exactReserved := exactAllowed && commandReservation.endpoints[req.endpoint] >= req.cost
	genericReserved := genericAllowed && commandReservation.generic >= req.cost
	usesReservation := req.kind == requestAdmit && (exactReserved || genericReserved)
	var wait time.Duration
	if commandReservation != nil && (exactAllowed || genericAllowed) && !usesReservation {
		if commandReservation.remaining < req.cost {
			wait = o.aggregate.waitForReservation(
				now, req.commandID, nil, commandReservation.remaining, req.cost,
			)
		}
		if exactAllowed {
			endpoint := o.endpointWindow(req.endpoint)
			if endpoint == nil {
				// An exact claim on an aggregate-only owner is intentionally
				// one-shot (for example Binance ORDERS). There is no distinct
				// endpoint window from which it could lawfully renew.
				return 0
			}
			o.pruneEndpoint(req.endpoint, endpoint, now)
			if commandReservation.endpoints[req.endpoint] < req.cost {
				claimEndpoint := req.endpoint
				if endpointWait := endpoint.waitForReservation(
					now, req.commandID, &claimEndpoint,
					commandReservation.endpoints[req.endpoint], req.cost,
				); endpointWait > wait {
					wait = endpointWait
				}
			}
		} else if genericAllowed && commandReservation.generic < req.cost {
			genericClaim := ""
			if genericWait := o.aggregate.waitForReservation(
				now, req.commandID, &genericClaim, commandReservation.generic, req.cost,
			); genericWait > wait {
				wait = genericWait
			}
		}
		return wait
	}
	if !usesReservation {
		capacity := o.requestCapacity(req)
		wait = o.aggregate.waitFor(now, req.cost, capacity)
	}
	if endpoint := o.endpointWindow(req.endpoint); req.kind == requestAdmit && endpoint != nil {
		o.pruneEndpoint(req.endpoint, endpoint, now)
		if !exactReserved {
			if endpointWait := endpoint.waitFor(now, req.cost, endpoint.capacity); endpointWait > wait {
				wait = endpointWait
			}
		}
	}
	if commandReservation != nil && !usesReservation {
		// A command that has begun physical work may never fall back to
		// unreserved capacity. apply returns the typed miss immediately.
		return 0
	}
	return wait
}

func (o *Owner) releaseReservation(commandID string) {
	reserved := o.reservations[commandID]
	if reserved == nil {
		return
	}
	if reserved.remaining > 0 {
		o.aggregate.holds -= reserved.remaining
	}
	for endpointName, remaining := range reserved.endpoints {
		if remaining <= 0 {
			continue
		}
		if endpoint := o.endpointWindow(endpointName); endpoint != nil {
			endpoint.holds -= remaining
		}
	}
	delete(o.reservations, commandID)
}

func (o *Owner) apply(req request) error {
	switch req.kind {
	case requestRelease:
		o.releaseReservation(req.commandID)
		return nil
	case requestUpdateCapacity:
		now := o.clock.Now().UTC()
		o.pruneAggregate(now)
		if o.aggregate.used+o.aggregate.holds > req.capacity {
			keys := make([]string, 0, len(o.reservations))
			for commandID := range o.reservations {
				keys = append(keys, commandID)
			}
			for _, commandID := range keys {
				o.releaseReservation(commandID)
			}
		}
		o.aggregate.capacity = req.capacity
		return nil
	case requestReserve:
		if req.commandID == "" {
			return errors.New("private request budget requires a command id")
		}
		if _, exists := o.reservations[req.commandID]; exists {
			return ErrDuplicate
		}
		total := 0
		reserved := &reservation{
			endpoints:      make(map[string]int),
			endpointLimits: make(map[string]int),
		}
		for _, claim := range req.bundle {
			total += claim.Cost
			if claim.Endpoint == "" {
				reserved.generic += claim.Cost
				reserved.genericLimit += claim.Cost
				continue
			}
			if endpoint := o.endpointWindow(claim.Endpoint); endpoint != nil {
				if claim.Cost > endpoint.capacity {
					return ErrCostTooLarge
				}
			}
			reserved.endpoints[claim.Endpoint] += claim.Cost
			reserved.endpointLimits[claim.Endpoint] += claim.Cost
		}
		if total > o.aggregate.capacity {
			return ErrCostTooLarge
		}
		reserved.remaining = total
		reserved.totalLimit = total
		o.aggregate.holds += total
		for endpointName, cost := range reserved.endpoints {
			if endpoint := o.endpointWindow(endpointName); endpoint != nil {
				endpoint.holds += cost
			}
		}
		o.reservations[req.commandID] = reserved
		return nil
	case requestAdmit:
		if req.cost > o.requestCapacity(req) {
			return ErrCostTooLarge
		}
		now := o.clock.Now().UTC()
		reserved := o.reservations[req.commandID]
		if req.commandID != "" && reserved == nil {
			return ErrReservationMiss
		}
		exactReserved := reserved != nil && reserved.endpoints[req.endpoint] >= req.cost
		genericReserved := reserved != nil && reserved.generic >= req.cost
		if reserved != nil && !exactReserved && !genericReserved {
			return ErrReservationMiss
		}
		if exactReserved || genericReserved {
			reserved.remaining -= req.cost
			o.aggregate.holds -= req.cost
			claimEndpoint := ""
			if exactReserved {
				claimEndpoint = req.endpoint
			}
			reservationID := req.commandID
			if exactReserved && o.endpointWindow(req.endpoint) == nil {
				// Aggregate-only exact axes are one-shot (Binance order-count
				// reservations); do not recreate the consumed hold.
				reservationID = ""
			}
			o.aggregate.reserveFor(now, req.cost, reservationID, claimEndpoint)
			if exactReserved {
				reserved.endpoints[req.endpoint] -= req.cost
				if endpoint := o.endpointWindow(req.endpoint); endpoint != nil {
					endpoint.holds -= req.cost
					endpoint.reserveFor(now, req.cost, req.commandID, req.endpoint)
				}
			} else {
				reserved.generic -= req.cost
				if endpoint := o.endpointWindow(req.endpoint); endpoint != nil {
					endpoint.reserve(now, req.cost)
				}
			}
			return nil
		}
		o.aggregate.reserve(now, req.cost)
		if endpoint := o.endpointWindow(req.endpoint); endpoint != nil {
			endpoint.reserve(now, req.cost)
		}
		return nil
	default:
		return errors.New("private request budget request kind is invalid")
	}
}

func (o *Owner) requestCapacity(req request) int {
	capacity := o.aggregate.capacity
	if req.kind == requestAdmit && req.class == ClassBackground {
		capacity -= o.backgroundReserve
	}
	return capacity
}

func (o *Owner) endpointWindow(endpoint string) *window {
	if endpoint == "" {
		return nil
	}
	if existing := o.endpoints[endpoint]; existing != nil {
		return existing
	}
	if o.defaultEndpoint.Capacity <= 0 {
		return nil
	}
	created := &window{capacity: o.defaultEndpoint.Capacity, span: o.defaultEndpoint.Window}
	o.endpoints[endpoint] = created
	return created
}

func (o *Owner) rejectPending(pending []request) {
	for _, req := range pending {
		req.result <- ErrClosed
	}
}

func (o *Owner) rejectQueued() {
	for {
		select {
		case req := <-o.requests:
			req.result <- ErrClosed
		default:
			return
		}
	}
}
