// Package openorders projects a complete REST read and incremental stream
// events into a display view. Each projection belongs to one venue account.
// The caller supplies normalized events, local timestamps and read completeness.
package openorders

import (
	"sort"
	"strings"
	"sync"

	"math/big"
)

// ---- the normalized order vocabulary ------------------------------------------

// OrderState is the NORMALIZED lifecycle axis. Each venue publishes its own
// enumeration (NEW/PARTIALLY_FILLED/FILLED/CANCELED/EXPIRED/REJECTED, Untriggered,
// live/canceled, …) and mapping it is the per-venue ADAPTER's job, because only
// the adapter knows which of its venue's codes still leave quantity on the book.
// The projection consumes exactly one question: is this order still resting?
type OrderState string

const (
	// OrderStateOpen: the order is on the book and has taken nothing.
	OrderStateOpen OrderState = "open"
	// OrderStatePartial: the order is on the book and has taken some quantity.
	// It is a separate state from open because a partially filled order is what
	// the operator most often needs to act on, not merely a fresher "open".
	OrderStatePartial OrderState = "partial"
	// OrderStateTerminal: the order is off the book for ANY reason — filled,
	// cancelled, expired, rejected. The projection deliberately does not
	// distinguish them: every one of them means "stop showing this as resting",
	// and the reason an order ended belongs to the trade history, not to a list
	// of what is currently on the book.
	OrderStateTerminal OrderState = "terminal"
)

func (s OrderState) Valid() bool {
	switch s {
	case OrderStateOpen, OrderStatePartial, OrderStateTerminal:
		return true
	}
	return false
}

// Resting reports whether this state leaves the order on the book.
func (s OrderState) Resting() bool {
	return s == OrderStateOpen || s == OrderStatePartial
}

// TriState is a venue-reported boolean that may be UNPROVEN. The zero value is
// unknown, so a partial delta that says nothing about a flag can never be read as
// having said "false" — the same discipline every decimal on this surface uses,
// where "" means unproven and never zero.
type TriState string

const (
	TriUnknown TriState = ""
	TriTrue    TriState = "true"
	TriFalse   TriState = "false"
)

// Known reports whether the venue actually proved this flag.
func (t TriState) Known() bool { return t == TriTrue || t == TriFalse }

// OrderSource names which of the two truths carried this row. It is provenance
// for the operator and for debugging a disagreement between them; the projection
// never branches on it.
type OrderSource string

const (
	OrderSourceStream   OrderSource = "stream"
	OrderSourceSnapshot OrderSource = "snapshot"
)

// OrderEvent is ONE statement about ONE order, from either truth. It is the
// venue adapters' output type and the projection's only input.
//
// Every decimal is the venue's own string, verbatim. An empty decimal means the
// statement did not carry that member — a partial-fill frame that reports only
// the running quantities is normal, and merging (not overwriting) is what keeps
// the price and side the frame omitted.
type OrderEvent struct {
	// Venue is the client-id scheme of the adapter that produced this row
	// ("binance_spot", "binance_usdm", "bybit", …).
	Venue string
	// MarketType is the venue market in this repository's vocabulary
	// ("spot" | "usdm" | "linear" | "swap"). It is part of the IDENTITY, not
	// decoration: on Bybit one wire symbol names both a spot and a linear book,
	// so a key without it would let a spot order and a futures order collide.
	MarketType string
	// Symbol is the venue wire symbol, verbatim and case-sensitive (Hyperliquid
	// coins are not upper-cased venue-side and normalizing here would stop the
	// symbol scope from matching them).
	Symbol string
	// VenueOrderID is the venue's own order id — the projection's PRIMARY
	// identity, because it is the one id every venue publishes on every frame and
	// on every read.
	VenueOrderID string
	// ClientOrderID is our submitted id where the venue echoes one. It is an
	// ALIAS carried for attribution and for the operator; it is never the key,
	// because externally placed orders have none.
	ClientOrderID string
	// Side is the canonical "buy"/"sell"; the adapter normalizes its venue's
	// dialect and leaves "" rather than guessing a direction.
	Side string
	// PositionSide is the venue's hedge-mode side where it publishes one.
	PositionSide string
	// OrderType / TimeInForce are the venue's own tokens (display evidence).
	OrderType   string
	TimeInForce string
	// Price is the resting price ("" for an order that has none, e.g. a market
	// order still working).
	Price        string
	TriggerPrice string
	// OriginalQty / FilledQty / RemainingQty are raw venue decimals in the
	// instrument's base unit. Each is proven independently: an empty one means
	// the statement does not support it and must never be read as zero.
	OriginalQty  string
	FilledQty    string
	RemainingQty string
	// RawQty/RawQtyUnit preserve a venue quantity that is not in the
	// instrument's base unit (for example quote-sized spot orders).
	RawQty     string
	RawQtyUnit string
	// CloseFraction is position-relative provenance, never a quantity. It is
	// carried separately so consumers cannot mistake OKX closeFraction=1 for one
	// contract or one base unit.
	CloseFraction string
	// FullPositionClose is three-valued because stream deltas may omit the
	// venue's Close-All flag. True is sufficient quantity provenance for a row
	// whose official contract deliberately carries no quantity.
	FullPositionClose TriState
	// EconomicGroupID/correlation provenance prevents an algo parent plus its
	// live ordinary child from being counted as two closing obligations.
	EconomicGroupID     string
	EconomicGroupParent bool
	VenueAlgoID         string
	VenueAlgoClientID   string
	LinkedOrderIDs      string
	LinkedAlgoIDs       string
	AdvanceOrderType    string
	VenueOrderSource    string
	// QuantityMetadataGeneration is required by contract-sized markets (OKX
	// SWAP) to prove the base conversion used for this row matches command truth.
	QuantityMetadataGeneration uint64
	// ReduceOnly is three-valued (see TriState): a delta that does not mention
	// the flag leaves it unknown rather than asserting "no".
	ReduceOnly TriState
	// Conditional is likewise three-valued. True means a trigger waiting for
	// activation rather than an order resting on the book.
	Conditional TriState
	// State is the normalized lifecycle answer.
	State OrderState
	// EventTimeMs is the venue's own time for this statement, epoch ms. Zero
	// means the venue stamped none.
	EventTimeMs int64
	// ReceivedAtMs is the LOCAL process time at which the authenticated stream
	// owner accepted this statement. It is the only timestamp that may be
	// compared with the local REST read boundaries. EventTimeMs remains solely a
	// venue-ordering axis; comparing the two clock domains can drop valid events
	// under ordinary exchange/client clock skew.
	ReceivedAtMs int64
	// VenueVersion is the venue's per-order revision marker, verbatim, where it
	// publishes one. It is the PREFERRED ordering axis because a venue can emit
	// two statements about one order inside the same millisecond. Decimal values
	// are compared numerically (a string compare puts "10" before "9"); an opaque
	// value orders nothing but still proves identity of a redelivery.
	VenueVersion string
	// Source names which truth produced the row (provenance only).
	Source OrderSource
}

// identified reports whether the row carries the full identity key. A statement
// the projection cannot key is not a state change, it is a broken row.
func (e OrderEvent) identified() bool {
	return strings.TrimSpace(e.MarketType) != "" &&
		strings.TrimSpace(e.Symbol) != "" &&
		strings.TrimSpace(e.VenueOrderID) != ""
}

// sufficientForNewRow reports whether this statement carries enough to STAND
// ALONE as a row about an order the projection has never seen.
//
// A delta about a KNOWN order may be as thin as the venue likes — it merges into
// what is already stored. A delta about an unknown one has nothing to merge into,
// and a row with no side and no quantity is not an order an operator can read or
// act on. Such a delta asks for a re-read instead of inventing one.
func (e OrderEvent) sufficientForNewRow() bool {
	return e.identified() &&
		strings.TrimSpace(e.Side) != "" &&
		(strings.TrimSpace(e.OriginalQty) != "" || strings.TrimSpace(e.RemainingQty) != "" ||
			strings.TrimSpace(e.RawQty) != "" || strings.TrimSpace(e.CloseFraction) != "" ||
			e.FullPositionClose == TriTrue)
}

// Each projection covers one account, so a market, symbol and venue ID
// identify an order within the projection.
type orderKey struct {
	marketType   string
	symbol       string
	venueOrderID string
}

// Scope is the typed product/symbol member covered by one snapshot.
// MarketType is deliberately part of the scope: Bybit uses the same wire
// symbol in its spot and linear books, so a symbol-only filter can admit a row
// from a product the REST snapshot did not cover.
type Scope struct {
	MarketType string
	Symbol     string
	// AllSymbols explicitly requests all symbols in the named market.
	AllSymbols bool
}

func orderKeyOf(e OrderEvent) orderKey {
	return orderKey{
		marketType:   strings.TrimSpace(e.MarketType),
		symbol:       strings.TrimSpace(e.Symbol),
		venueOrderID: strings.TrimSpace(e.VenueOrderID),
	}
}

// ---- projection state ----------------------------------------------------------

// ProjectionState is the display standing of the whole row set.
type ProjectionState string

const (
	// ProjectionBootstrapping: no read has ever completed. The rows are empty
	// because nothing is known, NOT because the book is clear.
	ProjectionBootstrapping ProjectionState = "bootstrapping"
	// ProjectionLive: a complete read was folded with every delta since, and the
	// row set is the projection's proven answer.
	ProjectionLive ProjectionState = "live"
	// ProjectionDegraded: the last rows are carried but are no longer proven —
	// a read failed, the stream broke, or a window was abandoned.
	ProjectionDegraded ProjectionState = "degraded"
	// ProjectionRecovering: degraded, and a fresh read is already in flight.
	// It is a distinct state so a screen can say "re-reading" instead of leaving
	// the operator to guess whether anything is being done about it.
	ProjectionRecovering ProjectionState = "recovering"
)

// Stable machine reasons for the projection's OWN refusals. Callers pass their
// own reason to MarkDegraded (a transport or repair code); these are the
// ones only this file can raise.
const (
	orderReasonSnapshotIncomplete = "order_read_incomplete"
	orderReasonMalformedRow       = "order_read_malformed_row"
	orderReasonWindowOverflow     = "order_window_overflowed"
	orderReasonScopeUnset         = "order_symbol_scope_unset"
	orderReasonScopeChanged       = "order_symbol_scope_changed"
	orderReasonMalformedDelta     = "order_event_malformed"
)

// maxBufferedOrderEvents bounds ONE window's delta buffer.
//
// A truncated replay would leave the view inconsistent. Overflow invalidates
// the active read and requests a fresh one.
const maxBufferedOrderEvents = 1024

// maxOrderTombstones bounds the terminal markers described at recordTombstone.
// A marker is retained until a provably newer statement supersedes it; the cap
// keeps a long-running account from growing without limit.
const maxOrderTombstones = 4096

// orderTombstone remembers that an order ENDED, so a delta that arrives after the
// terminal but describes an EARLIER moment cannot resurrect it. Streams reorder,
// and a cancelled order that reappears on the screen is one the operator will try
// to cancel again.
type orderTombstone struct {
	venueVersion string
	eventTimeMs  int64
}

// Projection protects concurrent reads, stream events and REST updates
// for one account. Initialize it with New.
type Projection struct {
	mu    sync.Mutex
	state ProjectionState
	// generation identifies the CURRENT window. Every window gets a new one, and
	// abandoning a window burns its generation, which is what makes a late answer
	// from a dead window structurally unable to land.
	generation            uint64
	windowOpen            bool
	windowScopeGeneration uint64

	orders     map[orderKey]OrderEvent
	tombstones map[orderKey]orderTombstone
	buffer     []OrderEvent

	// scope is the typed product+instrument union this projection covers;
	// scopeSet distinguishes "no instruments" from "never told".
	// scopeGeneration orders updates so a late one cannot shrink a scope that
	// has since grown.
	scope           map[Scope]struct{}
	scopeSet        bool
	scopeGeneration uint64

	// snapshotStartedAtMs / snapshotCompletedAtMs bound the last COMPLETED read.
	// The start is also a floor: a delta received locally before that read began
	// is already accounted for by the read and may not create a row.
	snapshotStartedAtMs   int64
	snapshotCompletedAtMs int64
	lastEventAtMs         int64

	resyncRequired bool
	reason         string
}

// New returns an empty projection. Install a scope before the first read.
func New() *Projection {
	return &Projection{
		state:      ProjectionBootstrapping,
		orders:     map[orderKey]OrderEvent{},
		tombstones: map[orderKey]orderTombstone{},
		scope:      map[Scope]struct{}{},
	}
}

// View is ONE atomic read of the projection: the rows, their standing,
// and the freshness markers a consumer needs to judge them.
//
// Snapshot markers are local owner-clock boundaries. LastEventAtMs is the
// venue-ordering timestamp of the newest delta; consumers must not compare it
// with those local boundaries.
type View struct {
	State  ProjectionState
	Orders []OrderEvent
	// Generation / WindowOpen describe the window machinery (operator evidence).
	Generation uint64
	WindowOpen bool
	// SymbolScopeGeneration is the instrument union the rows were filtered by.
	SymbolScopeGeneration uint64
	// SnapshotStartedAtMs / SnapshotCompletedAtMs bound the last COMPLETED read;
	// zero means none has ever completed.
	SnapshotStartedAtMs   int64
	SnapshotCompletedAtMs int64
	// LastEventAtMs is the venue time of the newest delta ever applied.
	LastEventAtMs int64
	// ResyncRequired is the projection asking for a read sooner than the periodic
	// one: it saw something it could not fold.
	ResyncRequired bool
	// Reason is a stable code explaining a non-live state ("" when live).
	Reason string
}

// Complete reports whether this view may be presented as THE set of
// resting orders. Everything else — bootstrapping, degraded, an in-flight
// re-read, or a fold the projection knows it missed — carries rows that may be
// incomplete, and an empty row set there means "not known", never "none".
func (v View) Complete() bool {
	return v.State == ProjectionLive && !v.WindowOpen && !v.ResyncRequired
}

// ---- symbol scope -------------------------------------------------------------

// SetScope installs the markets and symbols covered by the next snapshot.
// Replaying a generation is safe only when the scope is identical.
// Rows outside a narrowed scope are evicted immediately.
func (p *Projection) SetScope(generation uint64, scope []Scope) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.scopeSet && generation < p.scopeGeneration {
		return false
	}
	next := make(map[Scope]struct{}, len(scope))
	for _, member := range scope {
		member.MarketType = strings.TrimSpace(member.MarketType)
		member.Symbol = strings.TrimSpace(member.Symbol)
		if member.AllSymbols {
			// A category-wide member names the market, not a particular symbol. A
			// global all-markets wildcard is not a coverage fact any venue reader can
			// prove, so reject an empty market type here.
			member.Symbol = ""
			if member.MarketType != "" {
				next[member] = struct{}{}
			}
		} else if member.Symbol != "" {
			next[member] = struct{}{}
		}
	}
	if p.scopeSet && generation == p.scopeGeneration {
		// One generation names one immutable union. Accept an idempotent replay,
		// but refuse two different scopes wearing the same ordering token.
		return sameOrderScope(p.scope, next)
	}
	wasSet := p.scopeSet
	expanded := wasSet && orderScopeAdds(p.scope, next)
	p.scope = next
	p.scopeGeneration = generation
	p.scopeSet = true

	for k := range p.orders {
		if !orderScopeContains(next, k.marketType, k.symbol) {
			delete(p.orders, k)
		}
	}
	for k := range p.tombstones {
		if !orderScopeContains(next, k.marketType, k.symbol) {
			delete(p.tombstones, k)
		}
	}
	if len(p.buffer) > 0 {
		kept := make([]OrderEvent, 0, len(p.buffer))
		for _, ev := range p.buffer {
			if orderScopeContains(next, ev.MarketType, ev.Symbol) {
				kept = append(kept, ev)
			}
		}
		p.buffer = kept
	}
	// A live snapshot over a smaller union proves nothing about a newly added
	// symbol. Also, any read already in flight belongs to the generation captured
	// by BeginWindow and must not later publish under this new generation.
	if expanded || (wasSet && p.windowOpen) {
		if p.state != ProjectionBootstrapping {
			p.state = ProjectionDegraded
		}
		p.resyncRequired = true
		p.reason = orderReasonScopeChanged
	}
	return true
}

func sameOrderScope(a, b map[Scope]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for member := range a {
		if _, ok := b[member]; !ok {
			return false
		}
	}
	return true
}

func orderScopeAdds(previous, next map[Scope]struct{}) bool {
	for member := range next {
		if _, ok := previous[member]; !ok {
			return true
		}
	}
	return false
}

func orderScopeContains(scope map[Scope]struct{}, marketType, symbol string) bool {
	marketType = strings.TrimSpace(marketType)
	symbol = strings.TrimSpace(symbol)
	if _, ok := scope[Scope{MarketType: marketType, Symbol: symbol}]; ok {
		return true
	}
	if _, ok := scope[Scope{MarketType: marketType, AllSymbols: true}]; ok {
		return true
	}
	// Empty market type is the compatibility wildcard used only by pure
	// projection tests and single-product callers.
	_, ok := scope[Scope{Symbol: symbol}]
	return ok
}

func (p *Projection) inScopeLocked(marketType, symbol string) bool {
	if !p.scopeSet {
		return false
	}
	return orderScopeContains(p.scope, marketType, symbol)
}

// ---- the window ----------------------------------------------------------------

// BeginWindow starts buffering stream events before a REST read.
// Pass the returned generation to ApplySnapshot when the read completes.
func (p *Projection) BeginWindow() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.generation++
	p.windowOpen = true
	p.windowScopeGeneration = p.scopeGeneration
	if p.state == ProjectionDegraded {
		p.state = ProjectionRecovering
	}
	return p.generation
}

// SnapshotOutcome is one window completion's typed result.
type SnapshotOutcome string

const (
	SnapshotApplied             SnapshotOutcome = "applied"
	SnapshotStaleWindow         SnapshotOutcome = "stale_window"
	SnapshotRefusedIncomplete   SnapshotOutcome = "incomplete"
	SnapshotRefusedMalformed    SnapshotOutcome = "malformed_row"
	SnapshotRefusedScopeUnset   SnapshotOutcome = "symbol_scope_unset"
	SnapshotRefusedScopeChanged SnapshotOutcome = "symbol_scope_changed"
)

// ApplySnapshot replaces the rows covered by a complete REST read, then
// replays buffered events. Both timestamps use the local receiver clock.
// A partial response cannot prove the absence of an order.
func (p *Projection) ApplySnapshot(generation uint64, rows []OrderEvent, readStartedMs, readCompletedMs int64, complete bool) SnapshotOutcome {
	p.mu.Lock()
	defer p.mu.Unlock()

	// A late answer from a window that was abandoned, or an answer to no window
	// at all, changes nothing — not the rows, not the state, not the buffer.
	if !p.windowOpen || generation != p.generation {
		return SnapshotStaleWindow
	}
	if !p.scopeSet {
		// Without an instrument union every row would be filtered away and the
		// swap would publish an empty book for an account that may be full of
		// resting orders. Refuse instead, loudly.
		return p.refuseWindowLocked(orderReasonScopeUnset, SnapshotRefusedScopeUnset)
	}
	if p.windowScopeGeneration != p.scopeGeneration {
		// The response proves only the union present when the read began. Publishing
		// it under a newer generation would turn newly added symbols into a false
		// proven-empty result.
		return p.refuseWindowLocked(orderReasonScopeChanged, SnapshotRefusedScopeChanged)
	}
	if !complete {
		return p.refuseWindowLocked(orderReasonSnapshotIncomplete, SnapshotRefusedIncomplete)
	}

	staged := make(map[orderKey]OrderEvent, len(rows))
	revived := make(map[orderKey]struct{})
	for _, row := range rows {
		if !row.identified() || !row.State.Resting() {
			// A read reports what is ON THE BOOK: an unkeyable row, or one carrying
			// a terminal/unknown state, means the adapter and this contract disagree.
			// The rows cannot be trusted as an authority for absence.
			return p.refuseWindowLocked(orderReasonMalformedRow, SnapshotRefusedMalformed)
		}
		if !p.inScopeLocked(row.MarketType, row.Symbol) {
			// Reading wider than the scope is NORMAL — several venues answer their
			// open-order endpoint account-wide — so the extra rows are dropped, not
			// treated as a failure.
			continue
		}
		k := orderKeyOf(row)
		if terminal, ended := p.tombstones[k]; ended {
			// REST replicas may lag the private stream. A resting row may supersede a
			// terminal only when its venue revision/time proves it is newer; older,
			// equal and unorderable rows remain suppressed and the marker survives.
			if !outranksTombstone(row, terminal) {
				continue
			}
			revived[k] = struct{}{}
		}
		if prev, ok := staged[k]; ok {
			if c, ordered := compareOrderRevision(row, prev); ordered && c < 0 {
				continue
			}
		}
		staged[k] = row
	}

	// A REST answer is not automatically newer than what the stream already
	// delivered: reads can be served by a lagging replica. Where both truths
	// describe the same order and the stream's statement is provably the later
	// one, the stream's row stays. EXISTENCE still comes from the read (plus the
	// replay below) — only the CONTENT of a row present in both is arbitrated.
	for k, live := range p.orders {
		s, ok := staged[k]
		if !ok {
			continue
		}
		if c, ordered := compareOrderRevision(s, live); ordered && c < 0 {
			staged[k] = live
		}
	}

	p.orders = staged
	p.windowOpen = false
	p.state = ProjectionLive
	p.reason = ""
	p.resyncRequired = false
	p.snapshotStartedAtMs = readStartedMs
	p.snapshotCompletedAtMs = readCompletedMs

	// Only a provably newer resting statement can retire terminal evidence. An
	// empty or lagging read confirms absence but cannot safely order a delayed WS
	// statement that may arrive after the response.
	for k := range revived {
		delete(p.tombstones, k)
	}

	// Replay in arrival order. applyLocked checks the same time boundary
	// for both buffered and newly received events.
	p.drainBufferLocked()
	return SnapshotApplied
}

// refuseWindowLocked ends the open window without adopting its answer: the last
// rows stay, the buffered deltas are applied so nothing that happened during the
// failed read is lost, and the projection asks for another window.
func (p *Projection) refuseWindowLocked(reason string, outcome SnapshotOutcome) SnapshotOutcome {
	p.abandonWindowLocked()
	p.state = ProjectionDegraded
	p.reason = reason
	p.resyncRequired = true
	return outcome
}

// abandonWindowLocked burns the open window's generation — so its answer can
// never land — and drains the buffer into the live rows. Draining is not
// optional: those deltas are the ONLY record of what happened while the read the
// window was waiting for was in flight.
func (p *Projection) abandonWindowLocked() {
	if p.windowOpen {
		p.generation++
		p.windowOpen = false
	}
	p.drainBufferLocked()
}

// drainBufferLocked applies every buffered delta in ARRIVAL order. Ordering,
// resurrection and the completed-read floor are applyLocked's rules and are not
// repeated here.
func (p *Projection) drainBufferLocked() {
	if len(p.buffer) == 0 {
		return
	}
	pending := p.buffer
	// Released rather than re-sliced: re-slicing to [:0] would keep the whole
	// backing array — and every venue string in it — reachable until the next
	// window happened to overwrite each slot.
	p.buffer = nil
	for _, ev := range pending {
		p.applyLocked(ev)
	}
}

// MarkDegraded lowers the standing of the rows WITHOUT clearing them.
//
// Degradation is a freshness statement. Emptying the list would turn "these are
// the last orders we could prove" into "there are no orders", which is the one
// claim a projection that has lost its truth may never make. It also ends any
// open window: whatever that window was waiting for is what just failed.
func (p *Projection) MarkDegraded(reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.abandonWindowLocked()
	p.state = ProjectionDegraded
	p.reason = boundReason(reason)
	p.resyncRequired = true
}

// MarkRESTReconciled records the intentional standing of a venue whose order
// truth is periodic REST only. The just-completed snapshot is internally
// complete, so it does not request another immediate resync; it remains
// degraded because no stream is folding changes after that cut.
func (p *Projection) MarkRESTReconciled(reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = ProjectionDegraded
	p.reason = boundReason(reason)
	p.resyncRequired = false
}

// ---- deltas --------------------------------------------------------------------

// ApplyOutcome is one delta's typed result. The owner uses it for evidence and
// to learn that a re-read is wanted; the projection never logs.
type ApplyOutcome string

const (
	OrderApplied           ApplyOutcome = "applied"
	OrderRemoved           ApplyOutcome = "removed"
	OrderBuffered          ApplyOutcome = "buffered"
	OrderIgnoredDuplicate  ApplyOutcome = "duplicate"
	OrderIgnoredStale      ApplyOutcome = "stale"
	OrderIgnoredOutOfScope ApplyOutcome = "out_of_scope"
	OrderRejectedMalformed ApplyOutcome = "malformed"
	OrderResyncRequired    ApplyOutcome = "resync_required"
	OrderWindowOverflowed  ApplyOutcome = "window_overflowed"
)

// Apply folds one delta. While a window is open the delta is buffered instead —
// applying it would put it on the wrong side of the swap that is about to
// replace the row set.
func (p *Projection) Apply(ev OrderEvent) ApplyOutcome {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !ev.identified() {
		p.failClosedLocked(orderReasonMalformedDelta)
		return OrderRejectedMalformed
	}
	if !p.inScopeLocked(ev.MarketType, ev.Symbol) {
		return OrderIgnoredOutOfScope
	}
	if !ev.State.Valid() {
		p.failClosedLocked(orderReasonMalformedDelta)
		return OrderRejectedMalformed
	}
	if p.windowOpen {
		if len(p.buffer) >= maxBufferedOrderEvents {
			// Keep the deltas and discard this read. A truncated replay
			// could publish an incomplete list as complete.
			p.abandonWindowLocked()
			p.state = ProjectionDegraded
			p.reason = orderReasonWindowOverflow
			p.resyncRequired = true
			p.applyLocked(ev)
			return OrderWindowOverflowed
		}
		p.buffer = append(p.buffer, ev)
		return OrderBuffered
	}
	return p.applyLocked(ev)
}

// failClosedLocked records that an authenticated statement could not be folded.
// If a read was in flight, burn its generation: allowing its later response to
// publish would erase the fact that an event was dropped during that window.
func (p *Projection) failClosedLocked(reason string) {
	p.abandonWindowLocked()
	p.state = ProjectionDegraded
	p.reason = reason
	p.resyncRequired = true
}

func (p *Projection) applyLocked(ev OrderEvent) ApplyOutcome {
	k := orderKeyOf(ev)
	if ev.EventTimeMs > p.lastEventAtMs {
		p.lastEventAtMs = ev.EventTimeMs
	}

	// Compare timestamps from the same local clock to avoid venue clock skew.
	if p.snapshotStartedAtMs > 0 && ev.ReceivedAtMs > 0 && ev.ReceivedAtMs < p.snapshotStartedAtMs {
		return OrderIgnoredStale
	}

	if ev.State == OrderStateTerminal {
		if prev, known := p.orders[k]; known {
			if c, ordered := compareOrderRevision(ev, prev); ordered && c < 0 {
				return OrderIgnoredStale
			}
			delete(p.orders, k)
		}
		p.recordTombstoneLocked(k, ev)
		return OrderRemoved
	}

	if t, ended := p.tombstones[k]; ended {
		// The order is known to have ended. Only a statement provably LATER than
		// the terminal may reopen it; anything else is a reordered frame from
		// before the end, and letting it through resurrects a cancelled order.
		if !outranksTombstone(ev, t) {
			return OrderIgnoredStale
		}
		delete(p.tombstones, k)
	}

	if prev, known := p.orders[k]; known {
		c, ordered := compareOrderRevision(ev, prev)
		switch {
		case ordered && c < 0:
			return OrderIgnoredStale
		case ordered && c == 0 && bothRevisionsProven(ev, prev):
			// The venue's own revision marker says this is the same statement
			// redelivered. At-least-once delivery makes that routine.
			return OrderIgnoredDuplicate
		}
		p.orders[k] = mergeOrderRow(prev, ev)
		return OrderApplied
	}

	// An order the projection has never seen.
	if p.snapshotStartedAtMs > 0 && ev.ReceivedAtMs <= 0 {
		// The last completed read already covered this moment and did not list the
		// order, but without a local receive stamp there is no same-clock evidence
		// that this unknown statement came after the cut. Ask for another read
		// instead of inventing a row or comparing the venue clock to the client.
		p.resyncRequired = true
		return OrderResyncRequired
	}
	if !ev.sufficientForNewRow() {
		p.resyncRequired = true
		return OrderResyncRequired
	}
	p.orders[k] = ev
	return OrderApplied
}

// recordTombstoneLocked remembers an ended order, keeping the newest marker when
// the terminal itself is redelivered.
//
// The cap is defence in depth. A provably newer resting statement normally
// retires its marker; the eviction below keeps terminal-only traffic bounded.
func (p *Projection) recordTombstoneLocked(k orderKey, ev OrderEvent) {
	next := orderTombstone{venueVersion: strings.TrimSpace(ev.VenueVersion), eventTimeMs: ev.EventTimeMs}
	if prev, ok := p.tombstones[k]; ok && !outranksTombstoneMarker(next, prev) {
		return
	}
	p.tombstones[k] = next
	if len(p.tombstones) <= maxOrderTombstones {
		return
	}
	var oldestKey orderKey
	oldest := int64(-1)
	for key, t := range p.tombstones {
		if oldest < 0 || t.eventTimeMs < oldest {
			oldest, oldestKey = t.eventTimeMs, key
		}
	}
	delete(p.tombstones, oldestKey)
}

// ---- ordering and merging --------------------------------------------------------

// compareOrderRevision orders two statements about the SAME order, answering
// ordered=false when neither axis can separate them.
//
// The venue's own revision marker wins where both sides carry one: a venue can
// publish two statements about one order inside the same millisecond, and the
// timestamp cannot tell those apart. Decimal markers are compared NUMERICALLY —
// as text "10" sorts before "9" and a later revision would be treated as older.
// Two identical opaque markers still prove a redelivery.
func compareOrderRevision(ev, prev OrderEvent) (int, bool) {
	a, b := strings.TrimSpace(ev.VenueVersion), strings.TrimSpace(prev.VenueVersion)
	if a != "" && b != "" {
		if c, ok := compareDecimalSeq(a, b); ok {
			return c, true
		}
		if a == b {
			return 0, true
		}
		// Two different non-decimal markers order nothing; fall through to time.
	}
	if ev.EventTimeMs > 0 && prev.EventTimeMs > 0 {
		switch {
		case ev.EventTimeMs > prev.EventTimeMs:
			return 1, true
		case ev.EventTimeMs < prev.EventTimeMs:
			return -1, true
		default:
			return 0, true
		}
	}
	return 0, false
}

// bothRevisionsProven reports whether the venue stamped a revision marker on
// BOTH statements — the only case where "same revision" proves a redelivery
// rather than merely "same millisecond".
func bothRevisionsProven(a, b OrderEvent) bool {
	return strings.TrimSpace(a.VenueVersion) != "" && strings.TrimSpace(b.VenueVersion) != ""
}

// outranksTombstone reports whether a resting statement is provably LATER than
// the terminal that ended the order. Unorderable answers false: an order known to
// have ended stays ended unless something proves otherwise.
func outranksTombstone(ev OrderEvent, t orderTombstone) bool {
	return outranksTombstoneMarker(orderTombstone{venueVersion: strings.TrimSpace(ev.VenueVersion), eventTimeMs: ev.EventTimeMs}, t)
}

func outranksTombstoneMarker(next, prev orderTombstone) bool {
	c, ordered := compareOrderRevision(
		OrderEvent{VenueVersion: next.venueVersion, EventTimeMs: next.eventTimeMs},
		OrderEvent{VenueVersion: prev.venueVersion, EventTimeMs: prev.eventTimeMs},
	)
	return ordered && c > 0
}

// mergeOrderRow folds a delta into the stored row.
//
// Venues publish order UPDATES, not order rows: a partial-fill frame commonly
// carries the quantities and nothing else. Overwriting the stored row with it
// would blank the price, the side and the client id — exactly the members an
// operator needs in order to act on the order. So an empty member means "this
// statement says nothing about it" and the stored value survives; the same rule
// the three-valued flags follow.
//
// The identity members are not merged: they come from the key, which is equal by
// construction.
func mergeOrderRow(prev, ev OrderEvent) OrderEvent {
	out := prev
	out.State = ev.State
	out.Source = ev.Source
	if ev.EventTimeMs > 0 {
		out.EventTimeMs = ev.EventTimeMs
	}
	if ev.ReceivedAtMs > 0 {
		out.ReceivedAtMs = ev.ReceivedAtMs
	}
	if v := strings.TrimSpace(ev.VenueVersion); v != "" {
		out.VenueVersion = ev.VenueVersion
	}
	for _, m := range []struct {
		src string
		dst *string
	}{
		{ev.Venue, &out.Venue},
		{ev.ClientOrderID, &out.ClientOrderID},
		{ev.Side, &out.Side},
		{ev.PositionSide, &out.PositionSide},
		{ev.OrderType, &out.OrderType},
		{ev.TimeInForce, &out.TimeInForce},
		{ev.Price, &out.Price},
		{ev.TriggerPrice, &out.TriggerPrice},
		{ev.OriginalQty, &out.OriginalQty},
		{ev.FilledQty, &out.FilledQty},
		{ev.RemainingQty, &out.RemainingQty},
		{ev.RawQty, &out.RawQty},
		{ev.RawQtyUnit, &out.RawQtyUnit},
		{ev.CloseFraction, &out.CloseFraction},
		{ev.EconomicGroupID, &out.EconomicGroupID},
		{ev.VenueAlgoID, &out.VenueAlgoID},
		{ev.VenueAlgoClientID, &out.VenueAlgoClientID},
		{ev.LinkedOrderIDs, &out.LinkedOrderIDs},
		{ev.LinkedAlgoIDs, &out.LinkedAlgoIDs},
		{ev.AdvanceOrderType, &out.AdvanceOrderType},
		{ev.VenueOrderSource, &out.VenueOrderSource},
	} {
		if strings.TrimSpace(m.src) != "" {
			*m.dst = m.src
		}
	}
	if ev.ReduceOnly.Known() {
		out.ReduceOnly = ev.ReduceOnly
	}
	if ev.FullPositionClose.Known() {
		out.FullPositionClose = ev.FullPositionClose
	}
	if ev.EconomicGroupParent {
		out.EconomicGroupParent = true
	}
	if ev.Conditional.Known() {
		out.Conditional = ev.Conditional
	}
	if ev.QuantityMetadataGeneration > 0 {
		out.QuantityMetadataGeneration = ev.QuantityMetadataGeneration
	}
	return out
}

// ---- reading ----------------------------------------------------------------------

// Snapshot returns a sorted copy so readers can inspect or modify their
// own views without disturbing the projection.
func (p *Projection) Snapshot() View {
	p.mu.Lock()
	defer p.mu.Unlock()

	rows := make([]OrderEvent, 0, len(p.orders))
	for _, row := range p.orders {
		rows = append(rows, row)
	}
	sortOrderEvents(rows)
	return View{
		State:                 p.state,
		Orders:                rows,
		Generation:            p.generation,
		WindowOpen:            p.windowOpen,
		SymbolScopeGeneration: p.scopeGeneration,
		SnapshotStartedAtMs:   p.snapshotStartedAtMs,
		SnapshotCompletedAtMs: p.snapshotCompletedAtMs,
		LastEventAtMs:         p.lastEventAtMs,
		ResyncRequired:        p.resyncRequired,
		Reason:                p.reason,
	}
}

// sortOrderEvents orders rows by market, symbol, side and venue order id — a
// total order over the identity members, so two reads of the same rows are
// byte-identical.
func sortOrderEvents(rows []OrderEvent) {
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if a.MarketType != b.MarketType {
			return a.MarketType < b.MarketType
		}
		if a.Symbol != b.Symbol {
			return a.Symbol < b.Symbol
		}
		if a.Side != b.Side {
			return a.Side < b.Side
		}
		return a.VenueOrderID < b.VenueOrderID
	})
}

// Compare revisions without losing precision for IDs wider than 64 bits.
func compareDecimalSeq(a, b string) (int, bool) {
	av, ok := decimalSeqValue(a)
	if !ok {
		return 0, false
	}
	bv, ok := decimalSeqValue(b)
	if !ok {
		return 0, false
	}
	return av.Cmp(bv), true
}

func decimalSeqValue(raw string) (*big.Int, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return nil, false
		}
	}
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return nil, false
	}
	return v, true
}

func boundReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if len(reason) > 200 {
		return reason[:200] + "…(truncated)"
	}
	return reason
}
