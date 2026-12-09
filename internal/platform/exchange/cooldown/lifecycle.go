package cooldown

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/ratelimit"
	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/systemfeed"
)

type LifecycleSeverity string

const (
	SeverityRateLimited LifecycleSeverity = "rate_limited"
	SeverityBlocked     LifecycleSeverity = "blocked"
	SeverityBanned      LifecycleSeverity = "banned"
)

type LifecycleSignal struct {
	Venue      string
	Scope      string
	Group      string
	Status     int
	Code       string
	Reason     string
	Source     string
	Severity   LifecycleSeverity
	ObservedAt time.Time
	RetryAt    time.Time
}

type LifecycleRecovery struct {
	Venue         string
	Source        string
	RecoveredAt   time.Time
	Authoritative bool
}

// RESTAttempt binds a successful REST response to the lifecycle generation and
// request-start ordering that actually produced it. Its sequencing fields are
// intentionally opaque outside this package; callers can only obtain a valid
// token from BeginRESTAttempt and return it to RecoverREST.
type RESTAttempt struct {
	owner      *LifecycleOwner
	venue      string
	source     string
	startedAt  time.Time
	generation uint64
	sequence   uint64
}

type lifecycleState struct {
	signal        LifecycleSignal
	startedAt     time.Time
	generation    uint64
	correlationID string
	// recoveryBarrier is the newest REST-attempt sequence which existed when a
	// rate-limit signal was observed. No request at or before that barrier can
	// prove recovery, even when its delayed success arrives later.
	recoveryBarrier   uint64
	recoveryNotBefore time.Time
}

type lifecyclePublication struct {
	emitter     systemfeed.Emitter
	state       lifecycleState
	transition  string
	recoveredAt time.Time
	done        chan struct{}
}

// LifecycleOwner is the one process-wide semantic transition owner. It owns no
// timer and never treats deadline expiry as recovery; only Recover with an
// authoritative successful attempt clears an active generation.
type LifecycleOwner struct {
	mu              sync.Mutex
	now             func() time.Time
	emitter         systemfeed.Emitter
	active          map[string]lifecycleState
	generations     map[string]uint64
	sequence        uint64
	attemptSequence uint64

	publishMu    sync.Mutex
	publishQueue []*lifecyclePublication
	publishing   bool
}

func NewLifecycleOwner(now func() time.Time, emitter systemfeed.Emitter) *LifecycleOwner {
	if now == nil {
		now = time.Now
	}
	return &LifecycleOwner{
		now: now, emitter: emitter,
		active: make(map[string]lifecycleState), generations: make(map[string]uint64),
	}
}

func (o *LifecycleOwner) SetEmitter(emitter systemfeed.Emitter) {
	o.mu.Lock()
	o.emitter = emitter
	o.mu.Unlock()
}

func (o *LifecycleOwner) Observe(signal LifecycleSignal) bool {
	signal = normalizeLifecycleSignal(signal, o.now().UTC())
	if signal.Venue == "" {
		return false
	}

	o.mu.Lock()
	state, exists := o.active[signal.Venue]
	transition := "enter"
	if !exists {
		o.generations[signal.Venue]++
		o.sequence++
		state = lifecycleState{
			signal: signal, startedAt: signal.ObservedAt,
			generation:        o.generations[signal.Venue],
			correlationID:     fmt.Sprintf("cooldown-%s-%d-%d", signal.Venue, o.generations[signal.Venue], o.sequence),
			recoveryBarrier:   o.attemptSequence,
			recoveryNotBefore: signal.RetryAt,
		}
	} else {
		// Even a deduplicated signal is a real failed authoritative attempt. It
		// must invalidate every success which was already in flight and preserve
		// the latest gate deadline without producing per-request event spam.
		state.recoveryBarrier = o.attemptSequence
		if signal.RetryAt.After(state.recoveryNotBefore) {
			state.recoveryNotBefore = signal.RetryAt
		}
		severityIncrease := severityRank(signal.Severity) > severityRank(state.signal.Severity) ||
			(state.signal.Code == "429" && (signal.Code == "418" || signal.Severity == SeverityBanned))
		materialExtension := !signal.RetryAt.IsZero() && signal.RetryAt.After(state.signal.RetryAt.Add(5*time.Second))
		materialReason := normalizedReason(signal.Reason) != normalizedReason(state.signal.Reason)
		if !severityIncrease && !materialExtension && !materialReason {
			o.active[signal.Venue] = state
			o.mu.Unlock()
			return false
		}
		switch {
		case severityIncrease || materialReason:
			transition = "escalate"
		case materialExtension:
			transition = "extend"
		}
		state.signal = mergeLifecycleSignal(state.signal, signal)
	}
	o.active[signal.Venue] = state
	emitter := o.emitter
	publication := &lifecyclePublication{emitter: emitter, state: state, transition: transition, done: make(chan struct{})}
	leader := o.enqueuePublication(publication)
	o.mu.Unlock()
	o.dispatchPublication(publication, leader)
	return true
}

// BeginRESTAttempt records the lifecycle generation and total request ordering at
// the moment an admitted REST request begins. It performs no I/O and owns no
// timer. A token obtained before a newer cooldown signal can never recover that
// signal's generation.
func (o *LifecycleOwner) BeginRESTAttempt(venue, source string, startedAt time.Time) RESTAttempt {
	if o == nil {
		return RESTAttempt{}
	}
	venue = strings.ToLower(cleanFact(venue))
	if venue == "" {
		return RESTAttempt{}
	}
	if startedAt.IsZero() {
		startedAt = o.now().UTC()
	} else {
		startedAt = startedAt.UTC()
	}
	o.mu.Lock()
	o.attemptSequence++
	attempt := RESTAttempt{
		owner: o,
		venue: venue, source: cleanFact(source), startedAt: startedAt,
		generation: o.generations[venue], sequence: o.attemptSequence,
	}
	o.mu.Unlock()
	return attempt
}

// RecoverREST clears an active generation only when the success came from a
// request which began in that exact generation, after both the latest observed
// failure barrier and the active retry/ban deadline.
func (o *LifecycleOwner) RecoverREST(attempt RESTAttempt, recoveredAt time.Time) bool {
	if o == nil || attempt.owner != o || attempt.venue == "" || attempt.sequence == 0 {
		return false
	}
	o.mu.Lock()
	state, exists := o.active[attempt.venue]
	if !exists || attempt.generation != state.generation || attempt.sequence <= state.recoveryBarrier ||
		(!state.recoveryNotBefore.IsZero() && attempt.startedAt.Before(state.recoveryNotBefore)) {
		o.mu.Unlock()
		return false
	}
	publication, leader := o.commitRecoveryLocked(attempt.venue, attempt.source, recoveredAt, state)
	o.mu.Unlock()
	o.dispatchPublication(publication, leader)
	return true
}

func (o *LifecycleOwner) Recover(recovery LifecycleRecovery) bool {
	if !recovery.Authoritative {
		return false
	}
	venue := cleanFact(recovery.Venue)
	if venue == "" {
		return false
	}
	o.mu.Lock()
	state, exists := o.active[venue]
	if !exists {
		o.mu.Unlock()
		return false
	}
	publication, leader := o.commitRecoveryLocked(venue, recovery.Source, recovery.RecoveredAt, state)
	o.mu.Unlock()
	o.dispatchPublication(publication, leader)
	return true
}

func (o *LifecycleOwner) commitRecoveryLocked(venue, source string, recoveredAt time.Time, state lifecycleState) (*lifecyclePublication, bool) {
	delete(o.active, venue)
	if source = cleanFact(source); source != "" {
		state.signal.Source = source
	}
	recoveredAt = recoveredAt.UTC()
	if recoveredAt.IsZero() {
		recoveredAt = o.now().UTC()
	}
	publication := &lifecyclePublication{emitter: o.emitter, state: state, transition: "recover", recoveredAt: recoveredAt, done: make(chan struct{})}
	return publication, o.enqueuePublication(publication)
}

// enqueuePublication is called while the lifecycle state lock is held, so the
// queue order is exactly the committed transition order. External sinks are
// never called under the state lock; one caller drains the queue while later
// callers synchronously await their own publication completion.
func (o *LifecycleOwner) enqueuePublication(publication *lifecyclePublication) bool {
	o.publishMu.Lock()
	o.publishQueue = append(o.publishQueue, publication)
	leader := !o.publishing
	if leader {
		o.publishing = true
	}
	o.publishMu.Unlock()
	return leader
}

func (o *LifecycleOwner) dispatchPublication(publication *lifecyclePublication, leader bool) {
	if leader {
		o.drainPublications()
	}
	<-publication.done
}

func (o *LifecycleOwner) drainPublications() {
	for {
		o.publishMu.Lock()
		if len(o.publishQueue) == 0 {
			o.publishing = false
			o.publishMu.Unlock()
			return
		}
		publication := o.publishQueue[0]
		o.publishQueue = o.publishQueue[1:]
		o.publishMu.Unlock()

		o.emit(publication.emitter, publication.state, publication.transition, publication.recoveredAt)
		close(publication.done)
	}
}

func mergeLifecycleSignal(current, incoming LifecycleSignal) LifecycleSignal {
	merged := current
	currentRank := severityRank(current.Severity)
	incomingRank := severityRank(incoming.Severity)
	if incomingRank > currentRank {
		merged = incoming
	} else {
		merged.ObservedAt = incoming.ObservedAt
		if incomingRank == currentRank {
			merged.Scope = incoming.Scope
			merged.Group = incoming.Group
			merged.Status = incoming.Status
			merged.Code = incoming.Code
			merged.Reason = incoming.Reason
			merged.Source = incoming.Source
		} else if normalizedReason(incoming.Reason) != normalizedReason(current.Reason) {
			merged.Reason = cleanFact(current.Reason + "; additional signal: " + incoming.Reason)
			if incoming.Source != current.Source {
				merged.Source = cleanFact(current.Source + "; " + incoming.Source)
			}
		}
	}
	if incoming.RetryAt.After(current.RetryAt) {
		merged.RetryAt = incoming.RetryAt
	} else {
		merged.RetryAt = current.RetryAt
	}
	if currentRank > incomingRank {
		merged.Severity = current.Severity
		merged.Status = current.Status
		merged.Code = current.Code
	}
	return merged
}

func (o *LifecycleOwner) emit(emitter systemfeed.Emitter, state lifecycleState, transition string, recoveredAt time.Time) {
	signal := state.signal
	eventAt := signal.ObservedAt
	if transition == "recover" && !recoveredAt.IsZero() {
		eventAt = recoveredAt
	}
	eventName := "venue_cooldown_" + transition
	// 저장되는 키는 전부 영문 머신키로 둔다. 표시용 한글 라벨과 코드의 한글
	// 렌더는 시스템 피드의 표시 계층이 담당한다. 상관 ID 는 이벤트 신원으로
	// 이미 실려 있으므로 필드로 중복해서 싣지 않는다.
	fields := map[string]any{
		"venue": signal.Venue, "scope": signal.Scope, "group": signal.Group,
		"status": signal.Status, "code": signal.Code, "reason": signal.Reason,
		"startedAt": timeFact(state.startedAt), "retryAt": timeFact(signal.RetryAt),
		"recoveredAt": timeFact(recoveredAt), "source": signal.Source,
		"severity": string(signal.Severity), "transition": transition,
		"generation": state.generation,
	}
	title := "거래소 쿨다운 시작"
	message := fmt.Sprintf("%s의 %s 요청이 쿨다운에 들어가 호출을 멈춥니다 (응답: %d, 사유: %s, 재개 예정: %s).",
		signal.Venue, signal.Scope, signal.Status, dashIfEmpty(signal.Reason), dashIfEmpty(timeFact(signal.RetryAt)))
	if transition == "recover" {
		title = "거래소 쿨다운 해제"
		message = fmt.Sprintf("%s의 %s 쿨다운이 풀려 호출을 재개합니다 (해제 시각: %s, 직전 사유: %s).",
			signal.Venue, signal.Scope, dashIfEmpty(timeFact(recoveredAt)), dashIfEmpty(signal.Reason))
	}
	systemfeed.EmitTo(emitter, context.Background(), systemfeed.Event{
		Timestamp: eventAt, CorrelationID: state.correlationID,
		Level: systemfeed.LevelImportant, Source: systemfeed.SourceSystem,
		Event: eventName, Title: title, Message: message,
		Fields: fields, Venue: signal.Venue,
	})
}

func normalizeLifecycleSignal(signal LifecycleSignal, now time.Time) LifecycleSignal {
	signal.Venue = strings.ToLower(cleanFact(signal.Venue))
	signal.Scope = strings.ToLower(cleanFact(signal.Scope))
	signal.Group = strings.ToLower(cleanFact(signal.Group))
	signal.Code = cleanFact(signal.Code)
	signal.Reason = cleanFact(signal.Reason)
	signal.Source = cleanFact(signal.Source)
	if signal.Scope == "" {
		signal.Scope = "venue"
	}
	if signal.Group == "" {
		signal.Group = "shared"
	}
	if signal.Code == "" && signal.Status > 0 {
		signal.Code = fmt.Sprintf("%d", signal.Status)
	}
	if signal.Reason == "" {
		signal.Reason = "rate-limit signal"
	}
	if signal.Source == "" {
		signal.Source = "venue-adapter"
	}
	if signal.ObservedAt.IsZero() {
		signal.ObservedAt = now
	} else {
		signal.ObservedAt = signal.ObservedAt.UTC()
	}
	if !signal.RetryAt.IsZero() {
		signal.RetryAt = signal.RetryAt.UTC()
	}
	if signal.Severity == "" {
		signal.Severity = severityFor(signal.Status, signal.Code)
	}
	return signal
}

func severityFor(status int, code string) LifecycleSeverity {
	if status == 418 || code == "418" || strings.Contains(strings.ToLower(code), "ban") {
		return SeverityBanned
	}
	if status == 403 || strings.Contains(strings.ToLower(code), "block") {
		return SeverityBlocked
	}
	return SeverityRateLimited
}

func severityRank(severity LifecycleSeverity) int {
	switch severity {
	case SeverityBanned:
		return 3
	case SeverityBlocked:
		return 2
	default:
		return 1
	}
}

func normalizedReason(reason string) string {
	return strings.Join(strings.Fields(strings.ToLower(reason)), " ")
}

func cleanFact(value string) string {
	value = strings.Join(strings.Fields(strings.TrimSpace(value)), " ")
	const max = 240
	if len(value) > max {
		value = value[:max]
	}
	return value
}

func timeFact(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}

// ObserveGateState projects the existing Upbit/Bithumb gate detector into the
// semantic lifecycle owner without changing admission ownership.
func (o *LifecycleOwner) ObserveGateState(state State) bool {
	severity := SeverityBlocked
	if state.StatusCode == 418 {
		severity = SeverityBanned
	} else if state.StatusCode == 429 {
		severity = SeverityRateLimited
	}
	return o.Observe(LifecycleSignal{
		Venue: state.Venue, Scope: "rest", Group: gateGroup(state.Venue),
		Status: state.StatusCode, Code: gateCode(state), Reason: state.Reason,
		Source: state.ResponseClass, Severity: severity,
		ObservedAt: state.ObservedAt, RetryAt: state.BanUntil,
	})
}

func gateGroup(venue string) string {
	if venue == ExchangeUpbit {
		return "orderbook"
	}
	return "public"
}

func gateCode(state State) string {
	if state.StatusCode > 0 {
		return fmt.Sprintf("%d", state.StatusCode)
	}
	return state.ResponseClass
}

var lifecycleNumber = regexp.MustCompile(`(?:^|[^0-9])(60014|50011|10006|429|418|403)(?:[^0-9]|$)`)

// ObserveCooldownError consumes the existing typed REST classifications. It is
// called at app-owned request boundaries; repeated pre-I/O refusals deduplicate
// against the same active generation.
func (o *LifecycleOwner) ObserveCooldownError(scope, group, source string, err error) bool {
	var classified *ratelimit.CooldownError
	if !errors.As(err, &classified) {
		return false
	}
	text := classified.Reason
	if classified.Cause != nil {
		text += " " + classified.Cause.Error()
	}
	code := "rate_limited"
	status := 0
	if match := lifecycleNumber.FindStringSubmatch(text); len(match) == 2 {
		code = match[1]
		switch code {
		case "429", "418", "403":
			fmt.Sscanf(code, "%d", &status)
		}
	}
	return o.Observe(LifecycleSignal{
		Venue: classified.Venue, Scope: scope, Group: group, Status: status,
		Code: code, Reason: classified.Reason, Source: source,
		Severity: severityFor(status, code), RetryAt: classified.Until,
	})
}

type VenueDeadlineGate interface {
	Until(string) time.Time
	Trip(string, time.Time, string)
}

// ObservableVenueCooldown wraps the already-authoritative shared venue gate
// for selected-books WS transitions. It creates no second admission state.
type ObservableVenueCooldown struct {
	gate      VenueDeadlineGate
	lifecycle *LifecycleOwner
	source    string
}

func NewObservableVenueCooldown(gate VenueDeadlineGate, lifecycle *LifecycleOwner, source string) *ObservableVenueCooldown {
	return &ObservableVenueCooldown{gate: gate, lifecycle: lifecycle, source: cleanFact(source)}
}

func (c *ObservableVenueCooldown) Until(venue string) time.Time {
	if c == nil || c.gate == nil {
		return time.Time{}
	}
	return c.gate.Until(venue)
}

func (c *ObservableVenueCooldown) Trip(venue string, until time.Time, reason string) {
	if c == nil {
		return
	}
	if c.gate != nil {
		c.gate.Trip(venue, until, reason)
	}
	if c.lifecycle != nil {
		code := "rate_limited"
		if match := lifecycleNumber.FindStringSubmatch(reason); len(match) == 2 {
			code = match[1]
		}
		c.lifecycle.Observe(LifecycleSignal{
			Venue: venue, Scope: "ws", Group: "connection", Code: code,
			Reason: reason, Source: c.source, Severity: severityFor(0, code), RetryAt: until,
		})
	}
}

func (c *ObservableVenueCooldown) Recover(venue, source string, at time.Time) {
	if c != nil && c.lifecycle != nil {
		c.lifecycle.Recover(LifecycleRecovery{Venue: venue, Source: source, RecoveredAt: at, Authoritative: true})
	}
}

var defaultLifecycle = NewLifecycleOwner(nil, nil)

func DefaultLifecycle() *LifecycleOwner { return defaultLifecycle }

// dashIfEmpty 는 비어 있는 사실 값을 "-" 로 표시해, 운영자 문장에 값이 통째로
// 빠진 자리가 생기지 않게 한다.
func dashIfEmpty(value string) string {
	if strings.TrimSpace(value) == "" {
		return "-"
	}
	return value
}
