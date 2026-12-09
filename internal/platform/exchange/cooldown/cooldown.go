// cooldown.go — 유한 쿨다운의 상태와 기한 계산.
// 패키지 설명은 doc.go 참고.
package cooldown

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	ExchangeUpbit   = "upbit"
	ExchangeBithumb = "bithumb"
	ExchangeBinance = "binance"

	// MinCooldown preserves the pre-existing 429 floor. Venue-specific timed
	// ban policies may use an exact documented duration instead.
	MinCooldown = 60 * time.Second
	// UpbitMalformed418Fallback is the plan-authorized fail-closed duration
	// when an Upbit 418 does not carry usable timing.
	UpbitMalformed418Fallback = 24 * time.Hour
	// BinanceMinimumIPBan is Binance's documented shortest automatic IP ban.
	BinanceMinimumIPBan = 2 * time.Minute
	// BithumbDocumentedBlockCooldown is the finite venue-wide cooldown a
	// documented Bithumb blocked response arms (a conservative default). Every
	// further documented-block response RE-ARMS it (TripTimed extends
	// monotonically), so a genuinely persistent block keeps the venue quiet
	// without ever becoming unbounded; expiry auto-re-admits without restart.
	BithumbDocumentedBlockCooldown = 30 * time.Minute
)

type Mode string

const (
	ModeTimed Mode = "timed"
	// ModeRecovered is an OBSERVATION-ONLY marker: the Gate reports it to the
	// observer exactly once when an expired timed cooldown is cleared at the
	// next admission check. It is never stored as venue state.
	ModeRecovered Mode = "recovered"
)

// State is the non-secret observable admission state for one venue/IP scope.
// Every stored state is FINITE (ModeTimed with a concrete BanUntil) since the
// latch retirement.
type State struct {
	Venue         string
	Mode          Mode
	Reason        string
	ObservedAt    time.Time
	BanUntil      time.Time
	StatusCode    int
	ResponseClass string
	CorrelationID string
}

func (s State) Active(now time.Time) bool {
	return s.Mode == ModeTimed && now.Before(s.BanUntil)
}

// CooldownError is returned before network I/O while admission is blocked.
type CooldownError struct {
	Exchange      string
	Until         time.Time
	StatusCode    int
	Trigger       string
	Mode          Mode
	CorrelationID string
}

func (e *CooldownError) Error() string {
	return fmt.Sprintf("%s REST cooldown active until %s (status=%d trigger=%s correlation=%s)",
		e.Exchange, e.Until.Format(time.RFC3339), e.StatusCode, e.Trigger, e.CorrelationID)
}

// Gate contains independent per-venue states. It creates no timers or
// goroutines; timed expiry is evaluated against the injected clock at
// admission, and the FIRST admission check that observes an expired cooldown
// clears it and reports a single ModeRecovered observation (the explicit
// recovery evidence the contract requires).
type Gate struct {
	mu        sync.Mutex
	now       func() time.Time
	states    map[string]State
	admission map[string]chan struct{}
	observer  func(State)
	seq       atomic.Uint64
}

func NewGate(now func() time.Time) *Gate {
	if now == nil {
		now = time.Now
	}
	return &Gate{now: now, states: make(map[string]State), admission: make(map[string]chan struct{})}
}

func (g *Gate) SetObserver(observer func(State)) {
	g.mu.Lock()
	g.observer = observer
	g.mu.Unlock()
}

// Check evaluates the venue's admission state. An expired timed cooldown is
// cleared HERE (auto-re-admission without restart) and reported to the
// observer exactly once as a ModeRecovered observation — concurrent checks
// race on the delete under g.mu, so only one caller emits it.
func (g *Gate) Check(venue string) error {
	g.mu.Lock()
	state, exists := g.states[venue]
	now := g.now().UTC()
	var recovered *State
	var observer func(State)
	if exists && !state.Active(now) {
		delete(g.states, venue)
		r := state
		r.Mode = ModeRecovered
		r.ObservedAt = now
		recovered = &r
		observer = g.observer
	}
	g.mu.Unlock()
	if recovered != nil {
		log.Printf("[cooldown] venue=%s mode=recovered reason=%q cooldown_started=%s expired=%s status=%d correlation=%s",
			recovered.Venue, recovered.Reason, state.ObservedAt.Format(time.RFC3339Nano), recovered.BanUntil.Format(time.RFC3339Nano), recovered.StatusCode, recovered.CorrelationID)
		if observer != nil {
			observer(*recovered)
		}
		return nil
	}
	if !state.Active(now) {
		return nil
	}
	return &CooldownError{
		Exchange: venue, Until: state.BanUntil, StatusCode: state.StatusCode,
		Trigger: state.Reason, Mode: state.Mode, CorrelationID: state.CorrelationID,
	}
}

// admissionSlot returns the venue's single-token admission semaphore.
func (g *Gate) admissionSlot(venue string) chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	slot := g.admission[venue]
	if slot == nil {
		slot = make(chan struct{}, 1)
		slot <- struct{}{}
		g.admission[venue] = slot
	}
	return slot
}

// BeginExclusiveAdmission serializes one venue's request boundary so a
// blocked response is classified before any later caller can pass the
// pre-I/O check (classify-before-next-attempt — kept from the pre-B1 design;
// it is serialization, not cooldown). Unrelated venues use different slots.
// The release func is idempotent.
func (g *Gate) BeginExclusiveAdmission(venue string) (func(), error) {
	slot := g.admissionSlot(venue)
	<-slot
	return g.finishAdmission(venue, slot)
}

// BeginExclusiveAdmissionContext is the cancellation-aware variant: a caller
// waiting behind an in-flight request joins cleanly when its ctx ends
func (g *Gate) BeginExclusiveAdmissionContext(ctx context.Context, venue string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	slot := g.admissionSlot(venue)
	select {
	case <-slot:
	case <-ctx.Done():
		return func() {}, ctx.Err()
	}
	return g.finishAdmission(venue, slot)
}

func (g *Gate) finishAdmission(venue string, slot chan struct{}) (func(), error) {
	if err := g.Check(venue); err != nil {
		slot <- struct{}{}
		return func() {}, err
	}
	var once sync.Once
	return func() { once.Do(func() { slot <- struct{}{} }) }, nil
}

// TripTimed extends the absolute deadline and never shortens an existing ban.
func (g *Gate) TripTimed(venue string, until time.Time, status int, reason, responseClass, correlation string) State {
	now := g.now().UTC()
	until = until.UTC()
	if correlation == "" {
		correlation = g.nextCorrelation(venue, now)
	}
	candidate := State{
		Venue: venue, Mode: ModeTimed, Reason: nonEmpty(reason, "cooldown-triggered"),
		ObservedAt: now, BanUntil: until, StatusCode: status,
		ResponseClass: responseClass, CorrelationID: correlation,
	}
	g.mu.Lock()
	previous := g.states[venue]
	changed := until.After(previous.BanUntil)
	if changed {
		g.states[venue] = candidate
	} else {
		candidate = previous
	}
	observer := g.observer
	g.mu.Unlock()
	if changed {
		log.Printf("[cooldown] venue=%s mode=timed reason=%q observed_at=%s ban_until=%s status=%d class=%s correlation=%s",
			candidate.Venue, candidate.Reason, candidate.ObservedAt.Format(time.RFC3339Nano), candidate.BanUntil.Format(time.RFC3339Nano), candidate.StatusCode, candidate.ResponseClass, candidate.CorrelationID)
		if observer != nil {
			observer(candidate)
		}
	}
	return candidate
}

// TripBithumbVenueWide arms (or RE-ARMS) the finite venue-wide Bithumb
// cooldown for a PROVEN IP-wide restriction (a BithumbCooldownReason class or
// the notice monitor's blocking-page/429 observations). Every call extends
// the deadline to now+BithumbDocumentedBlockCooldown (TripTimed's monotonic
// extension), so repeats keep the venue quiet without ever becoming
// unbounded; expiry auto-re-admits every Bithumb owner without restart.
func (g *Gate) TripBithumbVenueWide(status int, reason, responseClass string) State {
	until := g.now().UTC().Add(BithumbDocumentedBlockCooldown)
	return g.TripTimed(ExchangeBithumb, until, status, reason, responseClass, "")
}

func (g *Gate) State(venue string) State {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.states[venue]
}

func (g *Gate) ResetForTest(venue string) {
	g.mu.Lock()
	delete(g.states, venue)
	g.mu.Unlock()
}

func (g *Gate) nextCorrelation(venue string, now time.Time) string {
	return fmt.Sprintf("cooldown-%s-%d-%d", venue, now.UnixNano(), g.seq.Add(1))
}

var defaultGate = NewGate(nil)
var defaultGateMu sync.RWMutex

func activeDefaultGate() *Gate {
	defaultGateMu.RLock()
	g := defaultGate
	defaultGateMu.RUnlock()
	return g
}

func CheckCooldown(exchange string) error { return activeDefaultGate().Check(exchange) }

func BeginExclusiveAdmission(exchange string) (func(), error) {
	return activeDefaultGate().BeginExclusiveAdmission(exchange)
}

func BeginExclusiveAdmissionContext(ctx context.Context, exchange string) (func(), error) {
	return activeDefaultGate().BeginExclusiveAdmissionContext(ctx, exchange)
}

func TriggerTimedUntil(exchange string, until time.Time, status int, reason, responseClass, correlation string) State {
	return activeDefaultGate().TripTimed(exchange, until, status, reason, responseClass, correlation)
}

func TripBithumbVenueWide(status int, reason, responseClass string) State {
	return activeDefaultGate().TripBithumbVenueWide(status, reason, responseClass)
}

// TriggerCooldown preserves the prior duration API and 60-second floor.
func TriggerCooldown(exchange string, d time.Duration, statusCode int, trigger string) {
	if d < MinCooldown {
		d = MinCooldown
	}
	g := activeDefaultGate()
	g.TripTimed(exchange, g.now().UTC().Add(d), statusCode, trigger, "legacy-duration", "")
}

func SetObserver(observer func(State))   { activeDefaultGate().SetObserver(observer) }
func CurrentState(exchange string) State { return activeDefaultGate().State(exchange) }
func ResetForTest(exchange string)       { activeDefaultGate().ResetForTest(exchange) }
func Now() time.Time                     { return activeDefaultGate().now().UTC() }

// SwapDefaultForTest installs an isolated process owner and returns a restore
// function. It is only a deterministic test seam.
func SwapDefaultForTest(g *Gate) func() {
	if g == nil {
		g = NewGate(nil)
	}
	defaultGateMu.Lock()
	previous := defaultGate
	defaultGate = g
	defaultGateMu.Unlock()
	return func() {
		defaultGateMu.Lock()
		defaultGate = previous
		defaultGateMu.Unlock()
	}
}

func CooldownFrom(resp *http.Response, _ int) time.Duration {
	d := ParseRetryAfter(resp, time.Now().UTC())
	if d < MinCooldown {
		return MinCooldown
	}
	return d
}

func ParseRetryAfter(resp *http.Response, now time.Time) time.Duration {
	if resp == nil {
		return 0
	}
	ra := strings.TrimSpace(resp.Header.Get("Retry-After"))
	if seconds, err := strconv.Atoi(ra); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(ra); err == nil && at.After(now) {
		return at.Sub(now)
	}
	return 0
}

func ShouldTriggerUpbitCooldown(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusTeapot
}

// UpbitBanUntil applies the current official 418 contract: Retry-After or a
// duration in the error message. Missing/malformed timing fails closed for 24h.
func UpbitBanUntil(now time.Time, resp *http.Response, body []byte) (time.Time, string) {
	if d := ParseRetryAfter(resp, now); d > 0 {
		return now.Add(d), "upbit-418-retry-after"
	}
	if d := durationFromJSONOrText(body); d > 0 {
		return now.Add(d), "upbit-418-error-message-duration"
	}
	if deadline := absoluteTimeFromJSONOrText(body); deadline.After(now) {
		return deadline, "upbit-418-error-message-deadline"
	}
	return now.Add(UpbitMalformed418Fallback), "upbit-418-malformed-timing-fail-closed"
}

func ShouldTriggerBinanceCooldown(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusTeapot || status == http.StatusForbidden
}

// BinanceBanUntil computes the response deadline. A 418 is always at least
// two minutes and honors longer Retry-After or -1003 "banned until" timing.
func BinanceBanUntil(now time.Time, header http.Header, body []byte, status int, fallback time.Duration) (time.Time, string) {
	if fallback <= 0 {
		fallback = 10 * time.Second
	}
	deadline := now.Add(fallback)
	reason := "binance rate-limit fallback"
	if header != nil {
		resp := &http.Response{Header: header}
		if d := ParseRetryAfter(resp, now); d > 0 {
			deadline = now.Add(d)
			reason = "binance Retry-After"
		}
	}
	if parsed := binanceBannedUntil(body); parsed.After(deadline) {
		deadline = parsed
		reason = "binance -1003 banned-until"
	}
	if status == http.StatusTeapot {
		minimum := now.Add(BinanceMinimumIPBan)
		if deadline.Before(minimum) {
			deadline = minimum
			reason = "binance 418 documented two-minute minimum"
		}
	}
	return deadline.UTC(), reason
}

var bannedUntilPattern = regexp.MustCompile(`(?i)banned\s+until\s+(\d{10,16})`)

func binanceBannedUntil(body []byte) time.Time {
	match := bannedUntilPattern.FindSubmatch(body)
	if len(match) != 2 {
		return time.Time{}
	}
	n, err := strconv.ParseInt(string(match[1]), 10, 64)
	if err != nil {
		return time.Time{}
	}
	if n > 9_999_999_999 {
		return time.UnixMilli(n).UTC()
	}
	return time.Unix(n, 0).UTC()
}

func ShouldTriggerBithumbCooldown(status int, body []byte) bool {
	ok, _ := BithumbCooldownReason(status, body)
	return ok
}

// BithumbCooldownReason is the sole classifier for documented production
// blocked responses. Generic database, parameter, and "try later" failures do
// not latch the process.
func BithumbCooldownReason(status int, body []byte) (bool, string) {
	if status == http.StatusTooManyRequests {
		return true, "http-429"
	}
	type envelope struct {
		Status  string `json:"status"`
		Message string `json:"message"`
		Error   struct {
			Name    string `json:"name"`
			Message string `json:"message"`
		} `json:"error"`
	}
	var decoded envelope
	_ = json.Unmarshal(body, &decoded)
	message := strings.ToLower(strings.TrimSpace(strings.Join([]string{
		decoded.Message, decoded.Error.Name, decoded.Error.Message,
	}, " ")))
	if message == "" {
		message = strings.ToLower(strings.TrimSpace(string(body)))
	}
	blockedPhrases := []string{
		"too many connections",
		"please try again",
		"특정 ip 차단",
		"접속 차단된 ip입니다",
		"접속 차단된 사용자 입니다",
		"휴대폰 차단된 사용자 입니다",
	}
	for _, phrase := range blockedPhrases {
		if decoded.Status == "5600" && strings.Contains(message, phrase) {
			return true, "documented-blocked-" + strings.ReplaceAll(phrase, " ", "-")
		}
	}
	return false, ""
}

var durationToken = regexp.MustCompile(`(?i)(\d+)\s*(hours?|hrs?|minutes?|mins?|seconds?|secs?|시간|분|초)`)
var absoluteTimeToken = regexp.MustCompile(`(?i)(?:blocked|banned|retry|차단|해제)[^\d]{0,24}(\d{10,16})`)
var rfc3339Token = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})`)

func durationFromJSONOrText(body []byte) time.Duration {
	var envelope struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
	}
	text := string(body)
	if json.Unmarshal(body, &envelope) == nil {
		text = strings.TrimSpace(envelope.Error.Message + " " + envelope.Message)
	}
	var total time.Duration
	for _, match := range durationToken.FindAllStringSubmatch(text, -1) {
		n, err := strconv.Atoi(match[1])
		if err != nil || n <= 0 {
			continue
		}
		switch strings.ToLower(match[2]) {
		case "hour", "hours", "hr", "hrs", "시간":
			total += time.Duration(n) * time.Hour
		case "minute", "minutes", "min", "mins", "분":
			total += time.Duration(n) * time.Minute
		default:
			total += time.Duration(n) * time.Second
		}
	}
	return total
}

func absoluteTimeFromJSONOrText(body []byte) time.Time {
	text := string(body)
	if match := absoluteTimeToken.FindStringSubmatch(text); len(match) == 2 {
		if n, err := strconv.ParseInt(match[1], 10, 64); err == nil {
			if n > 9_999_999_999 {
				return time.UnixMilli(n).UTC()
			}
			return time.Unix(n, 0).UTC()
		}
	}
	if token := rfc3339Token.FindString(text); token != "" {
		if at, err := time.Parse(time.RFC3339Nano, token); err == nil {
			return at.UTC()
		}
	}
	return time.Time{}
}

func nonEmpty(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}
