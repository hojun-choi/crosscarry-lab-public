// scopelimiter.go — 축 분류, 응답 해석기, 유한 쿨다운 등록부.
// 거래소별 축과 공식 문서 근거는 doc.go 참고.
package scopelimiter

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Class is the rate-limit ownership axis (verified against the official docs).
type Class string

const (
	// ClassIP is the per-IP request-weight / IP-ban axis (Binance
	// X-MBX-USED-WEIGHT + 429/418, Bybit HTTP 403, OKX public, HL 1200/min).
	ClassIP Class = "ip"
	// ClassAccountOrder is the per-account ORDER-count axis (Binance
	// X-MBX-ORDER-COUNT + -1015, OKX 50061 sub-account order rate).
	ClassAccountOrder Class = "account_order"
	// ClassAccount is the per-account/UID general private-request axis (Bybit
	// UID X-Bapi-Limit + 10006, OKX 50011).
	ClassAccount Class = "account"
	// ClassAddress is the Hyperliquid per-address budget axis.
	ClassAddress Class = "address"
)

// Scope names one rate-limit ownership cell: venue + axis + the identity on that
// axis (a credential/subaccount hash, an HL address, or "" for a shared IP).
type Scope struct {
	Venue    string
	Class    Class
	Identity string
}

// Key is the registry key. Distinct venue/class/identity => distinct cell, so a
// cooldown on one account/IP/address never blocks another.
func (s Scope) Key() string { return s.Venue + "|" + string(s.Class) + "|" + s.Identity }

// Official finite cooldown floors/defaults (from the verified contracts). All
// are FINITE; Observe* extends monotonically and never latches unbounded.
const (
	// binance418Min: Binance IP bans start at 2 minutes (418).
	binance418Min = 2 * time.Minute
	// rateLimitFloor: the shared 60s floor for a rate-limit (429/-1015/10006/
	// 50011/50061) that carries no explicit reset timing.
	rateLimitFloor = 60 * time.Second
	// bybitIPFloor: Bybit HTTP 403 "access too frequent" -> wait >= 10 minutes.
	bybitIPFloor = 10 * time.Minute
	// hlThrottleFloor: Hyperliquid address throttle is 1 request / 10s.
	hlThrottleFloor = 10 * time.Second
)

type cooldownState struct {
	until  time.Time
	reason string
}

// Limiter is the process-scoped per-scope finite cooldown registry.
type Limiter struct {
	mu        sync.Mutex
	now       func() time.Time
	cooldowns map[string]cooldownState
}

// NewLimiter builds a limiter over the injected clock (nil = time.Now UTC).
func NewLimiter(now func() time.Time) *Limiter {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &Limiter{now: now, cooldowns: map[string]cooldownState{}}
}

// Trip arms (or monotonically extends) a finite cooldown on scope until the
// given deadline. It never shortens an existing longer cooldown and never
// latches unbounded (the caller always passes a concrete finite deadline).
func (l *Limiter) Trip(scope Scope, until time.Time, reason string) {
	until = until.UTC()
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.cooldowns[scope.Key()]
	if ok && !until.After(cur.until) {
		return
	}
	l.cooldowns[scope.Key()] = cooldownState{until: until, reason: reason}
}

// Active reports whether scope is currently in cooldown (and the reason).
func (l *Limiter) Active(scope Scope) (bool, string) {
	remaining, reason := l.Remaining(scope)
	return remaining > 0, reason
}

// Remaining reports the exact finite wait left on one scope. It is the bridge
// proactive request schedulers use to honor the same response-driven cooldown
// registry as command admission.
func (l *Limiter) Remaining(scope Scope) (time.Duration, string) {
	now := l.now().UTC()
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.cooldowns[scope.Key()]
	if !ok {
		return 0, ""
	}
	if !now.Before(cur.until) {
		delete(l.cooldowns, scope.Key()) // auto-clear on expiry
		return 0, ""
	}
	return cur.until.Sub(now), cur.reason
}

// Clear reports whether EVERY given scope is admission-clear. It returns false
// with the first active scope's reason. An empty scope list is clear. This is
// what the hedge control evidence consults for a record's venue+identity: it
// passes only the scopes relevant to that record, so an unrelated venue/IP/
// address cooldown never blocks it.
func (l *Limiter) Clear(scopes ...Scope) (bool, string) {
	for _, s := range scopes {
		if active, reason := l.Active(s); active {
			return false, s.Key() + ":" + reason
		}
	}
	return true, ""
}

// ---- venue Observe parsers (official-verified) --------------------------------

// ObserveBinance trips the right Binance USD-M scope from a response. accountID
// is the account identity (credential hash) for the order-count axis; ipID is
// "" (shared IP). errCode is the venue error code (0 = none), e.g. -1015.
func (l *Limiter) ObserveBinance(venue, accountID string, status int, header http.Header, errCode int) {
	now := l.now().UTC()
	// -1015 "too many new orders" is ACCOUNT order-count scoped.
	if errCode == -1015 {
		until := now.Add(retryAfterOr(header, now, rateLimitFloor))
		l.Trip(Scope{Venue: venue, Class: ClassAccountOrder, Identity: accountID}, until, "binance_-1015_too_many_orders")
		return
	}
	switch status {
	case http.StatusTeapot: // 418 IP ban, min 2 minutes, honor Retry-After
		d := retryAfterOr(header, now, binance418Min)
		if d < binance418Min {
			d = binance418Min
		}
		l.Trip(Scope{Venue: venue, Class: ClassIP}, now.Add(d), "binance_418_ip_ban")
	case http.StatusTooManyRequests: // 429 IP request-weight breach
		l.Trip(Scope{Venue: venue, Class: ClassIP}, now.Add(retryAfterOr(header, now, rateLimitFloor)), "binance_429_ip_weight")
	}
}

// ObserveBybit trips the right Bybit scope. accountID is the UID identity for
// the per-UID axis; retCode 10006 is the UID rate limit; HTTP 403 is the IP
// limit. resetMs is X-Bapi-Limit-Reset-Timestamp (0 = absent).
func (l *Limiter) ObserveBybit(venue, accountID string, status, retCode int, header http.Header) {
	now := l.now().UTC()
	if retCode == 10006 { // "Too many visits!" — UID rate limit
		until := now.Add(rateLimitFloor)
		if resetMs := bybitResetMs(header); resetMs > 0 {
			if reset := time.UnixMilli(resetMs).UTC(); reset.After(now) {
				until = reset
			}
		}
		l.Trip(Scope{Venue: venue, Class: ClassAccount, Identity: accountID}, until, "bybit_10006_uid_rate_limit")
		return
	}
	if status == http.StatusForbidden { // IP "access too frequent" — >= 10 min
		l.Trip(Scope{Venue: venue, Class: ClassIP}, now.Add(bybitIPFloor), "bybit_403_ip_rate_limit")
	}
}

// ObserveOKX trips the right OKX scope. accountID is the User-ID identity;
// 50011 general rate limit and 50061 sub-account order rate are per-User-ID.
func (l *Limiter) ObserveOKX(venue, accountID string, errCode int) {
	now := l.now().UTC()
	switch errCode {
	case 50011:
		l.Trip(Scope{Venue: venue, Class: ClassAccount, Identity: accountID}, now.Add(rateLimitFloor), "okx_50011_rate_limit")
	case 50061:
		l.Trip(Scope{Venue: venue, Class: ClassAccountOrder, Identity: accountID}, now.Add(rateLimitFloor), "okx_50061_suback_order_rate")
	}
}

// ObserveHyperliquidThrottle arms the per-address throttle (1 request / 10s)
// when Hyperliquid reports the address rate-limited. addressID is the HL address.
func (l *Limiter) ObserveHyperliquidThrottle(venue, addressID string) {
	now := l.now().UTC()
	l.Trip(Scope{Venue: venue, Class: ClassAddress, Identity: addressID}, now.Add(hlThrottleFloor), "hyperliquid_address_throttled")
}

// retryAfterOr returns the Retry-After duration if present and positive, else
// the fallback.
func retryAfterOr(header http.Header, now time.Time, fallback time.Duration) time.Duration {
	if header == nil {
		return fallback
	}
	ra := strings.TrimSpace(header.Get("Retry-After"))
	if seconds, err := strconv.Atoi(ra); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(ra); err == nil && at.After(now) {
		return at.Sub(now)
	}
	return fallback
}

func bybitResetMs(header http.Header) int64 {
	if header == nil {
		return 0
	}
	ms, err := strconv.ParseInt(strings.TrimSpace(header.Get("X-Bapi-Limit-Reset-Timestamp")), 10, 64)
	if err != nil {
		return 0
	}
	return ms
}
