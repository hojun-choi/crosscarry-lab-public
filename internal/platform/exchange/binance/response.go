package binance

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/privateerror"
)

// ResponseClass is the helper's internal classification of a response, derived
// from the HTTP status and the Binance error code. The error code takes
// precedence over the status when both are present, because Binance returns the
// same status (e.g. 429/400) for several distinct conditions.
type ResponseClass uint8

const (
	// ClassOK — 2xx success.
	ClassOK ResponseClass = iota
	// ClassRateLimited — request-weight / rate-limit exceeded (HTTP 429 or code -1003).
	ClassRateLimited
	// ClassIPBanned — HTTP 418, IP auto-ban after ignoring 429 (escalates 2min→3d).
	ClassIPBanned
	// ClassWAFForbidden — HTTP 403, WAF / forbidden; treated as a conservative
	// cooldown because it can signal either rate abuse or a security block.
	ClassWAFForbidden
	// ClassOrderLimited — order-count / order-rate limit (code -1015).
	ClassOrderLimited
	// ClassServerOverloaded — futures overload, reduce concurrency (code -1008).
	ClassServerOverloaded
	// ClassServerError — 5xx / 503-style retryable server error (use backoff).
	ClassServerError
	// ClassClientError — other non-rate-limit 4xx (e.g. -1121 invalid symbol).
	ClassClientError
	// ClassUnknown — unclassified non-2xx.
	ClassUnknown
)

// WeightHeaders holds the parsed Binance rate-limit response headers. Used-weight
// and order-count are keyed by their interval suffix (e.g. "1M", "10S"); the SAPI
// IP/UID weights are the fixed 1-minute counters.
type WeightHeaders struct {
	// UsedWeight maps interval suffix → value from X-MBX-USED-WEIGHT-(num)(letter).
	UsedWeight map[string]int
	// OrderCount maps interval suffix → value from X-MBX-ORDER-COUNT-(num)(letter).
	OrderCount map[string]int

	// SAPIUsedIPWeight1M is X-SAPI-USED-IP-WEIGHT-1M; SAPIUsedIPPresent guards it.
	SAPIUsedIPWeight1M int
	SAPIUsedIPPresent  bool
	// SAPIUsedUIDWeight1M is X-SAPI-USED-UID-WEIGHT-1M; SAPIUsedUIDPresent guards it.
	SAPIUsedUIDWeight1M int
	SAPIUsedUIDPresent  bool
}

// Result is the explicit, inspectable outcome of a request. For non-2xx
// responses Do also returns an *APIError, but Result carries the full detail
// (classification, cooldown signal, parsed headers) the caller acts on.
type Result struct {
	// StatusCode is the HTTP status.
	StatusCode int
	// Body is the full (bounded) response body on success; nil for non-2xx.
	Body []byte
	// BodySnippet is a bounded diagnostic snippet of a non-2xx body.
	BodySnippet string

	// BinanceCode / BinanceMsg are the parsed {"code","msg"} envelope (0 / "" if absent).
	BinanceCode int
	BinanceMsg  string

	// Weights are the parsed rate-limit headers.
	Weights WeightHeaders

	// Class is the helper's classification of the response.
	Class ResponseClass

	// ShouldCooldown is true when the caller should back off this request's
	// weight pool before retrying.
	ShouldCooldown bool
	// CooldownReason is a short human-readable reason for the cooldown.
	CooldownReason string
	// Retryable is true for transient server errors (5xx) that warrant a
	// backoff-and-retry rather than a rate-limit cooldown.
	Retryable bool

	// RetryAfter is the parsed Retry-After duration (0 if absent or unparseable).
	RetryAfter time.Duration
	// RetryAfterPresent reports whether a Retry-After header was present.
	RetryAfterPresent bool
	// RetryAfterMissingFallbackRequired is true when a cooldown is warranted but
	// no Retry-After header was supplied, so the conservative fallback must be
	// used (Retry-After is not guaranteed on every 418/429).
	RetryAfterMissingFallbackRequired bool
}

// CooldownDuration returns the effective cooldown the caller should apply, or 0
// when no cooldown is warranted. The value is floored at fallbackCooldown (60s),
// so a present-but-short Retry-After still yields at least the floor and a missing
// Retry-After yields exactly the floor.
func (r *Result) CooldownDuration() time.Duration {
	if !r.ShouldCooldown {
		return 0
	}
	if r.RetryAfter < fallbackCooldown {
		return fallbackCooldown
	}
	return r.RetryAfter
}

// APIError is the unified non-2xx error type returned alongside the Result.
type APIError struct {
	StatusCode  int
	Code        int
	Msg         string
	Class       ResponseClass
	BodySnippet string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("binancehttp: status=%d code=%d class=%d msg=%q reason=private_http_rejected",
		e.StatusCode, e.Code, e.Class, e.Msg)
}

func (r *Result) toAPIError() *APIError {
	return &APIError{
		StatusCode:  r.StatusCode,
		Code:        r.BinanceCode,
		Msg:         r.BinanceMsg,
		Class:       r.Class,
		BodySnippet: r.BodySnippet,
	}
}

// classify sets Class plus the cooldown / retry signals on a non-2xx Result.
// Binance error codes are checked before HTTP status because the same status can
// map to several conditions.
func classify(res *Result) {
	switch res.BinanceCode {
	case -1003:
		res.Class = ClassRateLimited
		setCooldown(res, "binance -1003 request weight / rate limit exceeded")
		return
	case -1015:
		res.Class = ClassOrderLimited
		setCooldown(res, "binance -1015 too many orders / order-count limit")
		return
	case -1008:
		res.Class = ClassServerOverloaded
		setCooldown(res, "binance -1008 futures overloaded; back off and reduce concurrency")
		return
	}

	switch {
	case res.StatusCode == http.StatusTeapot: // 418
		res.Class = ClassIPBanned
		setCooldown(res, "binance 418 IP auto-ban")
	case res.StatusCode == http.StatusTooManyRequests: // 429
		res.Class = ClassRateLimited
		setCooldown(res, "binance 429 too many requests")
	case res.StatusCode == http.StatusForbidden: // 403
		res.Class = ClassWAFForbidden
		setCooldown(res, "binance 403 WAF / forbidden (conservative cooldown)")
	case res.StatusCode >= 500:
		res.Class = ClassServerError
		res.Retryable = true
	case res.StatusCode >= 400:
		res.Class = ClassClientError
	default:
		res.Class = ClassUnknown
	}
}

// setCooldown flags the cooldown signal. When no Retry-After header was present,
// it records that the conservative fallback must be used.
func setCooldown(res *Result, reason string) {
	res.ShouldCooldown = true
	res.CooldownReason = reason
	if !res.RetryAfterPresent {
		res.RetryAfterMissingFallbackRequired = true
	}
}

// parseBinanceError extracts the {"code","msg"} envelope from a (possibly
// truncated) body. Missing/unparseable bodies yield (0, "").
func parseBinanceError(body []byte) (code int, msg string) {
	codeText, msg, _ := privateerror.Decode("binance", body)
	if codeText == "" {
		return 0, msg
	}
	code, _ = strconv.Atoi(codeText)
	return code, msg
}

// parseRetryAfter parses the Retry-After header in both the delta-seconds and
// HTTP-date forms, returning the duration and whether the header was present.
func parseRetryAfter(h http.Header) (time.Duration, bool) {
	ra := strings.TrimSpace(h.Get("Retry-After"))
	if ra == "" {
		return 0, false
	}
	if sec, err := strconv.Atoi(ra); err == nil && sec >= 0 {
		return time.Duration(sec) * time.Second, true
	}
	if t, err := http.ParseTime(ra); err == nil {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	// Present but unparseable: report present with zero duration so the caller
	// still applies the fallback floor rather than ignoring it.
	return 0, true
}

// parseWeightHeaders extracts the Binance rate-limit headers. Matching is
// case-insensitive because net/http canonicalizes header keys.
func parseWeightHeaders(h http.Header) WeightHeaders {
	const (
		usedWeightPrefix = "X-MBX-USED-WEIGHT-"
		orderCountPrefix = "X-MBX-ORDER-COUNT-"
		sapiIPKey        = "X-SAPI-USED-IP-WEIGHT-1M"
		sapiUIDKey       = "X-SAPI-USED-UID-WEIGHT-1M"
	)

	var w WeightHeaders
	for key, vals := range h {
		if len(vals) == 0 {
			continue
		}
		up := strings.ToUpper(key)
		val := strings.TrimSpace(vals[0])
		switch {
		case up == sapiIPKey:
			if n, err := strconv.Atoi(val); err == nil {
				w.SAPIUsedIPWeight1M = n
				w.SAPIUsedIPPresent = true
			}
		case up == sapiUIDKey:
			if n, err := strconv.Atoi(val); err == nil {
				w.SAPIUsedUIDWeight1M = n
				w.SAPIUsedUIDPresent = true
			}
		case strings.HasPrefix(up, usedWeightPrefix):
			suffix := up[len(usedWeightPrefix):]
			if n, err := strconv.Atoi(val); err == nil && suffix != "" {
				if w.UsedWeight == nil {
					w.UsedWeight = map[string]int{}
				}
				w.UsedWeight[suffix] = n
			}
		case strings.HasPrefix(up, orderCountPrefix):
			suffix := up[len(orderCountPrefix):]
			if n, err := strconv.Atoi(val); err == nil && suffix != "" {
				if w.OrderCount == nil {
					w.OrderCount = map[string]int{}
				}
				w.OrderCount[suffix] = n
			}
		}
	}
	return w
}

// boundedSnippet renders an already-bounded body, appending a marker when the
// upstream body was longer than the retained snippet.
func boundedSnippet(raw []byte, truncated bool) string {
	_ = truncated
	return privateerror.BodySummary("binance", raw)
}
