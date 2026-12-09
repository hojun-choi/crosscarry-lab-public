package binance

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/url"
	"strconv"
	"time"
)

// PURE Binance signed-request preparation helpers. This file provides the
// deterministic signing / server-time pieces as a neutral leaf component:
//
//   - It computes HMAC-SHA256 signatures, builds the canonical pre-signature
//     query payload, and represents the signed-request timestamp / recvWindow /
//     server-time offset — as DATA the caller will eventually act on, not as
//     runtime behavior this package performs itself.
//   - It imports only the standard library (crypto/time/url). It does NOT import
//     app, runtime, Redis, server, or env/config code.
//   - It performs NO I/O: no network call, no Binance server-time (/api/v3/time,
//     /fapi/v1/time) call, no `.env` read, no process-environment read, no
//     credential-file read. The signing secret is ALWAYS an explicit argument;
//     it is never sourced implicitly.
//   - It does NOT relax the runtime fail-closed boundary. Client.Do / DoJSON
//     still reject a Signed spec with ErrSigningNotImplemented (request.go) and a
//     Mutation spec with ErrMutationNotSupported.
//
// Design note (server-time): a signed request must carry a `timestamp` within
// recvWindow of Binance server time. SignedClock does not perform the sync itself;
// it REPRESENTS the result of one — a drift offset — so callers can supply the
// offset from a single drift-corrected clock without rewriting these helpers.

// Signing-helper validation errors. They guard the PURE helpers only; they do
// not touch the runtime fail-closed sentinels (ErrSigningNotImplemented /
// ErrMutationNotSupported) which remain the runtime boundary in request.go.
var (
	// ErrEmptySecret is returned when a signing call is given an empty secret.
	// The secret must be supplied explicitly by the caller; the helper never
	// falls back to an env var, file, or default.
	ErrEmptySecret = errors.New("binancehttp: signing secret is empty")

	// ErrEmptyPayload is returned when a raw-payload signing call is given an
	// empty payload (a signed Binance request always carries at least timestamp).
	ErrEmptyPayload = errors.New("binancehttp: signing payload is empty")

	// ErrInvalidTimestamp is returned when a signed-request timestamp is not a
	// positive Unix-millisecond value.
	ErrInvalidTimestamp = errors.New("binancehttp: signed request timestamp must be positive")

	// ErrInvalidRecvWindow is returned when a recvWindow is negative, below one
	// millisecond, or above MaxRecvWindow (Binance's documented 60000ms ceiling).
	ErrInvalidRecvWindow = errors.New("binancehttp: recvWindow out of range (0 < recvWindow <= 60s)")

	// ErrReservedParam is returned when the caller's query already contains a
	// parameter this helper owns (timestamp / recvWindow / signature). The helper
	// refuses rather than silently producing a duplicate-keyed, mis-signed query.
	ErrReservedParam = errors.New("binancehttp: query contains a reserved signed-request parameter")
)

const (
	// DefaultRecvWindow is a conservative recvWindow a caller MAY opt into; it is
	// used only by these pure helpers when explicitly passed. Binance's own
	// default is 5000ms when recvWindow is omitted.
	DefaultRecvWindow = 5000 * time.Millisecond

	// MaxRecvWindow is Binance's documented recvWindow ceiling (60000ms). A larger
	// value is rejected with ErrInvalidRecvWindow.
	MaxRecvWindow = 60000 * time.Millisecond
)

// Reserved signed-request parameter names this helper owns and appends. They are
// matched case-sensitively because Binance query parameters are case-sensitive.
const (
	paramTimestamp  = "timestamp"
	paramRecvWindow = "recvWindow"
	paramSignature  = "signature"
)

// SignHMACSHA256 computes the Binance-compatible HMAC-SHA256 signature of payload
// keyed by secret, returned as lowercase hex. It is the signing primitive every
// other helper here delegates to.
//
// Pure and deterministic: identical (secret, payload) always yield identical
// output. The secret is an explicit argument — never read from env, files, or a
// package default — and no I/O or network access occurs.
func SignHMACSHA256(secret []byte, payload string) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// SignedQuery is the result of preparing a signed query. It exposes both the
// exact pre-signature bytes that were signed and the final query so future
// wiring can match an endpoint's exact behavior. It is a pure value type.
type SignedQuery struct {
	// Payload is the canonical pre-signature query string — the EXACT bytes that
	// were signed (sorted, url-encoded parameters including timestamp and any
	// recvWindow), WITHOUT the trailing signature parameter.
	Payload string
	// Signature is the lowercase-hex HMAC-SHA256 of Payload.
	Signature string
	// Encoded is the full query string to place after "?": Payload with
	// "&signature=<hex>" appended. The signature is always last and is never
	// itself part of the signed payload.
	Encoded string
}

// SignRawQuery signs an explicit, already-canonical query payload and appends the
// signature. Use this when the caller has built the exact bytes to sign and
// wants the helper to match that string verbatim (the conservative design: sign
// an explicit raw payload, do not re-canonicalize it).
//
// Pure: secret is explicit; no env/file/network access. An empty secret or empty
// payload is rejected.
func SignRawQuery(secret []byte, payload string) (SignedQuery, error) {
	if len(secret) == 0 {
		return SignedQuery{}, ErrEmptySecret
	}
	if payload == "" {
		return SignedQuery{}, ErrEmptyPayload
	}
	sig := SignHMACSHA256(secret, payload)
	return SignedQuery{
		Payload:   payload,
		Signature: sig,
		Encoded:   payload + "&" + paramSignature + "=" + sig,
	}, nil
}

// SignRequest is the structured input to PrepareSignedQuery. It carries no
// behavior and no credentials; the secret is passed separately and explicitly.
type SignRequest struct {
	// Query is the caller's existing parameters (may be nil or empty). It is
	// never mutated — the helper copies it before appending. It must not already
	// contain a reserved parameter (timestamp / recvWindow / signature).
	Query url.Values
	// Timestamp is the signed-request timestamp in Unix milliseconds, appended as
	// the "timestamp" parameter. It must be positive (see SignedClock).
	Timestamp int64
	// RecvWindow, when > 0, is appended as the "recvWindow" parameter in
	// milliseconds. Zero omits it entirely (Binance then applies its own 5000ms
	// default). A value below 1ms or above MaxRecvWindow is rejected.
	RecvWindow time.Duration
}

// PrepareSignedQuery builds the signed query for a structured signed request. It
// (1) copies req.Query (never mutating the caller's map), (2) appends the
// mandatory timestamp and the optional recvWindow, (3) canonically encodes the
// parameters (url.Values.Encode sorts keys and escapes values) into the
// pre-signature payload, then (4) delegates to SignRawQuery to sign that payload
// and append "&signature=<hex>".
//
// Pure: secret is explicit; no env/file/network access; deterministic for a
// fixed (secret, req). It constructs DATA only and issues no request — the
// runtime signed-request path stays fail-closed in request.go.
func PrepareSignedQuery(secret []byte, req SignRequest) (SignedQuery, error) {
	if len(secret) == 0 {
		return SignedQuery{}, ErrEmptySecret
	}
	if req.Timestamp <= 0 {
		return SignedQuery{}, ErrInvalidTimestamp
	}
	for key := range req.Query {
		if key == paramTimestamp || key == paramRecvWindow || key == paramSignature {
			return SignedQuery{}, ErrReservedParam
		}
	}

	values := cloneValues(req.Query)
	values.Set(paramTimestamp, strconv.FormatInt(req.Timestamp, 10))

	if req.RecvWindow != 0 {
		ms, err := recvWindowMillis(req.RecvWindow)
		if err != nil {
			return SignedQuery{}, err
		}
		values.Set(paramRecvWindow, strconv.FormatInt(ms, 10))
	}

	return SignRawQuery(secret, values.Encode())
}

// recvWindowMillis validates a recvWindow duration and returns it in whole
// milliseconds. It enforces 1ms ≤ recvWindow ≤ MaxRecvWindow so a positive
// sub-millisecond value can never silently truncate to 0.
func recvWindowMillis(d time.Duration) (int64, error) {
	if d < time.Millisecond || d > MaxRecvWindow {
		return 0, ErrInvalidRecvWindow
	}
	return int64(d / time.Millisecond), nil
}

// cloneValues returns a deep copy of in (with spare capacity for the parameters
// this helper appends), so the caller's url.Values is never mutated.
func cloneValues(in url.Values) url.Values {
	out := make(url.Values, len(in)+2)
	for k, vs := range in {
		cp := make([]string, len(vs))
		copy(cp, vs)
		out[k] = cp
	}
	return out
}

// SignedClock produces drift-corrected timestamps for signed requests. It wraps
// an injected Clock (so tests are deterministic) and an optional server-time
// offset that REPRESENTS the result of a prior server-time sync. It does NOT
// perform the sync or call any Binance /time endpoint.
//
// The offset is (serverTime - localTime): a positive offset means the local
// clock is behind Binance, so it is ADDED to local time to approximate server
// time. It is a pure value computed elsewhere and supplied here.
type SignedClock struct {
	clock  Clock
	offset time.Duration
}

// NewSignedClock builds a SignedClock from an injected clock and a server-time
// offset. A nil clock defaults to time.Now. The offset may be zero (no
// correction) or negative (local clock ahead of server). No I/O occurs.
func NewSignedClock(clock Clock, offset time.Duration) *SignedClock {
	if clock == nil {
		clock = time.Now
	}
	return &SignedClock{clock: clock, offset: offset}
}

// Offset returns the configured server-time offset (serverTime - localTime).
func (s *SignedClock) Offset() time.Duration {
	return s.offset
}

// Now returns the offset-adjusted current time (an approximation of Binance
// server time) without any network call.
func (s *SignedClock) Now() time.Time {
	return s.clock().Add(s.offset)
}

// TimestampMillis returns the offset-adjusted current time as a Unix-millisecond
// value, suitable for the signed-request "timestamp" parameter.
func (s *SignedClock) TimestampMillis() int64 {
	return s.Now().UnixMilli()
}
