package binance

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/exchange/cooldown"
	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/privateerror"
	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/ratelimit"
)

// This file implements the signed and public Binance REST execution path,
// including per-call HMAC signing (signMessage + url.Values.Encode +
// "&signature=").
//
// These methods are independent of Client.Do / DoJSON (which stays fail-closed
// for Signed/Mutation) and of BudgetOwner (observe-only). They return
// (body, status, err): a non-2xx response is NOT turned into an error here, so
// the caller can inspect the status and format its own message.
//
// Cooldown: a single *ratelimit.Cooldown shared by every Binance REST/WS owner is
// checked before I/O and tripped on 429/418/403; 418 uses BinanceBanUntil's
// official two-minute floor plus any longer parsed timing. A process-wide gate is
// used only when no shared cooldown is injected, for isolated callers.
//
// Server time: signed calls take their timestamp from the injected ServerTimeSync
// cache — spot offset for ProductSpot/ProductSAPI, futures offset for
// ProductFutures — instead of fetching /api/v3/time or /fapi/v1/time per request.
// This applies to every signed wrapper. SignedCall still honors a caller-supplied
// "timestamp" param if present, but none of the provided wrappers set it.

// Execution-path sentinel errors (signed/mutation wrappers). They do not touch the
// Do/DoJSON fail-closed sentinels (ErrSigningNotImplemented / ErrMutationNotSupported).
var (
	// ErrMissingCredentials is returned by a signed call when APIKey or APISecret
	// is empty. Signed Binance calls fail closed rather than sending unsigned.
	ErrMissingCredentials = errors.New("binancehttp: signed request requires API key and secret")

	// ErrServerTimeUnavailable is returned by a signed call when no ServerTimeSync
	// was configured (and the caller did not supply an explicit timestamp). The
	// signed-request timestamp must come from the approved server-time cache.
	ErrServerTimeUnavailable = errors.New("binancehttp: signed request requires a ServerTimeSync (or explicit timestamp)")

	// ErrVenueCooldown is wrapped by the typed shared cooldown error. It is
	// distinct from the process-wide gate error used only when an isolated caller
	// omits Config.SharedCooldown.
	ErrVenueCooldown = errors.New("binancehttp: app-owned venue/IP cooldown active")

	// ErrOrderCountLimited marks an ACCOUNT-scoped order-count rate-limit
	// answer (spot/USD-M -1015 on an order placement): the account's new-order
	// budget is exhausted, NOT the IP weight, so it must never trip the
	// venue-wide shared cooldown.
	// Returned only by the order-aware signed path (SignedOrderCall).
	ErrOrderCountLimited = errors.New("binancehttp: account order-count limit reached")
)

// defaultFuturesRecvWindow is the recvWindow (10000ms) applied to a futures
// signed call that does not already carry one.
const defaultFuturesRecvWindow = 10000 * time.Millisecond

// signMessage is the HMAC-SHA256 hex signer used for signed requests.
func (c *Client) signMessage(message string) string {
	return SignHMACSHA256([]byte(c.apiSecret), message)
}

// signedTimestampMillis returns the signed-request timestamp from the server-time
// cache: spot offset for spot/SAPI, futures offset for futures. It does not block
// or perform I/O (atomic read). A nil cache yields ErrServerTimeUnavailable.
func (c *Client) signedTimestampMillis(product Product) (int64, error) {
	if c.serverTime == nil {
		return 0, ErrServerTimeUnavailable
	}
	now := time.Now()
	if product == ProductFutures {
		return c.serverTime.FuturesServerTimeMillis(now), nil
	}
	return c.serverTime.SpotServerTimeMillis(now), nil
}

// PublicCall executes an unsigned Binance request (GET/POST/DELETE) against the
// product host and returns (body, status, err). params are encoded onto the URL
// query.
func (c *Client) PublicCall(ctx context.Context, product Product, method, path string, params url.Values) ([]byte, int, error) {
	target := c.baseURL(product) + path
	if len(params) > 0 {
		target += "?" + params.Encode()
	}
	return c.execute(ctx, product, method, target, "", nil, "")
}

// APIKeyCall executes an apiKey-only (MARKET_DATA, unsigned) request — the
// X-MBX-APIKEY header is set but no signature is appended. Suitable for
// /sapi/v1/margin/allPairs and allAssets.
func (c *Client) APIKeyCall(ctx context.Context, product Product, method, path string, params url.Values) ([]byte, int, error) {
	target := c.baseURL(product) + path
	if len(params) > 0 {
		target += "?" + params.Encode()
	}
	if err := c.admitPrivate(ctx, product, method, path, binancePrivateRequestCostWithParams(product, method, path, params)); err != nil {
		return nil, 0, err
	}
	return c.execute(ctx, product, method, target, c.apiKey, nil, "")
}

// SignedCall executes a signed Binance request and returns (body, status, err).
// For GET/DELETE the signed query (params + timestamp [+recvWindow] + signature)
// is placed on the URL and the body is empty. For POST the signed form is placed
// in the request body (Content-Type x-www-form-urlencoded) with an empty URL
// query — matching Binance's GET-vs-POST signing placement.
//
// Timestamp rule: if params already contains "timestamp" the caller's value is used
// as-is (a generic override seam); otherwise — the case for every ported wrapper —
// it is taken from the ServerTimeSync cache. recvWindow>0 sets the recvWindow param
// when the caller has not already set one.
func (c *Client) SignedCall(ctx context.Context, product Product, method, path string, params url.Values, recvWindow time.Duration) ([]byte, int, error) {
	return c.signedCall(ctx, product, method, path, params, recvWindow, false)
}

// SignedOrderCall is the ORDER-PLACEMENT variant of SignedCall: identical
// signing/transport, but a 429 whose body carries code -1015 (the ACCOUNT-scoped
// order-count limit — USD-M new orders consume zero IP weight) does NOT trip the
// venue-wide shared cooldown. It returns a typed *ratelimit.CooldownError wrapping
// ErrOrderCountLimited whose Until honors the official Retry-After header, for the
// caller's account-scoped backoff. Every other cooldown status (429 IP class,
// 418 ban, 403 WAF) trips the shared owner exactly like SignedCall.
func (c *Client) SignedOrderCall(ctx context.Context, product Product, method, path string, params url.Values, recvWindow time.Duration) ([]byte, int, error) {
	return c.signedCall(ctx, product, method, path, params, recvWindow, true)
}

func (c *Client) signedCall(ctx context.Context, product Product, method, path string, params url.Values, recvWindow time.Duration, orderAware bool) ([]byte, int, error) {
	if c.apiKey == "" || c.apiSecret == "" {
		return nil, 0, ErrMissingCredentials
	}
	if params == nil {
		params = url.Values{}
	}
	if recvWindow > 0 && params.Get("recvWindow") == "" {
		params.Set("recvWindow", strconv.FormatInt(int64(recvWindow/time.Millisecond), 10))
	}
	if params.Get("timestamp") == "" {
		ts, err := c.signedTimestampMillis(product)
		if err != nil {
			return nil, 0, err
		}
		params.Set("timestamp", strconv.FormatInt(ts, 10))
	}

	query := params.Encode()
	sig := c.signMessage(query)

	method = strings.ToUpper(strings.TrimSpace(method))
	if method == http.MethodPost {
		// POST: append the signature to the form body.
		params.Set("signature", sig)
		body := params.Encode()
		target := c.baseURL(product) + path
		if err := c.admitPrivate(ctx, product, http.MethodPost, path, binancePrivateRequestCostWithParams(product, http.MethodPost, path, params)); err != nil {
			return nil, 0, err
		}
		return c.executeClassified(ctx, product, http.MethodPost, target, c.apiKey,
			strings.NewReader(body), "application/x-www-form-urlencoded", orderAware)
	}
	// GET/DELETE: full = endpoint + "?" + query + "&signature=" + sig.
	target := c.baseURL(product) + path + "?" + query + "&signature=" + sig
	if err := c.admitPrivate(ctx, product, method, path, binancePrivateRequestCostWithParams(product, method, path, params)); err != nil {
		return nil, 0, err
	}
	return c.executeClassified(ctx, product, method, target, c.apiKey, nil, "", orderAware)
}

// binancePrivateRequestCost is the IP request weight this client charges its
// shared budget for one signed call. It is keyed on (path, METHOD) because
// Binance prices them that way: /api/v3/order alone carries place=1, query=4 and
// cancel=1, so a single per-path number is wrong for at least two of the three.
//
// Both directions of wrong are costly. Over-charging burns the budget faster
// than the venue does, and the moment that bites is a listing entry — five slots
// dispatching spot and futures at once — where a refusal we invented is a delay
// we caused. Under-charging invites the 429/418 we are budgeting to avoid, and
// the shared cooldown that follows stops every read on the account too.
//
// Weights below were read from Binance's own documentation on 2026-08-05:
//
//	spot trading   developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints
//	               POST /api/v3/order = 1, DELETE /api/v3/order = 1
//	spot account   developers.binance.com/docs/binance-spot-api-docs/rest-api/account-endpoints
//	               GET order = 4, allOrders = 20, account = 20,
//	               myTrades = 20 without orderId / 5 with
//	usdm trade     developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api
//	               POST /fapi/v1/order = 0 on IP (1 on the order-count limits),
//	               GET order = 1, allOrders = 5, userTrades = 5,
//	               POST positionSide/dual = 1
//	usdm account   developers.binance.com/docs/derivatives/usds-margined-futures/account/rest-api
//	               GET positionSide/dual = 30, income = 30,
//	               v3/balance = 5, v3/account = 5
//	               …/Futures-Account-Balance-V2 → GET /fapi/v2/balance = 5
//
// A path absent from this table costs 1. That is NOT a claim that 1 is correct —
// it is the refusal to invent a number we have not read. Every SAPI path is in
// that group today.
func binancePrivateRequestCost(product Product, method, path string) int {
	// Legacy/table probe: every historical caller of this helper tested the
	// single-symbol form. Actual requests use the parameter-aware function below.
	return binancePrivateRequestCostWithParams(product, method, path, url.Values{"symbol": {"_single_symbol_"}})
}

func binancePrivateRequestCostWithParams(product Product, method, path string, params url.Values) int {
	_ = product // hosts are already disjoint by path prefix; product adds nothing here

	switch path {
	// ── spot ──────────────────────────────────────────────────────────────
	case "/api/v3/order":
		// Placing and cancelling are 1; only the QUERY is 4.
		if method == http.MethodGet {
			return 4
		}
		return 1
	case "/api/v3/account", "/api/v3/allOrders":
		return 20
	case "/api/v3/openOrders":
		// Official current contract: 6 for one symbol, 80 when omitted. The
		// OpenOrderOwner deliberately omits it for one maximum-coverage read.
		if strings.TrimSpace(params.Get("symbol")) == "" {
			return 80
		}
		return 6
	case "/api/v3/myTrades":
		// 20 without orderId, 5 with. We do not inspect params, so we charge the
		// heavier one — when the reading is ambiguous, over-charging is the side
		// that cannot cause a 429.
		return 20

	// ── USD-M futures ─────────────────────────────────────────────────────
	case "/fapi/v1/positionSide/dual":
		// 30 to read, 1 to write. A thirty-fold spread inside one path is exactly
		// what a per-path table cannot express.
		if method == http.MethodGet {
			return 30
		}
		return 1
	case "/fapi/v1/income":
		return 30
	case "/fapi/v1/order":
		// The docs put POST at 0 on the IP limit (it spends the separate
		// order-count limits instead, which the app admits on its own). We still
		// charge 1: a genuine 0 would let a runaway order loop pass this budget
		// invisibly, and one unit against a per-minute allowance in the thousands
		// costs nothing worth the blind spot.
		return 1
	case "/fapi/v3/balance", "/fapi/v3/account", "/fapi/v3/positionRisk",
		"/fapi/v1/symbolConfig", "/fapi/v1/allOrders", "/fapi/v1/userTrades":
		return 5
	case "/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders":
		// Official current contract: 1 for one symbol, 40 when omitted.
		if strings.TrimSpace(params.Get("symbol")) == "" {
			return 40
		}
		return 1
	case "/fapi/v2/balance":
		// The 500 ms balance poller — the busiest signed call in this process —
		// was falling through to 1 against a documented 5.
		return 5
	case "/fapi/v2/positionRisk":
		// Live fallback for /fapi/v3/positionRisk. Its own weight is not in the
		// pages read above; it is charged as its v3 twin because that is the same
		// data by the same account, and the twin is documented at 5. Marked as
		// inference, not citation: charging less than the endpoint it stands in
		// for is the one option known to be wrong.
		return 5
	}
	return 1
}

func (c *Client) admitPrivate(ctx context.Context, product Product, method, path string, cost int) error {
	if c.privateRequestAdmitter == nil {
		return nil
	}
	return c.privateRequestAdmitter(ctx, product, method, path, cost)
}

// FuturesSignedOrderPOST mirrors FuturesSignedPOST for the order-aware path
// (same futures host + default recvWindow; -1015 stays account-scoped).
func (c *Client) FuturesSignedOrderPOST(ctx context.Context, path string, params url.Values) ([]byte, int, error) {
	return c.SignedOrderCall(ctx, ProductFutures, http.MethodPost, path, params, defaultFuturesRecvWindow)
}

// FuturesSignedGET / POST / DELETE use the futures host, futures server time, and
// a default recvWindow of 10000ms when the caller has not set one.
func (c *Client) FuturesSignedGET(ctx context.Context, path string, params url.Values) ([]byte, int, error) {
	return c.SignedCall(ctx, ProductFutures, http.MethodGet, path, params, defaultFuturesRecvWindow)
}

func (c *Client) FuturesSignedPOST(ctx context.Context, path string, params url.Values) ([]byte, int, error) {
	return c.SignedCall(ctx, ProductFutures, http.MethodPost, path, params, defaultFuturesRecvWindow)
}

func (c *Client) FuturesSignedDELETE(ctx context.Context, path string, params url.Values) ([]byte, int, error) {
	return c.SignedCall(ctx, ProductFutures, http.MethodDelete, path, params, defaultFuturesRecvWindow)
}

// execute applies the injected shared cooldown, builds and sends the request
// through the injected http.Client, reads the full body (unbounded, via io.ReadAll,
// no size cap) on any status, and on a Binance cooldown status (429/418/403) trips
// the same owner and returns a typed *ratelimit.CooldownError. It returns
// (body, status, err) and does NOT convert a non-2xx into an error (the caller
// checks status).
func (c *Client) execute(ctx context.Context, product Product, method, target, apiKey string, body io.Reader, contentType string) ([]byte, int, error) {
	return c.executeClassified(ctx, product, method, target, apiKey, body, contentType, false)
}

// executeClassified is execute with the order-aware rate-limit classification
// seam: when orderAware is true, a 429 whose body carries code -1015 is the
// ACCOUNT order-count answer and bypasses the venue-wide cooldown trip (see
// SignedOrderCall). Every non-order caller passes orderAware=false.
func (c *Client) executeClassified(ctx context.Context, product Product, method, target, apiKey string, body io.Reader, contentType string, orderAware bool) ([]byte, int, error) {
	if err := c.checkExecutionCooldown(); err != nil {
		return nil, 0, err
	}

	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, 0, err
	}
	if apiKey != "" {
		req.Header.Set("X-MBX-APIKEY", apiKey)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if err := c.checkExecutionCooldown(); err != nil {
		return nil, 0, err
	}

	attempt := c.beginRESTAttempt(product, req.URL.Path, "signed-call")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	// Read the full body unbounded (io.ReadAll). No 16 MiB cap — a full
	// exchangeInfo / capital-config dump is read in its entirety and never
	// truncated.
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	status := resp.StatusCode

	if cooldown.ShouldTriggerBinanceCooldown(status) {
		if orderAware && status == http.StatusTooManyRequests && binanceBodyCode(respBody) == -1015 {
			// Account order-count limit: NOT a venue/IP event — the shared
			// owner stays untouched and the caller backs off account-scoped,
			// honoring the official Retry-After deadline.
			return respBody, status, &ratelimit.CooldownError{
				Venue:  "binance-account-orders",
				Until:  orderCountRetryDeadline(c.now().UTC(), resp.Header),
				Reason: "account order-count limit (-1015)",
				Err:    ErrOrderCountLimited,
			}
		}
		if c.sharedCooldown != nil {
			cdErr := c.tripSharedCooldown(status, resp.Header, respBody)
			c.observeRESTFailure(product, req.URL.Path, "signed-call", cdErr)
			return respBody, status, cdErr
		}
		// Backward-compatible isolation path for callers outside App composition.
		// Production injects SharedCooldown and never reaches this global owner.
		cooldown.TriggerCooldown(cooldown.ExchangeBinance, cooldown.CooldownFrom(resp, status), status, "binance-rate-limit-or-waf-status")
		return respBody, status, cooldown.CheckCooldown(cooldown.ExchangeBinance)
	}
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		c.recoverREST(attempt)
	}
	return respBody, status, nil
}

// binanceBodyCode extracts the Binance {"code":...} error code from a response
// body (0 when absent/unparsable).
func binanceBodyCode(body []byte) int {
	var e struct {
		Code int `json:"code"`
	}
	if json.Unmarshal(body, &e) != nil {
		return 0
	}
	return e.Code
}

// orderCountRetryDeadline derives the account order-count backoff deadline
// from the official Retry-After header (seconds). Absent/invalid → a minimal
// 1s deferral: the next attempt re-asks the venue, which stays authoritative.
func orderCountRetryDeadline(now time.Time, header http.Header) time.Time {
	if s := strings.TrimSpace(header.Get("Retry-After")); s != "" {
		if secs, err := strconv.Atoi(s); err == nil && secs >= 0 {
			return now.Add(time.Duration(secs) * time.Second)
		}
	}
	return now.Add(time.Second)
}

// checkExecutionCooldown enforces the injected app owner before network I/O.
// A configured production Core never consults the legacy process singleton.
func (c *Client) checkExecutionCooldown() error {
	if c.sharedCooldown != nil {
		return c.checkSharedCooldown()
	}
	return cooldown.CheckCooldown(cooldown.ExchangeBinance)
}

// checkSharedCooldown is the common pre-I/O admission gate for both transport
// surfaces on Client: the production PublicCall executor and Do/DoJSON (used by
// server-time synchronization). It intentionally does nothing when no owner is
// injected so isolated legacy helpers do not acquire a second global owner.
func (c *Client) checkSharedCooldown() error {
	if c.sharedCooldown == nil {
		return nil
	}
	if remaining, reason := c.sharedCooldown.Remaining(); remaining > 0 {
		return &ratelimit.CooldownError{
			Venue: "binance", Until: c.sharedCooldown.Until(), Reason: reason, Err: ErrVenueCooldown,
		}
	}
	return nil
}

// tripSharedCooldown applies one response to the injected app owner. The
// cooldown parser owns the status-specific policy: Binance 418 receives the
// official two-minute minimum and 429 retains its existing one-minute floor.
// Cooldown.TripClassified provides monotonic max(existing, observed) extension.
func (c *Client) tripSharedCooldown(status int, header http.Header, body []byte) error {
	if c.sharedCooldown == nil || !cooldown.ShouldTriggerBinanceCooldown(status) {
		return nil
	}
	now := c.now().UTC()
	until, reason := cooldown.BinanceBanUntil(now, header, body, status, cooldown.MinCooldown)
	cause := privateerror.New("binance", status, body)
	return c.sharedCooldown.TripClassified(
		"binance", until, reason, ErrVenueCooldown, cause,
	)
}
