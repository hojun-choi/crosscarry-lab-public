package binance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/exchange/cooldown"
	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/ratelimit"
)

// Default Binance hosts. Spot and SAPI live on api.binance.com; USD-M futures on
// fapi.binance.com. Both are overridable via Config for tests.
const (
	DefaultSpotBaseURL    = "https://api.binance.com"
	DefaultFuturesBaseURL = "https://fapi.binance.com"
)

const (
	// defaultTimeout bounds a request when the caller injects no HTTP client.
	// Requests are also context-aware, so a caller's ctx deadline takes
	// precedence.
	defaultTimeout = 10 * time.Second

	// maxErrorSnippetBytes bounds how much of a non-2xx body is retained for
	// diagnostics. A non-2xx body can be arbitrarily large, so the helper reads
	// at most this many (+1, to detect truncation) and never the whole body.
	maxErrorSnippetBytes = 16 * 1024

	// fallbackCooldown is the conservative cooldown floor applied when a
	// rate-limit / ban response warrants backing off: the effective cooldown is
	// max(Retry-After, 60s), and when Retry-After is absent the full 60s floor is
	// used.
	fallbackCooldown = 60 * time.Second
)

// Fail-closed sentinel errors for the public adapter path (see package doc).
var (
	// ErrSigningNotImplemented is returned for any spec with Signed=true on the
	// Do/DoJSON path, which does not implement HMAC signing, so it refuses signed
	// requests rather than sending an unsigned one.
	ErrSigningNotImplemented = errors.New("binancehttp: signed requests not supported on the public adapter path")

	// ErrMutationNotSupported is returned for any spec with Mutation=true: the
	// Do/DoJSON path never issues account-mutating calls.
	ErrMutationNotSupported = errors.New("binancehttp: mutation requests not supported on the public adapter path")
)

// Product is the Binance host family a surface belongs to. It selects the base
// URL only; the rate-limit budget a surface consumes is WeightPool, which is a
// separate axis (e.g. SAPI shares the spot host but is a distinct pool).
type Product uint8

const (
	// ProductSpot — spot endpoints (/api/v3/*) on api.binance.com.
	ProductSpot Product = iota
	// ProductFutures — USD-M futures (/fapi/*) on fapi.binance.com.
	ProductFutures
	// ProductSAPI — SAPI endpoints (/sapi/*) on api.binance.com (same host as
	// spot, different weight pool(s)).
	ProductSAPI
)

// WeightPool identifies which independent Binance rate-limit budget a request
// consumes. Binance meters five distinct counters; the helper models all of them
// and never merges /api/* IP with /sapi/* IP. An equivalent five-pool WeightPool
// is defined in the market-data binance package; the two enums are kept
// independent to avoid runtime coupling / an import cycle, not because they
// disagree.
type WeightPool uint8

const (
	// PoolSpotIP — /api/* IP weight (header X-MBX-USED-WEIGHT-*).
	PoolSpotIP WeightPool = iota
	// PoolFuturesIP — /fapi/* IP weight (header X-MBX-USED-WEIGHT-*).
	PoolFuturesIP
	// PoolSAPIIP — IP-limited /sapi/* weight, independent 12000/min
	// (header X-SAPI-USED-IP-WEIGHT-1M).
	PoolSAPIIP
	// PoolSAPIUID — UID-limited /sapi/* weight, independent 180000/min
	// (header X-SAPI-USED-UID-WEIGHT-1M). Binds to the account, not the API key.
	PoolSAPIUID
	// PoolOrderCount — order-count / ORDER limit for order endpoints
	// (header X-MBX-ORDER-COUNT-*).
	PoolOrderCount
)

// RequestSpec is the pure metadata describing one Binance request. It encodes
// what to send and how it is rate-limited; it carries no behavior. Call sites
// build a RequestSpec instead of hand-rolling URLs/headers, so request shape and
// weight-pool accounting live in one place.
type RequestSpec struct {
	// Name is a stable endpoint identifier for diagnostics/logging.
	Name string
	// Method is the HTTP method; empty defaults to GET.
	Method string
	// Product selects the host family (base URL).
	Product Product
	// Path is the REST path, e.g. "/fapi/v1/exchangeInfo".
	Path string
	// Query is the URL query, encoded onto the request.
	Query url.Values
	// Signed marks an endpoint that requires X-MBX-APIKEY + HMAC signing. On the
	// Do/DoJSON path a signed spec is rejected fail-closed.
	Signed bool
	// Weight is the endpoint's documented weight cost (diagnostics / future
	// budget accounting).
	Weight int
	// Pool is the rate-limit budget this request draws from.
	Pool WeightPool
	// Mutation marks an account-mutating endpoint. The Do/DoJSON path refuses
	// these.
	Mutation bool
}

// Config configures a Client. Every field is optional: empty base URLs fall back
// to the Default* hosts and a nil HTTPClient gets a default client with
// defaultTimeout. Tests inject an httptest base URL + client here.
//
// APIKey / APISecret / ServerTime are consumed ONLY by the signed REST wrapper
// execution path (binance_rest_exec.go); the Do/DoJSON public path is unchanged
// and still rejects Signed/Mutation specs fail-closed. Empty credentials make
// every signed call fail closed (ErrMissingCredentials); a nil ServerTime makes
// every signed call fail closed (ErrServerTimeUnavailable), so a misconfigured
// Client can never silently sign with a wrong key or an uncorrected clock.
type Config struct {
	HTTPClient     *http.Client
	SpotBaseURL    string
	FuturesBaseURL string
	// SharedCooldown is the app-owned Binance venue/IP deadline. Production
	// composition injects the same object into every Binance REST/WS owner.
	// Nil keeps the process-wide fallback for isolated callers only.
	SharedCooldown *ratelimit.Cooldown
	// Now is the deterministic observation clock used to classify response
	// deadlines. Nil uses time.Now.
	Now func() time.Time
	// Lifecycle is the one process-wide semantic cooldown owner. It is called
	// only at this Core's physical HTTP boundary; nil keeps isolated helpers
	// event-silent.
	Lifecycle *cooldown.LifecycleOwner

	// APIKey / APISecret are the Binance credentials (crosscarry env names
	// BINANCE_API_KEY / BINANCE_API_SECRET, sourced by the caller from
	// internal/config — this package never reads env). Required for signed calls.
	APIKey    string
	APISecret string
	// ServerTime is the background-refreshed server-time offset cache. Signed calls
	// take their timestamp from it (spot offset for spot/SAPI, futures offset for
	// futures) instead of a per-request /time fetch.
	ServerTime *ServerTimeSync
	// PrivateRequestAdmitter is the app-owned proactive account/IP budget
	// boundary. Signed and API-key account calls invoke it before physical I/O.
	PrivateRequestAdmitter func(context.Context, Product, string, string, int) error
}

// Client is the common Binance HTTP helper. It holds only its injected
// dependencies (one http.Client + base URLs + optional creds + server-time cache);
// there is no global instance and no package init(), so two Clients are fully
// independent.
type Client struct {
	http           *http.Client
	spotBaseURL    string
	futuresBaseURL string

	apiKey                 string
	apiSecret              string
	serverTime             *ServerTimeSync
	privateRequestAdmitter func(context.Context, Product, string, string, int) error

	sharedCooldown *ratelimit.Cooldown
	lifecycle      *cooldown.LifecycleOwner
	now            func() time.Time

	// bookTickerSink is the optional full-map book-ticker sink (ticker_sink.go).
	// Atomic because the Client has no mutex and the spot/futures bookTicker
	// fetchers run concurrently; read once per fetch, nil = disabled.
	bookTickerSink atomic.Pointer[BookTickerSink]
}

// New builds a Client from cfg. It is the only constructor; importing the
// package performs no I/O and creates nothing on its own.
func New(cfg Config) *Client {
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultTimeout}
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Client{
		http:                   httpClient,
		spotBaseURL:            normalizeBaseURL(cfg.SpotBaseURL, DefaultSpotBaseURL),
		futuresBaseURL:         normalizeBaseURL(cfg.FuturesBaseURL, DefaultFuturesBaseURL),
		apiKey:                 cfg.APIKey,
		apiSecret:              cfg.APISecret,
		serverTime:             cfg.ServerTime,
		privateRequestAdmitter: cfg.PrivateRequestAdmitter,
		sharedCooldown:         cfg.SharedCooldown,
		lifecycle:              cfg.Lifecycle,
		now:                    now,
	}
}

// ServerTime returns the Client's server-time offset cache (may be nil).
func (c *Client) ServerTime() *ServerTimeSync { return c.serverTime }

// SharedCooldown returns the injected venue/IP owner. Production composition
// uses pointer identity as its independent one-owner oracle.
func (c *Client) SharedCooldown() *ratelimit.Cooldown { return c.sharedCooldown }

func normalizeBaseURL(v, fallback string) string {
	v = strings.TrimRight(strings.TrimSpace(v), "/")
	if v == "" {
		return fallback
	}
	return v
}

// baseURL selects the host for a product family. Spot and SAPI share the spot
// host; futures uses the futures host.
func (c *Client) baseURL(p Product) string {
	if p == ProductFutures {
		return c.futuresBaseURL
	}
	return c.spotBaseURL
}

// Do executes spec and returns a *Result describing the response. Contract:
//
//   - Fail-closed rejections (Mutation, Signed) return (nil, ErrMutation… /
//     ErrSigning…) without issuing any request.
//   - Transport-level failures (request build, dial, ctx cancellation) return
//     (nil, err) — use errors.Is(err, context.Canceled) etc.
//   - 2xx returns (*Result, nil) with Result.Body set (bounded) and Class=ClassOK.
//   - non-2xx returns a fully-populated *Result AND a non-nil *APIError (the
//     unified non-2xx error). Inspect Result for classification/cooldown signal;
//     match the error with errors.As(err, &apiErr). Result is non-nil in this case.
func (c *Client) Do(ctx context.Context, spec RequestSpec) (*Result, error) {
	if spec.Mutation {
		return nil, ErrMutationNotSupported
	}
	if spec.Signed {
		return nil, ErrSigningNotImplemented
	}
	// Do is the transport used by ServerTimeSync. Production App composition
	// injects the same venue/IP-wide owner used by PublicCall, funding,
	// metadata, REST admission, and selected-books. Check it before building or
	// issuing the request so periodic /time refreshes cannot bypass an active
	// Binance ban. A nil owner preserves isolated non-App helper compatibility;
	// production composition is frozen to inject one.
	if err := c.checkSharedCooldown(); err != nil {
		return nil, err
	}

	method := strings.TrimSpace(spec.Method)
	if method == "" {
		method = http.MethodGet
	}

	target := c.baseURL(spec.Product) + spec.Path
	if len(spec.Query) > 0 {
		target += "?" + spec.Query.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return nil, err
	}
	if err := c.checkSharedCooldown(); err != nil {
		return nil, err
	}

	attempt := c.beginRESTAttempt(spec.Product, spec.Path, spec.Name)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	res := &Result{
		StatusCode: resp.StatusCode,
		Weights:    parseWeightHeaders(resp.Header),
	}
	res.RetryAfter, res.RetryAfterPresent = parseRetryAfter(resp.Header)

	if resp.StatusCode >= 200 && resp.StatusCode <= 299 {
		// Read the full 2xx body unbounded with io.ReadAll. There is no size cap —
		// a large market dump (e.g. a full exchangeInfo) is read in its entirety
		// and never truncated or rejected.
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			res.Class = ClassOK
			return res, err
		}
		res.Body = body
		res.Class = ClassOK
		c.recoverREST(attempt)
		return res, nil
	}

	// non-2xx: read a bounded diagnostic snippet (never the whole body), parse the
	// Binance {"code","msg"} envelope from it, and classify.
	raw, truncated := readSnippet(resp.Body)
	res.BodySnippet = boundedSnippet(raw, truncated)
	res.BinanceCode, res.BinanceMsg = parseBinanceError(raw)
	classify(res)
	if c.sharedCooldown != nil && res.ShouldCooldown {
		// Preserve Do's documented non-2xx *APIError return contract while
		// atomically extending the authoritative shared deadline as a response
		// side effect. Subsequent callers receive the typed cooldown admission
		// error before I/O.
		cdErr := c.tripSharedCooldown(resp.StatusCode, resp.Header, raw)
		c.observeRESTFailure(spec.Product, spec.Path, spec.Name, cdErr)
	}
	return res, res.toAPIError()
}

func (c *Client) beginRESTAttempt(product Product, path, name string) cooldown.RESTAttempt {
	if c == nil || c.lifecycle == nil {
		return cooldown.RESTAttempt{}
	}
	return c.lifecycle.BeginRESTAttempt("binance", binanceRESTSource(product, path, name), c.now().UTC())
}

func (c *Client) observeRESTFailure(product Product, path, name string, err error) {
	if c != nil && c.lifecycle != nil && err != nil {
		c.lifecycle.ObserveCooldownError("rest", binanceRESTGroup(product), binanceRESTSource(product, path, name), err)
	}
}

func (c *Client) recoverREST(attempt cooldown.RESTAttempt) {
	if c != nil && c.lifecycle != nil {
		c.lifecycle.RecoverREST(attempt, c.now().UTC())
	}
}

func binanceRESTGroup(product Product) string {
	if product == ProductFutures {
		return "usdm-ip"
	}
	if product == ProductSAPI {
		return "sapi-ip"
	}
	return "spot-ip"
}

func binanceRESTSource(product Product, path, name string) string {
	if strings.TrimSpace(name) != "" {
		return "binance-http:" + strings.TrimSpace(name)
	}
	return "binance-http:" + binanceRESTGroup(product) + ":" + strings.TrimSpace(path)
}

// DoJSON runs Do and, on a 2xx response, decodes the body into out (when non-nil).
// On any error from Do (including the non-2xx *APIError) it returns that error
// without decoding, alongside the Result.
func (c *Client) DoJSON(ctx context.Context, spec RequestSpec, out any) (*Result, error) {
	res, err := c.Do(ctx, spec)
	if err != nil {
		return res, err
	}
	if out != nil {
		if err := json.Unmarshal(res.Body, out); err != nil {
			return res, fmt.Errorf("binancehttp: decode %s: %w", spec.Name, err)
		}
	}
	return res, nil
}

// readSnippet reads at most maxErrorSnippetBytes(+1) bytes for diagnostics,
// reporting whether the upstream body was longer (truncated). It never reads the
// full body, so a huge non-2xx payload is not pulled into memory.
func readSnippet(r io.Reader) (raw []byte, truncated bool) {
	data, _ := io.ReadAll(io.LimitReader(r, maxErrorSnippetBytes+1))
	if len(data) > maxErrorSnippetBytes {
		return data[:maxErrorSnippetBytes], true
	}
	return data, false
}
