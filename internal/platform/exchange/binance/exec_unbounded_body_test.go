package binance

// The execute-path unbounded-body pin (PublicCall/execute are Core methods).

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/exchange/cooldown"
)

// TestPublicCallReadsUnboundedBody proves the execute path (used by every
// signed/public REST wrapper, e.g. GetSymbolFilters) reads the whole response body
// with io.ReadAll. A large body is returned in full — never ErrResponseTooLarge,
// never truncated.
func TestPublicCallReadsUnboundedBody(t *testing.T) {
	cooldown.ResetForTest(cooldown.ExchangeBinance)
	// 32 MiB + 4 KiB: above both the old 16 MiB cap and the largest real
	// full-market Binance dump (~17 MB), so any reintroduced cap <= 32 MiB fails.
	const size = (32 << 20) + 4096
	f := newFakeBinance()
	f.bodies["/api/v3/exchangeInfo"] = strings.Repeat("a", size)
	srv := httptest.NewServer(f.handler())
	defer srv.Close()
	c := New(Config{HTTPClient: srv.Client(), SpotBaseURL: srv.URL, FuturesBaseURL: srv.URL})

	body, status, err := c.PublicCall(context.Background(), ProductSpot, http.MethodGet, "/api/v3/exchangeInfo", nil)
	if err != nil {
		t.Fatalf("execute path must not cap large body (unbounded read expected), got %v", err)
	}
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	if len(body) != size {
		t.Fatalf("execute body truncated: got %d bytes, want %d", len(body), size)
	}
}
