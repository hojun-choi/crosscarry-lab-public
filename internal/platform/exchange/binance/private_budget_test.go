package binance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
)

func TestPrivateRequestAdmitterRunsBeforeSignedAndAPIKeyCalls(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
	}))
	defer server.Close()

	syncer := NewServerTimeSync(New(Config{
		HTTPClient: server.Client(), SpotBaseURL: server.URL, FuturesBaseURL: server.URL,
	}), ServerTimeSyncOptions{})
	wantErr := errors.New("private budget exhausted")
	client := New(Config{
		HTTPClient: server.Client(), SpotBaseURL: server.URL, FuturesBaseURL: server.URL,
		APIKey: "key", APISecret: "secret", ServerTime: syncer,
		PrivateRequestAdmitter: func(_ context.Context, _ Product, method, path string, cost int) error {
			wantCost := 1
			if path == "/fapi/v2/account" {
				wantCost = 1
			}
			if method == "" || path == "" || cost != wantCost {
				t.Fatalf("admission method/path/cost = %q/%q/%d", method, path, cost)
			}
			return wantErr
		},
	})

	params := url.Values{"timestamp": {"1700000000000"}}
	if _, _, err := client.SignedCall(t.Context(), ProductFutures, http.MethodGet, "/fapi/v2/account", params, 0); !errors.Is(err, wantErr) {
		t.Fatalf("signed call error = %v, want budget error", err)
	}
	if _, _, err := client.APIKeyCall(t.Context(), ProductSpot, http.MethodPost, "/api/v3/userDataStream", nil); !errors.Is(err, wantErr) {
		t.Fatalf("API-key call error = %v, want budget error", err)
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("physical HTTP calls = %d, want zero", got)
	}
}
