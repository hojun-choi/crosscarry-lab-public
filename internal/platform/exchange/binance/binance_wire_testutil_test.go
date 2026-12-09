package binance

// The shared fake-Binance test fixture used by the transport tests.

import (
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// capturedReq records what a fake Binance server received, for shape assertions.
type capturedReq struct {
	method      string
	path        string
	rawQuery    string
	body        string
	apiKey      string
	contentType string
}

// fakeBinance is a programmable Binance server: per-path JSON bodies + a recorder.
type fakeBinance struct {
	mu       sync.Mutex
	bodies   map[string]string // path -> response body
	status   map[string]int    // path -> status (default 200)
	last     map[string]capturedReq
	serverMs int64 // value returned by /api/v3/time and /fapi/v1/time
	timeHits int
}

func newFakeBinance() *fakeBinance {
	return &fakeBinance{
		bodies:   map[string]string{},
		status:   map[string]int{},
		last:     map[string]capturedReq{},
		serverMs: time.Now().UnixMilli(),
	}
}

func (f *fakeBinance) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.last[r.URL.Path] = capturedReq{
			method:      r.Method,
			path:        r.URL.Path,
			rawQuery:    r.URL.RawQuery,
			body:        string(bodyBytes),
			apiKey:      r.Header.Get("X-MBX-APIKEY"),
			contentType: r.Header.Get("Content-Type"),
		}
		if r.URL.Path == SpotServerTimePath || r.URL.Path == FuturesServerTimePath {
			f.timeHits++
		}
		body := f.bodies[r.URL.Path]
		st := f.status[r.URL.Path]
		sms := f.serverMs
		f.mu.Unlock()

		if r.URL.Path == SpotServerTimePath || r.URL.Path == FuturesServerTimePath {
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"serverTime":`+strconv.FormatInt(sms, 10)+`}`)
			return
		}
		if st == 0 {
			st = http.StatusOK
		}
		w.WriteHeader(st)
		_, _ = io.WriteString(w, body)
	})
}
