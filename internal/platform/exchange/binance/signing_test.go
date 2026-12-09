package binance

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// fixedClock returns a Clock pinned to at, so timestamp helpers are deterministic.
func fixedClock(at time.Time) Clock {
	return func() time.Time { return at }
}

// --- A. HMAC-SHA256 signing: known vector + determinism ---

// TestSignHMACSHA256KnownVector pins the helper to a fixed (secret, payload) and
// the HMAC-SHA256 digest independently verified with `openssl dgst -sha256
// -hmac`, proving byte-for-byte compatibility with the standard HMAC Binance uses.
func TestSignHMACSHA256KnownVector(t *testing.T) {
	secret := []byte("NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0")
	payload := "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559"
	const want = "b89008e7051ffbf2242be7dc5ae67fd146e6430688627b802c0cbec146e46aef"

	got := SignHMACSHA256(secret, payload)
	if got != want {
		t.Fatalf("signature mismatch:\n got %q\nwant %q", got, want)
	}
	if got != strings.ToLower(got) {
		t.Errorf("signature must be lowercase hex, got %q", got)
	}
}

// TestSignHMACSHA256Deterministic proves identical input → identical output and
// that distinct secret/payload change the signature.
func TestSignHMACSHA256Deterministic(t *testing.T) {
	secret := []byte("fake-secret-value")
	payload := "timestamp=1700000000000"

	first := SignHMACSHA256(secret, payload)
	second := SignHMACSHA256(secret, payload)
	if first != second {
		t.Fatalf("non-deterministic: %q != %q", first, second)
	}
	if SignHMACSHA256([]byte("other-secret"), payload) == first {
		t.Error("different secret produced identical signature")
	}
	if SignHMACSHA256(secret, "timestamp=1700000000001") == first {
		t.Error("different payload produced identical signature")
	}
}

// --- B / F / G. Query signing: signature appended last, params preserved ---

func TestPrepareSignedQueryAppendsSignatureAfterPayload(t *testing.T) {
	secret := []byte("fake-secret-value")
	q := url.Values{}
	q.Set("symbol", "BTCUSDT")
	q.Set("side", "BUY")

	out, err := PrepareSignedQuery(secret, SignRequest{Query: q, Timestamp: 1700000000000})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// The signature is computed over the pre-signature payload exactly...
	if want := SignHMACSHA256(secret, out.Payload); out.Signature != want {
		t.Errorf("signature not over payload: got %q want %q", out.Signature, want)
	}
	// ...and is appended AFTER it (and not itself part of the signed bytes).
	if strings.Contains(out.Payload, "signature=") {
		t.Errorf("pre-signature payload must not contain signature: %q", out.Payload)
	}
	if want := out.Payload + "&signature=" + out.Signature; out.Encoded != want {
		t.Errorf("encoded mismatch:\n got %q\nwant %q", out.Encoded, want)
	}
	// Existing parameters are preserved, plus the mandatory timestamp.
	parsed, err := url.ParseQuery(out.Payload)
	if err != nil {
		t.Fatalf("payload is not a valid query: %v", err)
	}
	if parsed.Get("symbol") != "BTCUSDT" || parsed.Get("side") != "BUY" {
		t.Errorf("existing params not preserved: %q", out.Payload)
	}
	if parsed.Get("timestamp") != "1700000000000" {
		t.Errorf("timestamp not appended: %q", out.Payload)
	}
	if parsed.Has("recvWindow") {
		t.Errorf("recvWindow must be absent when not requested: %q", out.Payload)
	}
}

// TestPrepareSignedQueryDeterministicAndPure proves a fixed input yields a fixed
// output and that the caller's url.Values is never mutated.
func TestPrepareSignedQueryDeterministicAndPure(t *testing.T) {
	secret := []byte("fake-secret-value")
	q := url.Values{}
	q.Set("symbol", "ETHUSDT")

	a, err := PrepareSignedQuery(secret, SignRequest{Query: q, Timestamp: 1700000000000})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	b, err := PrepareSignedQuery(secret, SignRequest{Query: q, Timestamp: 1700000000000})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if a.Encoded != b.Encoded {
		t.Errorf("non-deterministic encoded query:\n %q\n %q", a.Encoded, b.Encoded)
	}
	// Caller's map untouched (no timestamp/signature leaked back into it).
	if q.Has("timestamp") || q.Has("signature") {
		t.Errorf("caller query was mutated: %v", q)
	}
}

// --- D. recvWindow: included only when requested ---

func TestPrepareSignedQueryRecvWindow(t *testing.T) {
	secret := []byte("fake-secret-value")

	// Omitted when zero.
	out, err := PrepareSignedQuery(secret, SignRequest{Timestamp: 1700000000000})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(out.Payload, "recvWindow") {
		t.Errorf("recvWindow should be omitted, got %q", out.Payload)
	}

	// Present and converted to whole milliseconds when requested.
	out, err = PrepareSignedQuery(secret, SignRequest{Timestamp: 1700000000000, RecvWindow: DefaultRecvWindow})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	parsed, _ := url.ParseQuery(out.Payload)
	if parsed.Get("recvWindow") != "5000" {
		t.Errorf("recvWindow ms mismatch: %q", out.Payload)
	}
}

// --- H. Empty query: deterministic, timestamp-only payload ---

func TestPrepareSignedQueryEmptyQuery(t *testing.T) {
	secret := []byte("fake-secret-value")

	// Both nil and empty url.Values produce the same timestamp-only payload.
	nilOut, err := PrepareSignedQuery(secret, SignRequest{Query: nil, Timestamp: 1700000000000})
	if err != nil {
		t.Fatalf("nil query error: %v", err)
	}
	emptyOut, err := PrepareSignedQuery(secret, SignRequest{Query: url.Values{}, Timestamp: 1700000000000})
	if err != nil {
		t.Fatalf("empty query error: %v", err)
	}
	if nilOut.Payload != "timestamp=1700000000000" {
		t.Errorf("unexpected empty-query payload: %q", nilOut.Payload)
	}
	if nilOut.Encoded != emptyOut.Encoded {
		t.Errorf("nil vs empty query diverged: %q != %q", nilOut.Encoded, emptyOut.Encoded)
	}
}

// --- B (raw). SignRawQuery signs an explicit canonical payload verbatim ---

func TestSignRawQuery(t *testing.T) {
	secret := []byte("fake-secret-value")
	payload := "symbol=BTCUSDT&timestamp=1700000000000"

	out, err := SignRawQuery(secret, payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Payload != payload {
		t.Errorf("raw payload must be signed verbatim: got %q want %q", out.Payload, payload)
	}
	if out.Signature != SignHMACSHA256(secret, payload) {
		t.Errorf("raw signature mismatch")
	}
	if out.Encoded != payload+"&signature="+out.Signature {
		t.Errorf("raw encoded mismatch: %q", out.Encoded)
	}
}

// --- I. Secret is explicit; empty secret rejected, never sourced implicitly ---

func TestSigningRejectsEmptySecret(t *testing.T) {
	if _, err := SignRawQuery(nil, "timestamp=1"); !errors.Is(err, ErrEmptySecret) {
		t.Errorf("SignRawQuery(nil secret): got %v want ErrEmptySecret", err)
	}
	if _, err := SignRawQuery([]byte{}, "timestamp=1"); !errors.Is(err, ErrEmptySecret) {
		t.Errorf("SignRawQuery(empty secret): got %v want ErrEmptySecret", err)
	}
	if _, err := PrepareSignedQuery(nil, SignRequest{Timestamp: 1}); !errors.Is(err, ErrEmptySecret) {
		t.Errorf("PrepareSignedQuery(nil secret): got %v want ErrEmptySecret", err)
	}
}

// --- Validation: empty payload, bad timestamp, bad recvWindow, reserved keys ---

func TestSigningValidation(t *testing.T) {
	secret := []byte("fake-secret-value")

	if _, err := SignRawQuery(secret, ""); !errors.Is(err, ErrEmptyPayload) {
		t.Errorf("empty payload: got %v want ErrEmptyPayload", err)
	}

	for _, ts := range []int64{0, -1} {
		if _, err := PrepareSignedQuery(secret, SignRequest{Timestamp: ts}); !errors.Is(err, ErrInvalidTimestamp) {
			t.Errorf("timestamp %d: got %v want ErrInvalidTimestamp", ts, err)
		}
	}

	for _, rw := range []time.Duration{-1, 500 * time.Microsecond, MaxRecvWindow + time.Millisecond} {
		_, err := PrepareSignedQuery(secret, SignRequest{Timestamp: 1, RecvWindow: rw})
		if !errors.Is(err, ErrInvalidRecvWindow) {
			t.Errorf("recvWindow %v: got %v want ErrInvalidRecvWindow", rw, err)
		}
	}

	// A query that already carries a reserved parameter is rejected, never
	// silently duplicated (covers duplicate signature/timestamp/recvWindow).
	for _, key := range []string{"signature", "timestamp", "recvWindow"} {
		q := url.Values{}
		q.Set(key, "x")
		if _, err := PrepareSignedQuery(secret, SignRequest{Query: q, Timestamp: 1}); !errors.Is(err, ErrReservedParam) {
			t.Errorf("reserved key %q: got %v want ErrReservedParam", key, err)
		}
	}
}

// --- C. Timestamp helper: injected clock, milliseconds ---

func TestSignedClockTimestampMillis(t *testing.T) {
	at := time.Unix(1700000000, 500*int64(time.Millisecond)) // .500s → x500 ms
	sc := NewSignedClock(fixedClock(at), 0)

	if got, want := sc.TimestampMillis(), at.UnixMilli(); got != want {
		t.Errorf("TimestampMillis: got %d want %d", got, want)
	}
	if got := sc.Offset(); got != 0 {
		t.Errorf("Offset: got %v want 0", got)
	}
}

// --- C. Server-time offset adjusts the timestamp deterministically ---

func TestSignedClockOffset(t *testing.T) {
	at := time.Unix(1700000000, 0)
	base := NewSignedClock(fixedClock(at), 0).TimestampMillis()

	ahead := NewSignedClock(fixedClock(at), 1500*time.Millisecond).TimestampMillis()
	if ahead-base != 1500 {
		t.Errorf("positive offset: got delta %d want 1500", ahead-base)
	}

	behind := NewSignedClock(fixedClock(at), -2*time.Second).TimestampMillis()
	if behind-base != -2000 {
		t.Errorf("negative offset: got delta %d want -2000", behind-base)
	}

	// A nil clock defaults to time.Now without panicking (no I/O assertion here,
	// only that construction and use are safe).
	if NewSignedClock(nil, 0).TimestampMillis() <= 0 {
		t.Error("nil clock should default to a positive wall-clock timestamp")
	}
}

// --- E / runtime boundary. Pure helpers existing must NOT relax fail-closed ---

// TestSignedRuntimePathStillFailsClosed asserts that adding pure signing helpers
// did not change Client.Do: a Signed spec is still rejected with
// ErrSigningNotImplemented and a Mutation spec with ErrMutationNotSupported,
// without issuing any HTTP request.
func TestSignedRuntimePathStillFailsClosed(t *testing.T) {
	calls := 0
	c := clientWith(func(*http.Request) (*http.Response, error) {
		calls++
		return respWith(http.StatusOK, nil, "{}"), nil
	})

	res, err := c.Do(context.Background(), RequestSpec{Name: "signed", Signed: true})
	if !errors.Is(err, ErrSigningNotImplemented) {
		t.Errorf("signed spec: got %v want ErrSigningNotImplemented", err)
	}
	if res != nil {
		t.Errorf("signed spec must return nil result, got %+v", res)
	}

	res, err = c.Do(context.Background(), RequestSpec{Name: "mutate", Mutation: true})
	if !errors.Is(err, ErrMutationNotSupported) {
		t.Errorf("mutation spec: got %v want ErrMutationNotSupported", err)
	}
	if res != nil {
		t.Errorf("mutation spec must return nil result, got %+v", res)
	}

	if calls != 0 {
		t.Errorf("fail-closed rejection must not issue any HTTP request, made %d", calls)
	}
}

// === Signing-helper follow-up cases ===

// --- follow-up 1: duplicate-value url.Values signs deterministically ---

func TestPrepareSignedQueryDuplicateValuesDeterministic(t *testing.T) {
	secret := []byte("fake-secret-value")
	mk := func() url.Values {
		q := url.Values{}
		q.Add("symbol", "BTCUSDT")
		q.Add("symbol", "ETHUSDT") // same key, two values
		q.Add("type", "LIMIT")
		return q
	}

	a, err := PrepareSignedQuery(secret, SignRequest{Query: mk(), Timestamp: 1700000000000})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	b, err := PrepareSignedQuery(secret, SignRequest{Query: mk(), Timestamp: 1700000000000})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if a.Encoded != b.Encoded {
		t.Fatalf("duplicate-value query not deterministic:\n %q\n %q", a.Encoded, b.Encoded)
	}

	// url.Values.Encode sorts by key and preserves each key's value order, so both
	// "symbol" values survive in a stable order within the signed payload.
	parsed, err := url.ParseQuery(a.Payload)
	if err != nil {
		t.Fatalf("payload is not a valid query: %v", err)
	}
	got := parsed["symbol"]
	if len(got) != 2 || got[0] != "BTCUSDT" || got[1] != "ETHUSDT" {
		t.Fatalf("duplicate values not preserved in order: %v", got)
	}
	// The signature is over the exact pre-signature payload, which never contains
	// the signature parameter.
	if a.Signature != SignHMACSHA256(secret, a.Payload) {
		t.Fatalf("signature is not over the pre-signature payload")
	}
	if strings.Contains(a.Payload, "signature=") {
		t.Fatalf("pre-signature payload must not contain signature: %q", a.Payload)
	}
}

// --- follow-up 2: SignHMACSHA256 is the raw primitive — it does NOT validate.
// Empty secret and/or empty payload still produce a deterministic 64-hex digest;
// rejection of those inputs is the higher-level helpers' job, not the
// primitive's. This makes that boundary explicit. ---

func TestSignHMACSHA256EmptyInputsAreExplicit(t *testing.T) {
	// Empty secret: the primitive computes a normal HMAC with a zero-length key.
	emptySecret := SignHMACSHA256(nil, "timestamp=1")
	if len(emptySecret) != 64 {
		t.Fatalf("empty-secret HMAC should be a 64-hex digest, got %q", emptySecret)
	}
	if SignHMACSHA256([]byte{}, "timestamp=1") != emptySecret {
		t.Fatalf("nil and empty []byte secret must hash identically")
	}

	// Empty payload: likewise accepted and deterministic.
	emptyPayload := SignHMACSHA256([]byte("k"), "")
	if len(emptyPayload) != 64 || SignHMACSHA256([]byte("k"), "") != emptyPayload {
		t.Fatalf("empty-payload HMAC should be a deterministic 64-hex digest")
	}

	// The guarded wrappers, by contrast, reject these inputs explicitly.
	if _, err := SignRawQuery(nil, "timestamp=1"); !errors.Is(err, ErrEmptySecret) {
		t.Errorf("SignRawQuery(nil secret): got %v want ErrEmptySecret", err)
	}
	if _, err := SignRawQuery([]byte("k"), ""); !errors.Is(err, ErrEmptyPayload) {
		t.Errorf("SignRawQuery(empty payload): got %v want ErrEmptyPayload", err)
	}
}

// --- follow-up 4: fractional recvWindow durations truncate to whole
// milliseconds, deterministically, and never silently become 0 ---

func TestPrepareSignedQueryFractionalRecvWindowTruncates(t *testing.T) {
	secret := []byte("fake-secret-value")
	cases := []struct {
		rw   time.Duration
		want string
	}{
		{1500 * time.Microsecond, "1"},       // 1.5ms → 1ms (floored toward zero, never 0)
		{5000500 * time.Microsecond, "5000"}, // 5000.5ms → 5000ms
		{time.Millisecond, "1"},              // exact lower bound
	}
	for _, tc := range cases {
		out, err := PrepareSignedQuery(secret, SignRequest{Timestamp: 1, RecvWindow: tc.rw})
		if err != nil {
			t.Fatalf("recvWindow %v: unexpected error %v", tc.rw, err)
		}
		parsed, _ := url.ParseQuery(out.Payload)
		if got := parsed.Get("recvWindow"); got != tc.want {
			t.Errorf("recvWindow %v → %q, want %q (whole-ms truncation)", tc.rw, got, tc.want)
		}
	}

	// A positive sub-millisecond value is rejected rather than truncating to 0
	// (covered by TestSigningValidation's 500µs case); here we pin determinism of
	// a representable fractional value.
	a, _ := PrepareSignedQuery(secret, SignRequest{Timestamp: 1, RecvWindow: 5000500 * time.Microsecond})
	b, _ := PrepareSignedQuery(secret, SignRequest{Timestamp: 1, RecvWindow: 5000500 * time.Microsecond})
	if a.Encoded != b.Encoded {
		t.Fatalf("fractional recvWindow not deterministic:\n %q\n %q", a.Encoded, b.Encoded)
	}
}
