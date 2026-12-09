package ledger

// canonical_test.go — canonical/hash vectors: fixed golden output,
// sorted keys, minimal escaping, integer bounds, float refusal.

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestCanonicalGoldenVector(t *testing.T) {
	in := map[string]any{
		"zeta":  "z",
		"alpha": int64(42),
		"nested": map[string]any{
			"b": true,
			"a": nil,
			"q": "0.5", // quantities are decimal STRINGS
		},
		"list": []any{"x", int64(1), false},
	}
	got, err := CanonicalJSON(in)
	if err != nil {
		t.Fatalf("canonical: %v", err)
	}
	want := `{"alpha":42,"list":["x",1,false],"nested":{"a":null,"b":true,"q":"0.5"},"zeta":"z"}`
	if string(got) != want {
		t.Fatalf("canonical = %s, want %s", got, want)
	}
	// Deterministic across runs (map iteration order must not leak).
	for i := 0; i < 20; i++ {
		again, err := CanonicalJSON(in)
		if err != nil || string(again) != want {
			t.Fatalf("canonical run %d differs: %s err=%v", i, again, err)
		}
	}
	// The canonical form must round-trip as ordinary JSON.
	var back map[string]any
	if err := json.Unmarshal(got, &back); err != nil {
		t.Fatalf("canonical output is not valid JSON: %v", err)
	}
}

func TestCanonicalStringEscaping(t *testing.T) {
	got, err := CanonicalJSON(map[string]any{"s": "a\"b\\c\nd\te<&>"})
	if err != nil {
		t.Fatalf("canonical: %v", err)
	}
	// Minimal escaping: quote, backslash, control chars; NO HTML escaping.
	want := `{"s":"a\"b\\c\nd\te<&>"}`
	if string(got) != want {
		t.Fatalf("escaping = %s, want %s", got, want)
	}
}

func TestCanonicalRejectsFloats(t *testing.T) {
	for name, v := range map[string]any{
		"float_value":  map[string]any{"q": 0.5},
		"float32":      map[string]any{"q": float32(1)},
		"nested_float": map[string]any{"a": []any{1.5}},
	} {
		if _, err := CanonicalJSON(v); err == nil || !errors.Is(err, ErrNotCanonicalizable) {
			t.Fatalf("%s: floats must be refused, got err=%v", name, err)
		}
	}
}

func TestCanonicalIntegerBounds(t *testing.T) {
	if _, err := CanonicalJSON(map[string]any{"n": int64(1<<53 - 1)}); err != nil {
		t.Fatalf("max safe integer refused: %v", err)
	}
	if _, err := CanonicalJSON(map[string]any{"n": int64(1 << 53)}); err == nil {
		t.Fatal("2^53 must be refused")
	}
	if _, err := CanonicalJSON(map[string]any{"n": uint64(1 << 60)}); err == nil {
		t.Fatal("large uint64 must be refused")
	}
	if _, err := CanonicalJSON(map[string]any{"n": json.Number("3.14")}); err == nil {
		t.Fatal("non-integer json.Number must be refused")
	}
}

func TestCanonicalRejectsNonASCIIKeys(t *testing.T) {
	if _, err := CanonicalJSON(map[string]any{"수량": "1"}); err == nil || !errors.Is(err, ErrNotCanonicalizable) {
		t.Fatal("non-ASCII object keys must be refused (UTF-16 ordering guarantee)")
	}
	// Non-ASCII VALUES are fine.
	if _, err := CanonicalJSON(map[string]any{"label": "수동 모드"}); err != nil {
		t.Fatalf("non-ASCII string value refused: %v", err)
	}
}

func TestCanonicalRejectsUnknownTypes(t *testing.T) {
	type odd struct{ X int }
	if _, err := CanonicalJSON(map[string]any{"v": odd{1}}); err == nil {
		t.Fatal("struct values must be refused")
	}
	if _, err := CanonicalJSON(map[string]any{"v": map[int]string{1: "x"}}); err == nil {
		t.Fatal("non-string-keyed maps must be refused")
	}
}

// TestRecordHashHexShape exercises HashHex directly (the Record hash-chain
// fields/methods it used to validate — PreviousHash, Hash,
// canonicalWithoutHash, sealed — no longer exist: the ledger is in-memory
// only and never chains or seals a record for disk).
func TestRecordHashHexShape(t *testing.T) {
	canonical, err := CanonicalJSON(map[string]any{"pair": "BTC", "spot_venue": "binance_spot"})
	if err != nil {
		t.Fatalf("canonical: %v", err)
	}
	h1 := HashHex(canonical)
	if len(h1) != 64 || strings.ToLower(h1) != h1 {
		t.Fatalf("hash shape: %q", h1)
	}
}
