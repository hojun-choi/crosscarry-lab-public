package ledger

import "testing"

func BenchmarkCanonicalJSON(b *testing.B) {
	record := map[string]any{
		"symbol":   "XYZ",
		"sequence": int64(42),
		"amount":   map[string]any{"price": "1.250", "quantity": "2.000"},
		"tags":     []any{"open", "demo"},
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := CanonicalJSON(record); err != nil {
			b.Fatal(err)
		}
	}
}
