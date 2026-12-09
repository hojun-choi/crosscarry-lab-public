package ledger

// canonical.go — 정규 JSON 직렬화와 해시. 패키지 설명은 doc.go 참고.
//
// The plan pins RFC 8785 (JSON Canonicalization Scheme) as the canonical
// serialization. Full JCS number canonicalization is the ES6
// Number::toString algorithm over IEEE-754 doubles — a rule this ledger
// sidesteps STRUCTURALLY: floating-point values are FORBIDDEN in ledger
// payloads (quantities/prices travel as decimal strings; counters as
// integers within the 2^53-1 safe range). Over that value domain —
// ASCII-keyed objects, strings, safe integers, booleans, null, arrays — the
// encoding below (sorted keys, minimal JSON string escaping, plain base-10
// integers, no insignificant whitespace) is exactly the RFC 8785 output.
// Any value outside the domain fails closed rather than canonicalizing
// approximately.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

// ErrNotCanonicalizable wraps every canonical-encoding refusal.
var ErrNotCanonicalizable = errors.New("hedge ledger: value not canonicalizable")

// maxSafeInteger is the ES6 Number.MAX_SAFE_INTEGER (2^53-1): the largest
// integer whose JCS serialization is trivially its base-10 form.
const maxSafeInteger = 1<<53 - 1

// CanonicalJSON serializes v into RFC 8785 canonical bytes over the ledger's
// restricted value domain. Fail-closed on floats, non-ASCII object keys,
// unsafe integers, and unknown types.
func CanonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeCanonical(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonical(buf *bytes.Buffer, v any) error {
	switch t := v.(type) {
	case nil:
		buf.WriteString("null")
		return nil
	case bool:
		if t {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
		return nil
	case string:
		return writeCanonicalString(buf, t)
	case int:
		return writeCanonicalInt(buf, int64(t))
	case int64:
		return writeCanonicalInt(buf, t)
	case uint32:
		return writeCanonicalInt(buf, int64(t))
	case uint64:
		if t > maxSafeInteger {
			return fmt.Errorf("%w: uint64 %d above 2^53-1", ErrNotCanonicalizable, t)
		}
		fmt.Fprintf(buf, "%d", t)
		return nil
	case json.Number:
		// Replay path: accept integers only (the write path never emits
		// non-integer numbers).
		i, err := t.Int64()
		if err != nil {
			return fmt.Errorf("%w: non-integer number %q", ErrNotCanonicalizable, t.String())
		}
		return writeCanonicalInt(buf, i)
	case float32, float64:
		return fmt.Errorf("%w: floating-point values are forbidden in ledger payloads (use decimal strings)", ErrNotCanonicalizable)
	case []any:
		buf.WriteByte('[')
		for i, item := range t {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonical(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			for _, r := range k {
				if r > 0x7f {
					return fmt.Errorf("%w: non-ASCII object key %q (the ASCII-key restriction keeps byte order == UTF-16 order)", ErrNotCanonicalizable, k)
				}
			}
			keys = append(keys, k)
		}
		sort.Strings(keys) // byte order == UTF-16 code-unit order for ASCII keys
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalString(buf, k); err != nil {
				return err
			}
			buf.WriteByte(':')
			if err := writeCanonical(buf, t[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
		return nil
	default:
		return fmt.Errorf("%w: unsupported type %T", ErrNotCanonicalizable, v)
	}
}

func writeCanonicalInt(buf *bytes.Buffer, i int64) error {
	if i > maxSafeInteger || i < -maxSafeInteger {
		return fmt.Errorf("%w: integer %d outside the 2^53-1 safe range", ErrNotCanonicalizable, i)
	}
	fmt.Fprintf(buf, "%d", i)
	return nil
}

// writeCanonicalString emits the RFC 8785 string serialization: the JSON
// minimal-escape form (control characters via the shortest escapes, no HTML
// escaping). encoding/json with SetEscapeHTML(false) produces exactly that.
func writeCanonicalString(buf *bytes.Buffer, s string) error {
	var tmp bytes.Buffer
	enc := json.NewEncoder(&tmp)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return fmt.Errorf("%w: string encode: %v", ErrNotCanonicalizable, err)
	}
	b := tmp.Bytes()
	// Encoder appends a trailing newline; strip it.
	buf.Write(bytes.TrimRight(b, "\n"))
	return nil
}

// HashHex returns the lowercase-hex SHA-256 of b.
func HashHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
