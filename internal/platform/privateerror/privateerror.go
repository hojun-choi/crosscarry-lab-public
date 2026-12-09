// privateerror.go — 허용 항목만 담는 오류 봉투와 그 디코더.
// 패키지 설명은 doc.go 참고.
package privateerror

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxCodeBytes    = 48
	maxMessageBytes = 200
	maxTextBytes    = 240
	// maxErrorBodyBytes limits hostile gateway/error responses before decoding.
	// Success bodies keep their endpoint contract and are not truncated here.
	maxErrorBodyBytes = 64 * 1024
)

var (
	codePattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:+-]{0,47}$|^-[0-9]{1,47}$`)
	venuePattern = regexp.MustCompile(`^[a-z0-9_-]{1,24}$`)
	urlPattern   = regexp.MustCompile(`(?i)(?:https?|wss?)://[^\s"'<>]+`)
	hexAddress   = regexp.MustCompile(`(?i)\b0x[0-9a-f]{16,}\b`)
	statusToken  = regexp.MustCompile(`(?i)\b(?:http[\s_-]*)?status\s*=?\s*([1-5][0-9]{2})\b`)

	// These labels identify material that may authenticate a request, identify
	// a private account, or reconstruct a signed action. A message containing
	// one is discarded rather than partially redacted: operator diagnostics
	// retain the HTTP status and safe venue code without risking a missed value.
	sensitiveMessage = regexp.MustCompile(`(?i)(api[\s_-]*key|access[\s_-]*key|secret|signature|passphrase|authorization|bearer|vault[\s_-]*address|\baddress\b|builder|\bnonce\b|signed[\s_-]*action|signed[\s_-]*payload|\bpayload\b|webhook|private[\s_-]*key|credential|x-bapi|ok-access|x-mbx)`)
)

// Error is the only error shape private HTTP clients should expose for a
// non-2xx response. Code and Message came from explicit venue-root allowlists.
type Error struct {
	Venue   string
	Status  int
	Code    string
	Message string
	Reason  string
}

// ReadBody reads a response while bounding non-2xx bodies before allocation.
// It is intended for credential-bearing clients that still need the safe
// code/message envelope for rate-limit and operator classification.
func ReadBody(status int, reader io.Reader) ([]byte, error) {
	if status >= 200 && status <= 299 {
		return io.ReadAll(reader)
	}
	return io.ReadAll(io.LimitReader(reader, maxErrorBodyBytes))
}

func (e *Error) Error() string {
	parts := []string{
		strings.ToLower(strings.TrimSpace(e.Venue)),
		"private",
		"http",
		fmt.Sprintf("status=%d", e.Status),
	}
	if e.Code != "" {
		parts = append(parts, "code="+e.Code)
	}
	parts = append(parts, "reason="+e.Reason)
	if e.Message != "" {
		parts = append(parts, "msg="+strconv.Quote(e.Message))
	}
	return strings.Join(parts, " ")
}

// New decodes only the documented root error fields for venue and returns a
// typed error that does not retain body or any unknown/nested JSON member.
func New(venue string, status int, body []byte) error {
	code, message, decoded := Decode(venue, body)
	reason := "private_http_rejected"
	if !decoded {
		reason = "private_http_invalid_error_envelope"
	}
	return &Error{
		Venue:   cleanVenue(venue),
		Status:  status,
		Code:    code,
		Message: message,
		Reason:  reason,
	}
}

// Summary returns the same allowlisted facts as New for storage in a
// diagnostic field that historically held a raw response-body snippet.
func Summary(venue string, status int, body []byte) string {
	return New(venue, status, body).Error()
}

// BodySummary is the status-independent safe replacement for legacy helpers
// that returned a raw response-body snippet while the caller formatted status.
func BodySummary(venue string, body []byte) string {
	code, message, decoded := Decode(venue, body)
	parts := make([]string, 0, 3)
	if code != "" {
		parts = append(parts, "code="+code)
	}
	if message != "" {
		parts = append(parts, "msg="+strconv.Quote(message))
	}
	if len(parts) == 0 {
		reason := "private_http_rejected"
		if !decoded {
			reason = "private_http_invalid_error_envelope"
		}
		parts = append(parts, "reason="+reason)
	}
	return strings.Join(parts, " ")
}

// Decode extracts only venue-documented, top-level error code/message fields.
// Unknown fields and all nested data are ignored. decoded reports whether body
// was a JSON object, not whether it contained either optional safe field.
func Decode(venue string, body []byte) (code, message string, decoded bool) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var root map[string]json.RawMessage
	if err := dec.Decode(&root); err != nil || root == nil {
		return "", "", false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return "", "", false
	}

	switch cleanVenue(venue) {
	case "bybit":
		code = decodeCode(root["retCode"])
		message = decodeMessage(root["retMsg"])
	case "okx":
		code = decodeCode(root["code"])
		message = decodeMessage(root["msg"])
	case "binance":
		code = decodeCode(root["code"])
		message = decodeMessage(root["msg"])
	case "hyperliquid":
		// Hyperliquid's non-2xx format is not a stable private API contract.
		// Accept only conventional root machine-code/message fields when a
		// gateway supplies them; otherwise status + generic reason is retained.
		code = firstNonEmpty(decodeCode(root["code"]), decodeCode(root["status"]))
		message = firstNonEmpty(decodeMessage(root["msg"]), decodeMessage(root["error"]))
	default:
		code = decodeCode(root["code"])
		message = decodeMessage(root["msg"])
	}
	return code, message, true
}

// Message sanitizes a venue message already separated from its surrounding
// response object. Suspicious strings are dropped; safe strings are
// whitespace-normalized and UTF-8 bounded.
func Message(message string) string {
	value := strings.Join(strings.Fields(strings.ToValidUTF8(message, "")), " ")
	if value == "" || sensitiveMessage.MatchString(value) || urlPattern.MatchString(value) || hexAddress.MatchString(value) ||
		strings.ContainsAny(value, "{}[]") {
		return ""
	}
	return boundUTF8(value, maxMessageBytes)
}

// Text is a last-line sanitizer for errors crossing into logs, lifecycle
// events, API DTOs, browser frames, or operator evidence. It preserves an
// ordinary safe error, strips a legacy "body=..." suffix, redacts absolute
// URLs, and fail-closes any remaining sensitive/payload-like text.
func Text(input string) string {
	value := strings.Join(strings.Fields(strings.ToValidUTF8(input, "")), " ")
	if value == "" {
		return ""
	}
	if idx := strings.Index(strings.ToLower(value), " body="); idx >= 0 {
		value = strings.TrimSpace(value[:idx]) + " reason=private_response_redacted"
	}
	value = urlPattern.ReplaceAllStringFunc(value, redactURL)
	if sensitiveMessage.MatchString(value) || hexAddress.MatchString(value) || strings.ContainsAny(value, "{}") {
		status := ""
		if match := statusToken.FindStringSubmatch(value); len(match) == 2 {
			status = " status=" + match[1]
		}
		return "private_error_redacted" + status
	}
	return boundUTF8(value, maxTextBytes)
}

func redactURL(raw string) string {
	trimmed := strings.TrimRight(raw, ".,;:")
	suffix := raw[len(trimmed):]
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" {
		return "[redacted-url]" + suffix
	}
	return parsed.Scheme + "://" + parsed.Host + "/[redacted]" + suffix
}

func decodeCode(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		var number json.Number
		if err := json.Unmarshal(raw, &number); err != nil {
			return ""
		}
		text = number.String()
	}
	text = strings.TrimSpace(text)
	if len(text) > maxCodeBytes || !codePattern.MatchString(text) {
		return ""
	}
	return text
}

func decodeMessage(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var message string
	if json.Unmarshal(raw, &message) != nil {
		return ""
	}
	return Message(message)
}

func cleanVenue(venue string) string {
	venue = strings.ToLower(strings.TrimSpace(venue))
	if !venuePattern.MatchString(venue) {
		return "venue"
	}
	return venue
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func boundUTF8(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	value = value[:limit]
	for !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value + "...(truncated)"
}
