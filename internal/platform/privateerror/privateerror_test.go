package privateerror

import (
	"strings"
	"testing"
)

func TestNewKeepsOnlyAllowlistedRootFields(t *testing.T) {
	body := []byte(`{"code":"50113","msg":"ordinary rejection","apiKey":"KEY_VALUE","nested":{"code":"NESTED_CODE","msg":"NESTED_MESSAGE"},"payload":{"secret":"SECRET_VALUE"}}`)
	got := New("okx", 401, body).Error()
	for _, want := range []string{"okx", "status=401", "code=50113", `msg="ordinary rejection"`} {
		if !strings.Contains(got, want) {
			t.Fatalf("error %q missing %q", got, want)
		}
	}
	for _, forbidden := range []string{"KEY_VALUE", "NESTED_CODE", "NESTED_MESSAGE", "SECRET_VALUE", "payload", "body="} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("error leaked %q: %s", forbidden, got)
		}
	}
}

func TestNewRejectsSuspiciousMessageAndMalformedBody(t *testing.T) {
	suspicious := New("binance", 401, []byte(`{"code":-2015,"msg":"authorization: Bearer TOKEN_VALUE"}`)).Error()
	if strings.Contains(suspicious, "TOKEN_VALUE") || strings.Contains(suspicious, "authorization") || !strings.Contains(suspicious, "code=-2015") {
		t.Fatalf("suspicious message was not fail-closed: %s", suspicious)
	}
	malformed := New("hyperliquid", 502, []byte(`not-json apiKey=KEY_VALUE`)).Error()
	if strings.Contains(malformed, "KEY_VALUE") || !strings.Contains(malformed, "reason=private_http_invalid_error_envelope") {
		t.Fatalf("malformed body was not generic: %s", malformed)
	}
}

func TestTextStripsLegacyBodyAndSensitiveMaterial(t *testing.T) {
	got := Text(`okx private status=401 body={"apiKey":"KEY_VALUE"}`)
	if got != "okx private status=401 reason=private_response_redacted" {
		t.Fatalf("legacy body sanitizer = %q", got)
	}
	if Text("short safe error") != "short safe error" {
		t.Fatal("ordinary safe errors must remain useful")
	}
}

func TestReadBodyBoundsNon2xxButNotSuccess(t *testing.T) {
	huge := strings.Repeat("x", maxErrorBodyBytes*2)
	got, err := ReadBody(500, strings.NewReader(huge))
	if err != nil || len(got) != maxErrorBodyBytes {
		t.Fatalf("non-2xx read len=%d err=%v", len(got), err)
	}
	got, err = ReadBody(200, strings.NewReader(huge))
	if err != nil || len(got) != len(huge) {
		t.Fatalf("success read len=%d err=%v", len(got), err)
	}
}
