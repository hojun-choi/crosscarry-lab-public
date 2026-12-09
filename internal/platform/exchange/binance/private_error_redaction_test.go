package binance

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

func TestCommonHTTPNon2xxErrorAllowlistDoesNotLeakBody(t *testing.T) {
	const body = `{"code":-2015,"msg":"rejected","apiKey":"BINANCE_KEY_VALUE","secret":"BINANCE_SECRET_VALUE","signature":"BINANCE_SIGNATURE_VALUE","passphrase":"BINANCE_PASSPHRASE_VALUE","address":"0x1111111111111111111111111111111111111111","vaultAddress":"0x2222222222222222222222222222222222222222","builder":{"b":"BUILDER_VALUE"},"nonce":1700000000000,"signedAction":{"type":"order","value":"SIGNED_ACTION_VALUE"},"authorization":"Bearer AUTHORIZATION_VALUE","query":"symbol=BTCUSDT&signature=QUERY_SIGNATURE_VALUE","payload":{"nested":"NESTED_PAYLOAD_VALUE"},"webhookUrl":"https://discord.example/api/webhooks/WEBHOOK_VALUE"}`
	c := clientWith(func(*http.Request) (*http.Response, error) {
		return respWith(http.StatusUnauthorized, nil, body), nil
	})
	res, err := c.Do(context.Background(), RequestSpec{Name: "private", Path: "/fapi/v3/account"})
	if err == nil {
		t.Fatal("non-2xx response must fail")
	}
	blob := err.Error() + "|" + res.BodySnippet + "|" + res.BinanceMsg
	for _, want := range []string{"status=401", "code=-2015"} {
		if !strings.Contains(blob, want) {
			t.Fatalf("safe result %q does not contain %q", blob, want)
		}
	}
	for _, forbidden := range []string{
		"body=", "apiKey", "BINANCE_KEY_VALUE", "secret", "BINANCE_SECRET_VALUE",
		"signature", "BINANCE_SIGNATURE_VALUE", "passphrase", "BINANCE_PASSPHRASE_VALUE",
		"0x1111111111111111111111111111111111111111",
		"0x2222222222222222222222222222222222222222",
		"builder", "BUILDER_VALUE", "nonce", "signedAction", "SIGNED_ACTION_VALUE",
		"authorization", "AUTHORIZATION_VALUE", "QUERY_SIGNATURE_VALUE",
		"payload", "NESTED_PAYLOAD_VALUE", "webhook", "WEBHOOK_VALUE",
	} {
		if strings.Contains(blob, forbidden) {
			t.Fatalf("common HTTP result leaked %q: %s", forbidden, blob)
		}
	}
}
