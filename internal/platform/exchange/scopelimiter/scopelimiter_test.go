package scopelimiter

// Per-scope cooldown ownership over official-shaped fixtures. Proves each venue's
// rate-limit header/error trips ONLY its own axis (account-order vs account vs IP
// vs address), that a cooldown on one axis never blocks another axis or another
// identity, that finite cooldowns auto-clear on expiry and extend monotonically,
// and that Retry-After / X-Bapi-Limit-Reset-Timestamp timing is honored.

import (
	"net/http"
	"strconv"
	"testing"
	"time"
)

func fixedClock(t time.Time) (func() time.Time, *time.Time) {
	cur := t
	return func() time.Time { return cur }, &cur
}

func TestRemainingCarriesExactFiniteCooldownIntoProactiveSchedulers(t *testing.T) {
	base := time.Unix(1_753_228_800, 0).UTC()
	now, cur := fixedClock(base)
	limiter := NewLimiter(now)
	scope := Scope{Venue: "bybit", Class: ClassAccount, Identity: "uid"}
	limiter.Trip(scope, base.Add(7*time.Second), "fixture_429")

	if remaining, reason := limiter.Remaining(scope); remaining != 7*time.Second || reason != "fixture_429" {
		t.Fatalf("remaining = %v/%q, want 7s/fixture_429", remaining, reason)
	}
	*cur = base.Add(3 * time.Second)
	if remaining, _ := limiter.Remaining(scope); remaining != 4*time.Second {
		t.Fatalf("remaining after clock advance = %v, want 4s", remaining)
	}
	*cur = base.Add(7 * time.Second)
	if remaining, reason := limiter.Remaining(scope); remaining != 0 || reason != "" {
		t.Fatalf("expired remaining = %v/%q, want cleared", remaining, reason)
	}
}

func TestBinance1015IsAccountOrderScopedNotIP(t *testing.T) {
	base := time.Unix(1753228800, 0).UTC()
	now, cur := fixedClock(base)
	l := NewLimiter(now)
	l.ObserveBinance("binance_usdm", "acctA", 200, http.Header{}, -1015)

	// The account-order axis for acctA is blocked; the IP axis and another
	// account are NOT.
	if active, _ := l.Active(Scope{Venue: "binance_usdm", Class: ClassAccountOrder, Identity: "acctA"}); !active {
		t.Fatal("-1015 must arm the account-order cooldown for acctA")
	}
	if active, _ := l.Active(Scope{Venue: "binance_usdm", Class: ClassIP}); active {
		t.Fatal("-1015 (account order count) must NOT block the IP axis")
	}
	if active, _ := l.Active(Scope{Venue: "binance_usdm", Class: ClassAccountOrder, Identity: "acctB"}); active {
		t.Fatal("-1015 for acctA must NOT block acctB")
	}
	// Auto-clears after the finite floor.
	*cur = base.Add(rateLimitFloor + time.Second)
	if active, _ := l.Active(Scope{Venue: "binance_usdm", Class: ClassAccountOrder, Identity: "acctA"}); active {
		t.Fatal("the account-order cooldown must auto-clear on expiry")
	}
}

func TestBinance418IsIPScopedMinimumTwoMinutesHonorsRetryAfter(t *testing.T) {
	base := time.Unix(1753228800, 0).UTC()
	now, cur := fixedClock(base)
	l := NewLimiter(now)
	// 418 with no Retry-After -> at least the documented 2-minute minimum.
	l.ObserveBinance("binance_usdm", "acctA", http.StatusTeapot, http.Header{}, 0)
	if active, reason := l.Active(Scope{Venue: "binance_usdm", Class: ClassIP}); !active || reason != "binance_418_ip_ban" {
		t.Fatalf("418 must arm the IP ban, got active=%v reason=%q", active, reason)
	}
	*cur = base.Add(binance418Min - time.Second)
	if active, _ := l.Active(Scope{Venue: "binance_usdm", Class: ClassIP}); !active {
		t.Fatal("the 418 IP ban must last at least 2 minutes")
	}
	// A longer Retry-After extends monotonically.
	l.ObserveBinance("binance_usdm", "acctA", http.StatusTeapot, http.Header{"Retry-After": {"600"}}, 0)
	*cur = base.Add(3 * time.Minute)
	if active, _ := l.Active(Scope{Venue: "binance_usdm", Class: ClassIP}); !active {
		t.Fatal("a 600s Retry-After must extend the IP ban past 3 minutes")
	}
}

func TestBybit10006IsUIDScopedHonorsResetTimestamp(t *testing.T) {
	base := time.Unix(1753228800, 0).UTC()
	now, cur := fixedClock(base)
	l := NewLimiter(now)
	resetMs := base.Add(90 * time.Second).UnixMilli()
	header := http.Header{"X-Bapi-Limit-Reset-Timestamp": {strconv.FormatInt(resetMs, 10)}}
	l.ObserveBybit("bybit", "uidA", 200, 10006, header)

	if active, _ := l.Active(Scope{Venue: "bybit", Class: ClassAccount, Identity: "uidA"}); !active {
		t.Fatal("retCode 10006 must arm the UID cooldown")
	}
	if active, _ := l.Active(Scope{Venue: "bybit", Class: ClassIP}); active {
		t.Fatal("a UID rate limit must NOT block the IP axis")
	}
	*cur = base.Add(80 * time.Second) // before the reset timestamp
	if active, _ := l.Active(Scope{Venue: "bybit", Class: ClassAccount, Identity: "uidA"}); !active {
		t.Fatal("the UID cooldown must hold until the X-Bapi-Limit-Reset-Timestamp")
	}
	*cur = base.Add(95 * time.Second) // after the reset timestamp
	if active, _ := l.Active(Scope{Venue: "bybit", Class: ClassAccount, Identity: "uidA"}); active {
		t.Fatal("the UID cooldown must clear at the reset timestamp")
	}
}

func TestBybit403IsIPScopedTenMinuteFloor(t *testing.T) {
	base := time.Unix(1753228800, 0).UTC()
	now, cur := fixedClock(base)
	l := NewLimiter(now)
	l.ObserveBybit("bybit", "uidA", http.StatusForbidden, 0, http.Header{})
	if active, _ := l.Active(Scope{Venue: "bybit", Class: ClassIP}); !active {
		t.Fatal("HTTP 403 must arm the IP cooldown")
	}
	*cur = base.Add(bybitIPFloor - time.Second)
	if active, _ := l.Active(Scope{Venue: "bybit", Class: ClassIP}); !active {
		t.Fatal("the Bybit IP cooldown must last at least 10 minutes")
	}
}

func TestOKX50011And50061Scopes(t *testing.T) {
	base := time.Unix(1753228800, 0).UTC()
	now, _ := fixedClock(base)
	l := NewLimiter(now)
	l.ObserveOKX("okx", "uidA", 50011)
	l.ObserveOKX("okx", "uidA", 50061)
	if active, _ := l.Active(Scope{Venue: "okx", Class: ClassAccount, Identity: "uidA"}); !active {
		t.Fatal("50011 must arm the account (User-ID) cooldown")
	}
	if active, _ := l.Active(Scope{Venue: "okx", Class: ClassAccountOrder, Identity: "uidA"}); !active {
		t.Fatal("50061 must arm the account-order cooldown")
	}
	// A different sub-account UID is unaffected.
	if active, _ := l.Active(Scope{Venue: "okx", Class: ClassAccount, Identity: "uidB"}); active {
		t.Fatal("an OKX rate limit for uidA must not block uidB")
	}
}

func TestHyperliquidAddressThrottleIsAddressScoped(t *testing.T) {
	base := time.Unix(1753228800, 0).UTC()
	now, cur := fixedClock(base)
	l := NewLimiter(now)
	l.ObserveHyperliquidThrottle("hyperliquid", "0xAAA")
	if active, _ := l.Active(Scope{Venue: "hyperliquid", Class: ClassAddress, Identity: "0xAAA"}); !active {
		t.Fatal("the HL address throttle must arm the address cooldown")
	}
	if active, _ := l.Active(Scope{Venue: "hyperliquid", Class: ClassAddress, Identity: "0xBBB"}); active {
		t.Fatal("an address throttle for 0xAAA must not block 0xBBB")
	}
	*cur = base.Add(hlThrottleFloor + time.Second)
	if active, _ := l.Active(Scope{Venue: "hyperliquid", Class: ClassAddress, Identity: "0xAAA"}); active {
		t.Fatal("the HL address throttle (1/10s) must auto-clear after 10s")
	}
}

func TestClearReturnsFirstActiveReasonAndIsScoped(t *testing.T) {
	base := time.Unix(1753228800, 0).UTC()
	now, _ := fixedClock(base)
	l := NewLimiter(now)
	l.ObserveBinance("binance_usdm", "acctA", 200, http.Header{}, -1015)

	// A record whose scopes include the blocked account-order axis is not clear.
	clear, reason := l.Clear(
		Scope{Venue: "binance_usdm", Class: ClassIP},
		Scope{Venue: "binance_usdm", Class: ClassAccountOrder, Identity: "acctA"},
	)
	if clear || reason == "" {
		t.Fatalf("Clear must report the active account-order cooldown, got clear=%v reason=%q", clear, reason)
	}
	// A record on a DIFFERENT account is clear (scope isolation).
	if clear, _ := l.Clear(
		Scope{Venue: "binance_usdm", Class: ClassIP},
		Scope{Venue: "binance_usdm", Class: ClassAccountOrder, Identity: "acctB"},
	); !clear {
		t.Fatal("a different account must be admission-clear")
	}
	// An empty scope list is clear.
	if clear, _ := l.Clear(); !clear {
		t.Fatal("no scopes => clear")
	}
}

// TestOfficialFloorsMatchTheDocumentedMinimums pins the floors to LITERAL
// durations, not to the constants themselves.
//
// The behavioural tests assert against the constants (`base.Add(bybitIPFloor -
// time.Second)`), so shortening a floor moves the test with the code and the
// change is invisible. These are documented venue minimums, and a shortened
// floor means resuming into a ban the venue is still enforcing:
//
//	Binance  "IP bans ... scale in duration ... from 2 MINUTES to 3 days" (418)
//	Bybit    HTTP 403 "access too frequent" -> "wait for at least 10 MINUTES"
//	HL       a rate-limited address is "allowed one request every 10 SECONDS"
func TestOfficialFloorsMatchTheDocumentedMinimums(t *testing.T) {
	cases := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"binance_418_ip_ban_minimum", binance418Min, 2 * time.Minute},
		{"bybit_403_ip_rate_limit_minimum", bybitIPFloor, 10 * time.Minute},
		{"hyperliquid_address_throttle", hlThrottleFloor, 10 * time.Second},
		{"unspecified_rate_limit_fallback", rateLimitFloor, 60 * time.Second},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want the documented %v — a shorter cooldown resumes into a ban "+
				"the venue is still enforcing", tc.name, tc.got, tc.want)
		}
	}
}
