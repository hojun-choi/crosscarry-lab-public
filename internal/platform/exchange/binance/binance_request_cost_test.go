package binance

// binance_request_cost_test.go — CP7. 요청 가중치는 경로가 아니라 (경로, 메서드)로
// 정해진다.
//
// 이전 표는 경로만 봤다. /api/v3/order 하나에 주문 넣기(POST)·조회(GET)·취소
// (DELETE)가 모두 걸려 있는데 공식 가중치는 각각 1·4·1 이므로, 한 숫자로는 셋 중
// 최소 둘이 틀린다. 그리고 틀리는 방향이 둘 다 나쁘다:
//
//   과다 청구  주문 경로가 실제보다 빨리 예산을 소진한다. 상장 진입은 5슬롯이
//              동시에 현물·선물 주문을 내는 순간이고, 거기서 우리 쪽 예산이
//              거래소가 받아줄 주문을 막으면 그건 우리가 만든 지연이다.
//   과소 청구  429/418 을 우리가 스스로 부른다. 공유 쿨다운이 걸리면 그 계정의
//              모든 읽기까지 함께 멈춘다.
//
// 아래 표의 숫자는 전부 2026-08-05 에 바이낸스 공식 문서에서 직접 확인한 값이다.
// 출처는 binance_rest_exec.go 의 표 주석에 경로별로 적혀 있다. 확인하지 못한
// 경로는 이 테스트가 다루지 않는다 — 추측한 숫자를 검증된 숫자처럼 고정하면
// 다음 사람이 그것을 확인된 사실로 읽는다.

import (
	"net/http"
	"net/url"
	"testing"
)

func TestOpenOrdersRequestCostDistinguishesMaximumCoverageFromSingleSymbol(t *testing.T) {
	cases := []struct {
		name    string
		product Product
		path    string
		params  url.Values
		want    int
	}{
		{"spot account wide", ProductSpot, "/api/v3/openOrders", url.Values{}, 80},
		{"spot one symbol", ProductSpot, "/api/v3/openOrders", url.Values{"symbol": {"BTCUSDT"}}, 6},
		{"usdm account wide", ProductFutures, "/fapi/v1/openOrders", url.Values{}, 40},
		{"usdm one symbol", ProductFutures, "/fapi/v1/openOrders", url.Values{"symbol": {"BTCUSDT"}}, 1},
		{"usdm algo account wide", ProductFutures, "/fapi/v1/openAlgoOrders", url.Values{}, 40},
		{"usdm algo one symbol", ProductFutures, "/fapi/v1/openAlgoOrders", url.Values{"symbol": {"BTCUSDT"}}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := binancePrivateRequestCostWithParams(tc.product, http.MethodGet, tc.path, tc.params); got != tc.want {
				t.Fatalf("cost = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestPrivateRequestCostIsMethodAware(t *testing.T) {
	cases := []struct {
		name    string
		product Product
		method  string
		path    string
		want    int
	}{
		// ── SPOT ──
		// 주문 제출은 1 이다. 예전 표는 이 경로 전체에 4 를 물려, 상장 진입이
		// 실제 가중치의 4배를 태웠다.
		{"spot new order", ProductSpot, http.MethodPost, "/api/v3/order", 1},
		{"spot cancel order", ProductSpot, http.MethodDelete, "/api/v3/order", 1},
		// 조회만 4 다.
		{"spot query order", ProductSpot, http.MethodGet, "/api/v3/order", 4},
		{"spot account", ProductSpot, http.MethodGet, "/api/v3/account", 20},
		{"spot allOrders", ProductSpot, http.MethodGet, "/api/v3/allOrders", 20},
		// myTrades 는 orderId 유무로 20/5 이지만, 우리는 파라미터를 보지 않으므로
		// 무거운 쪽을 문다 — 모르는 쪽으로 틀릴 때는 과다 청구가 안전하다.
		{"spot myTrades", ProductSpot, http.MethodGet, "/api/v3/myTrades", 20},
		// 미체결 조회는 표에 없어서 1 로 떨어지고 있었다. 2026-08-10 에 바이낸스
		// 페이지를 세 번 읽었더니 심볼 지정 시 1/3/6 으로 서로 달랐고, 심볼을
		// 빼면 한 자릿수가 더 든다는 점만 일치했다. 이 표의 규칙대로 — 읽기가
		// 모호하면 429 를 부르지 않는 쪽 — 가장 무거운 값을 문다.
		{"spot openOrders", ProductSpot, http.MethodGet, "/api/v3/openOrders", 6},

		// ── USD-M FUTURES ──
		// 문서상 IP 가중치는 0(주문 수 한도만 1)이다. 그래도 1 을 무는 이유는
		// binance_rest_exec.go 주석에 적혀 있다.
		{"futures new order", ProductFutures, http.MethodPost, "/fapi/v1/order", 1},
		{"futures query order", ProductFutures, http.MethodGet, "/fapi/v1/order", 1},
		{"futures allOrders", ProductFutures, http.MethodGet, "/fapi/v1/allOrders", 5},
		{"futures userTrades", ProductFutures, http.MethodGet, "/fapi/v1/userTrades", 5},
		{"futures income", ProductFutures, http.MethodGet, "/fapi/v1/income", 30},
		// 포지션 모드는 읽기가 30, 쓰기가 1 이다 — 30배 차이가 한 경로에 있다.
		{"futures read position mode", ProductFutures, http.MethodGet, "/fapi/v1/positionSide/dual", 30},
		{"futures set position mode", ProductFutures, http.MethodPost, "/fapi/v1/positionSide/dual", 1},
		{"futures balance v3", ProductFutures, http.MethodGet, "/fapi/v3/balance", 5},
		{"futures account v3", ProductFutures, http.MethodGet, "/fapi/v3/account", 5},
		// v2 잔고는 500ms 폴러가 상시로 때리는 이 시스템에서 가장 바쁜 사설
		// 엔드포인트다. 표에 없어서 1 로 떨어지고 있었다 — 5배 과소 청구.
		{"futures balance v2", ProductFutures, http.MethodGet, "/fapi/v2/balance", 5},
		// 심볼 지정 1, 무지정 40. 리더는 항상 심볼을 붙이므로 폴백값과 같지만,
		// 표에 적어야 그게 우연이 아니게 된다.
		{"futures openOrders", ProductFutures, http.MethodGet, "/fapi/v1/openOrders", 1},
		{"futures openAlgoOrders", ProductFutures, http.MethodGet, "/fapi/v1/openAlgoOrders", 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := binancePrivateRequestCost(tc.product, tc.method, tc.path); got != tc.want {
				t.Errorf("%s %s = %d, want %d", tc.method, tc.path, got, tc.want)
			}
		})
	}
}

// 표에 없는 경로는 1 로 떨어진다. 그것이 정답이어서가 아니라, 확인하지 않은
// 숫자를 지어내지 않기 때문이다 — 그리고 그 사실이 눈에 보여야 다음 사람이
// 확인하러 간다.
func TestPrivateRequestCostFallsBackToOneForUnlistedPaths(t *testing.T) {
	if got := binancePrivateRequestCost(ProductSAPI, http.MethodGet, "/sapi/v1/capital/config/getall"); got != 1 {
		t.Errorf("표에 없는 경로 = %d, want 1", got)
	}
}

// 같은 경로에 다른 메서드가 같은 값을 내면 메서드 인지가 아니다. 표가 경로만
// 보던 시절로 조용히 되돌아가는 것을 막는다.
func TestPrivateRequestCostDistinguishesMethodsOnSharedPaths(t *testing.T) {
	shared := []struct {
		product Product
		path    string
		a, b    string
	}{
		{ProductSpot, "/api/v3/order", http.MethodPost, http.MethodGet},
		{ProductFutures, "/fapi/v1/positionSide/dual", http.MethodPost, http.MethodGet},
	}
	for _, tc := range shared {
		costA := binancePrivateRequestCost(tc.product, tc.a, tc.path)
		costB := binancePrivateRequestCost(tc.product, tc.b, tc.path)
		if costA == costB {
			t.Errorf("%s 의 %s/%s 가 같은 %d — 메서드를 보지 않는다", tc.path, tc.a, tc.b, costA)
		}
	}
}
