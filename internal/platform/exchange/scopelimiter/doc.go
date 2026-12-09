// Package scopelimiter는 레이트 리밋 쿨다운을 **축(scope)별로** 소유한다.
//
// # 거래소당 하나의 통이 아니다
//
// 이 패키지가 존재하는 이유다. 레이트 리밋은 거래소마다 서로 다른 축으로 걸린다.
// 한 축에 걸린 쿨다운은 **그 축만** 막아야 한다 — 계정 주문 수 한도에 걸렸다고
// 무관한 IP 읽기까지 멈추면, 포지션을 확인할 길이 막힌 채로 노출만 남는다.
// 반대로 IP 한도에 걸렸다고 주문 축을 푸는 것도 틀렸다.
//
// 공식 문서 기준(2026-07-24 확인)으로 각 거래소의 축은 이렇다:
//
//   - Binance USD-M: 요청 가중치(X-MBX-USED-WEIGHT-*, 429/418 IP 밴 2분~3일)는
//     IP 단위, 주문 수(X-MBX-ORDER-COUNT-*, 오류 -1015)는 계정 단위.
//     https://www.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info
//   - Bybit V5: API 레이트 리밋은 UID 단위 초당 한도(X-Bapi-Limit 계열,
//     retCode 10006). 별도의 IP 한도는 HTTP 403으로 오며 10분 이상 기다려야 한다.
//     https://bybit-exchange.github.io/docs/v5/rate-limit
//   - OKX V5: 비공개 REST는 User-ID 단위(서브 계정은 자기 UID를 갖는다).
//     오류 50011은 일반 한도, 50061은 서브 계정 주문 한도(2초당 1000건 초과).
//     공개 REST는 IP 단위.
//     https://www.okx.com/docs-v5/en
//   - Hyperliquid: IP 단위 합산 가중치 상한(분당 1200)과 주소 단위 예산(거래한
//     1 USDC당 1요청, 초과 시 10초당 1요청으로 조인다)이 함께 걸린다.
//     https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits
//
// # 순수한 유한 등록부
//
// 타이머도 고루틴도 없다. 모든 쿨다운은 주입된 시계로 평가되는 구체적이고 유한한
// 기한을 가지며 만료되면 자동으로 풀린다 — internal/platform/exchange/cooldown과
// 같은 "유한만 허용" 계약이다.
//
// I/O를 하지 않고 주문 제출 seam도 갖지 않는다. 거래소 클라이언트가 응답을
// 해석해 이 등록부에 알려 주고, 실행 통제 증거가 여기서 읽어 간다.
package scopelimiter
