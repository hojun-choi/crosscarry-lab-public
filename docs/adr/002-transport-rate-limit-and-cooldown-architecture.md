# ADR-002: 중앙화된 WS/REST 소유권, 이중 풀 레이트 리밋, HTTP 전송 계층 쿨다운

## 배경
6개 거래소(Upbit, Bithumb, Binance, Bybit, OKX, Hyperliquid)에 대해 4개 전략이
단일 Go 프로세스 안에서 동시에 시세를 읽고 주문을 제출한다. 각 전략이 제각각
REST/WS를 호출하거나 단순 로컬 sleep으로 레이트 리밋을 다루면 다음 문제가 발생한다.

1. 중복 폴링으로 인한 429/418 IP 밴 및 스냅샷 불일치
2. 두 다리(현물+선물) 주문 중 첫 다리만 체결되고 두 번째 다리가 레이트 리밋에 막히는 편측 노출
3. 계정 주문 한도 초과(`-1015`)가 무관한 IP 조회까지 막아 포지션 확인 자체가 불가능해지는 사고
4. 무기한 락/쿨다운으로 프로세스 재시작 없이는 복구되지 않는 운영 교착

## 핵심 설계 결정
1. **이중 풀 원자적 예약 (`internal/platform/ratelimit`)**:
   엔드포인트 풀과 거래소 전체 합산 풀 양쪽에 여유가 있을 때만 두 자리를 한꺼번에
   예약한다. 응답 헤더의 실제 사용량에 맞춰 용량을 동적으로 갱신하되, 비정상 응답으로
   기존 예산 계약이 깨지지 않게 방어한다.
2. **단일 액터 기반 사전 번들 예약 (`internal/platform/privatebudget`)**:
   두 다리 주문을 보내기 전에 `ReserveBundle`로 명령이 사용할 모든 엔드포인트 예산을
   원자적으로 선점한다. 확보 실패 시 아무 주문도 보내지 않으며, 배경 작업보다 사용자·주문
   명령을 우선 처리하고 잠금을 쥔 채 I/O를 기다리지 않는다.
3. **축(Scope)별 유한 쿨다운 (`internal/platform/exchange/scopelimiter`, `cooldown`)**:
   - Binance(IP 가중치 vs 계정 주문 수), Bybit(UID vs IP 403), OKX(User-ID vs 서브계정 주문),
     Hyperliquid(IP 가중치 vs 주소 예산) 등 거래소별 한도 축을 분리한다.
   - 모든 쿨다운은 명시적 종료 시각을 가진 **유한 상태**이며, 단조 증가 규칙으로 뒤늦게
     도착한 짧은 밴이 긴 밴을 덮어쓰지 못하게 막는다.
4. **HTTP 전송 계층 일괄 게이트 & 주문 직전(Hot-Path) 경량화 (`internal/platform/exchange/binance`)**:
   - `PublicCall` / `APIKeyCall` / `SignedCall` / `SignedOrderCall` 공통 실행 경계에서
     I/O 직전에 공유 쿨다운을 검사하고 `429`/`418`/`403` 응답 시 공식 최소 밴 기한을 반영한다.
   - `-1015` 계정 주문 한도는 `ErrOrderCountLimited`로 분리해 IP 쿨다운을 건드리지 않는다.
   - 서명 타임스탬프는 매 주문마다 `/time` REST를 호출하지 않고 `ServerTimeSync`의
     원자적 캐시에서 비차단으로 읽어 주문 직전 지연을 제거한다.
   - 실패 응답은 `internal/platform/privateerror`로 시크릿·원문 페이로드를 정제한다.

## 검증
위 핵심 패키지는 외부 의존성 없이 Go 표준 라이브러리만으로 격리 구현되어 있으며,
`go test -race -count=1 ./...`로 동시성 경합과 경계 조건을 검증한다.
