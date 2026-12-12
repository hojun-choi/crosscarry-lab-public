# crosscarry-lab

6개 거래소의 시세와 계정 상태를 수집하고 차익·신규 상장·헤지 거래를 처리하는 Go 백엔드입니다.

`2026.03 – 2026.08` · `1인 설계·개발` · `Go` · `Redis` · `WebSocket` · `Next.js` · `TypeScript`

각각 운영하던 봇을 한 서버로 합치면서 같은 계정의 중복 조회와 API 한도 경합이 발생했습니다. 외부 요청을 공유하고, 조회 도중 들어오는 이벤트를 병합하며, 장애가 발생한 범위에만 요청 제한을 적용하도록 설계했습니다.

**공개 범위** · 운영 코드에서 핵심 로직을 추출하고 일부 타입과 인터페이스를 독립적으로 검증할 수 있게 정리했습니다. Go 표준 라이브러리만 사용하며 거래소 키나 Redis 없이 테스트할 수 있습니다. 전체 운영 서버, 매매 전략과 설정, 대시보드 소스는 비공개입니다.

[시스템 구조](docs/architecture.md) · [Go 벤치마크](docs/benchmarks.md) · [추가 구현 도식](docs/implementation.md) · [화면 시연](#서비스-시연)

## 핵심 문제와 구현

### 1. 세 호출자가 하나의 조회를 기다리다 첫 호출자가 취소되면?

![A의 대기가 끝나도 공유 조회는 계속되며 B와 C는 결과를 받는다](assets/topics/shared-request.png)

같은 계정과 조회 범위에서 작업 하나를 공유합니다. 각 호출자의 대기 시간은 따로 관리하고 마지막 대기자가 떠나면 조회를 취소합니다.

[애니메이션과 취소 규칙](docs/troubleshooting/request-coalescing.md) · [구현](internal/platform/sharedrequest/owner.go) · [테스트](internal/platform/sharedrequest/owner_test.go)

### 2. REST 조회 도중 취소한 주문이 다시 나타나는 문제

![조회 중 수신한 취소 이벤트를 보관하고 REST 목록을 교체한 뒤 재적용한다](assets/topics/snapshot-replay.png)

조회를 시작하기 전에 버퍼를 열고 조회 중 들어온 변경을 순서대로 반영합니다. 재연결 뒤 이전 소켓에서 도착한 변경은 연결 세대 번호로 구분합니다.

[실패 사례와 재연결 도식](docs/troubleshooting/websocket-consistency.md) · [병합](internal/hedge/openorders/projection.go) · [연결 세대](internal/hedge/openorders/stream.go) · [병합 테스트](internal/hedge/openorders/projection_test.go) · [재연결 테스트](internal/hedge/openorders/stream_test.go)

### 3. 여러 계정의 API 호출 한도를 확보하다 중간에 실패하면?

![계정 C에서 거절되면 B와 A의 미사용 예약을 역순으로 반환한다](assets/topics/budget.png)

각 계정의 전체 한도와 엔드포인트 한도를 함께 확인합니다. 여러 계정을 묶을 때는 정해진 순서로 예약하고 실패하면 앞서 확보한 용량을 돌려줍니다.

[예약과 취소 사례](docs/troubleshooting/request-budget.md) · [계정별 예약](internal/platform/privatebudget/owner.go) · [다중 예약](internal/platform/privatebudget/group.go) · [테스트](internal/platform/privatebudget/group_test.go)

### 4. 장애 전에 보낸 요청이 뒤늦게 성공하면 복구된 걸까?

![장애와 추가 제한 신호를 기준으로 A와 B의 성공을 제외하고 C의 성공만 복구로 판단한다](assets/topics/cooldown.png)

요청을 시작할 때 장애 세대, 요청 순번, 시작 시각을 기록합니다. 마지막 제한 신호와 재시도 기한을 확인한 뒤 복구 알림을 한 번만 발행합니다.

[복구 판정과 알림 순서](docs/troubleshooting/cooldown-recovery.md) · [구현](internal/platform/exchange/cooldown/lifecycle.go) · [테스트](internal/platform/exchange/cooldown/lifecycle_test.go)

## 로컬 검증

[Go 1.25 이상](go.mod)에서 저장소 루트를 기준으로 실행합니다. 첫 명령은 위 네 사례의 패키지를 대상으로 합니다.

```bash
go test -count=1 ./internal/platform/{sharedrequest,privatebudget,exchange/cooldown} ./internal/hedge/openorders
go build ./...
go vet ./...
go test -race -count=1 ./...
```

첫 명령은 Bash의 중괄호 확장을 사용합니다. 전체 테스트는 로컬 HTTP 테스트 서버를 열 수 있어야 하며 Linux에서 Race Detector 실행에는 CGO와 C 컴파일러가 필요합니다.

[GitHub Actions 설정](.github/workflows/ci.yml) · [벤치마크 방법과 측정 결과](docs/benchmarks.md) · [Go 패키지 의존성 검사](internal/archguard/dependency_test.go)

## 운영 시스템 구조

![운영 서버의 수집기와 공유 스냅샷 흐름](assets/diagrams/system-architecture.gif)

Upbit·Bithumb·Binance·Bybit·OKX·Hyperliquid의 데이터를 Go 서버에서 수집합니다. Redis는 시세 스냅샷과 슬롯 상태를 공유하고, Go 메모리는 진행 중인 요청과 미체결 목록을 관리합니다. 실행 이력과 진단 기록은 JSONL 파일에 남깁니다.

[전체 구조](docs/architecture.md) · [응답 유실과 재기동](docs/adr/001-intentional-non-recovery-and-fail-closed.md) · [API 호출 한도와 쿨다운](docs/adr/002-transport-rate-limit-and-cooldown-architecture.md) · [Redis와 메모리의 역할](docs/adr/003-snapshot-design.md)

### 추가 구현 사례

[다섯 가지 구현을 그림으로 보기](docs/implementation.md)

| 구현 | 확인할 내용 | 검증 |
|---|---|---|
| [호출 한도](internal/platform/ratelimit/owner.go) | 엔드포인트 한도와 거래소 전체 한도를 동시에 확보 | [경합 테스트](internal/platform/ratelimit/owner_test.go) |
| [제한 범위](internal/platform/exchange/scopelimiter/scopelimiter.go) | 계정의 주문 제한과 IP 제한을 구분 | [계정 격리 테스트](internal/platform/exchange/scopelimiter/scopelimiter_test.go) |
| [서버 시각 동기화](internal/platform/exchange/binance/servertime.go) | 시각 차이를 캐시하고 응답이 지나치게 느린 표본을 제외 | [지연·실패 테스트](internal/platform/exchange/binance/servertime_test.go) |
| [오류 정제](internal/platform/privateerror/privateerror.go) | 인증 정보와 원문 응답이 로그에 남지 않도록 정제 | [오류 노출 테스트](internal/platform/privateerror/privateerror_test.go) |
| [원장 직렬화](internal/hedge/ledger/canonical.go) | 허용한 JSON 자료형의 직렬화 순서를 고정하고 부동소수점 입력을 거절 | [직렬화 테스트](internal/hedge/ledger/canonical_test.go) |

## 서비스 시연

로컬 Go 서버와 Next.js 대시보드에서 녹화한 화면입니다. 개인 잔고·예산·계정 해시는 가렸습니다.

![시세 비교, 계정 상태, 헤지 추적 및 신규 상장 화면](assets/crosscarry-ui-walkthrough.gif)

| 기능 | 화면에서 확인할 수 있는 동작 |
|---|---|
| Overview | 6개 거래소의 가격 차이, 현물·선물 가격 차이, 펀딩비와 입출금 가능 여부를 비교합니다. 펀딩비 조회는 유지하고 펀딩 전략 자동 실행은 비활성화했습니다. |
| Account & Slots | 잔고와 포지션, 현재 조회 상태, 차익·상장 기능이 공유하는 5개 슬롯의 점유 현황을 표시합니다. |
| Listing | Upbit·Bithumb 공지에서 신규 상장을 감지하고 Binance·Bybit 자동 헤지 설정을 관리합니다. 재기동 시 신규 진입은 꺼집니다. |
| Hedge | 선택한 현물·선물 거래소의 호가와 가격 차이를 추적하고 예약 주문과 미체결 주문을 관리합니다. |

<details>
<summary><strong>화면별 1920×1080 고해상도 스크린샷 펼쳐보기 (5장)</strong></summary>

#### 1. Overview · 6개 거래소 실시간 비교 보드 & System Feed
![Overview 비교 보드](assets/screenshots/overview.png)

#### 2. Overview 상세 · BTC 거래소별 가격·갭·펀딩비·입출금 네트워크 상세
![Overview BTC 상세](assets/screenshots/overview-detail.png)

#### 3. Hedge 실시간 추적 · BTC (Binance 현물 / Bybit 선물 오더북·갭 연동)
![Hedge BTC 실시간 추적](assets/screenshots/hedge-tracking.png)

#### 4. Account & Slots · 거래소별 계정 상태 분리 모달 (정상 10/10)
![Account & Slots](assets/screenshots/account-slots.png)

#### 5. Listing · Upbit·Bithumb 공지 감지 및 Binance·Bybit 자동 헤징 5슬롯 제어
![Listing 제어](assets/screenshots/listing.png)

</details>
