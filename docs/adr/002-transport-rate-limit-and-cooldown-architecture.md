# ADR-002 · API 한도 예약과 장애 범위 분리

![주문 제한은 해당 계정에, IP 제한은 같은 IP를 사용하는 계정에 적용한다](../../assets/topics/limits.png)

## 문제

차익·신규 상장·헤지 기능이 한 프로세스에서 외부 API를 공유한다. 개별 호출마다 남은 한도를 확인하면 첫 요청이 성공한 뒤 다음 요청이 로컬 한도에서 거절될 수 있다. 요청마다 독립적으로 대기하면 같은 IP를 사용하는 다른 작업이 제한을 알지 못하고 계속 요청할 수 있다.

## 결정

| 범위 | 구현 | 검증 |
|---|---|---|
| 일반 요청 | [엔드포인트와 거래소 합산 한도](../../internal/platform/ratelimit/owner.go)를 함께 확인하고 두 한도를 한 번에 예약한다. | [한도 경합과 용량 변경](../../internal/platform/ratelimit/owner_test.go) |
| 한 계정의 복수 요청 | [단일 고루틴](../../internal/platform/privatebudget/owner.go)이 예약·사용·반환을 순서대로 처리한다. 실제 네트워크 호출은 밖에서 수행한다. | [잔여량 부족과 예약 무효화](../../internal/platform/privatebudget/owner_test.go) |
| 여러 계정에 걸친 작업 | [계정별 예산을 정렬된 순서로 예약](../../internal/platform/privatebudget/group.go)하며 중간 실패 시 역순으로 반환한다. | [부분 실패와 정리](../../internal/platform/privatebudget/group_test.go) |
| 제한 응답 | [계정별 제한과 IP 제한](../../internal/platform/exchange/scopelimiter/scopelimiter.go)을 구분한다. 예를 들어 Binance의 `-1015`는 해당 계정의 주문 한도에 반영한다. | [계정 간 격리](../../internal/platform/exchange/scopelimiter/scopelimiter_test.go) |
| 장애 복구 | [쿨다운 상태](../../internal/platform/exchange/cooldown/lifecycle.go)는 장애 전에 시작한 요청의 성공 응답으로 해제하지 않는다. | [지연된 HTTP 성공 응답](../../internal/platform/exchange/binance/binancehttp_test.go) |

[전송 코드](../../internal/platform/exchange/binance/binance_rest_exec.go)는 요청 직전에 제한 상태를 확인한다. 서명에 쓰는 [서버 시각 차이](../../internal/platform/exchange/binance/servertime.go)는 백그라운드에서 갱신해 전송 때마다 별도 시각 조회가 필요 없도록 했다. 실패 응답은 [오류 정제 코드](../../internal/platform/privateerror/privateerror.go)를 거친다.

## 대안과 한계

여러 호출자가 잠금으로 예약 잔량을 직접 변경할 수도 있다. 한 고루틴에서 처리하면 용량 변경과 예약 취소의 순서를 같은 곳에서 관리할 수 있다. 대신 대기열 지연, 요청 취소, 종료 처리를 함께 검증해야 한다.

한 예산 관리자 안의 예약은 원자적이다. 여러 관리자에 걸쳐 예약하는 동안에는 일부 자리가 일시적으로 점유된다. 예약에 성공해도 외부 서비스의 정책 변경, 다른 클라이언트의 요청, 전송 오류 등으로 실제 호출은 실패할 수 있다.

[호출 예산 사례](../troubleshooting/request-budget.md) · [쿨다운 복구 사례](../troubleshooting/cooldown-recovery.md)
