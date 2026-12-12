# Go 구현 사례 다섯 가지

[프로젝트 소개](../README.md) · [운영 시스템 구조](architecture.md) · [벤치마크](benchmarks.md)

## 1. 전체 호출량과 API별 한도를 동시에 확인하기

![거래소 전체 한도가 3 남았더라도 조회 한도가 없으면 전체 예산도 차감하지 않는다](../assets/topics/rate-limit.png)

여러 고루틴이 같은 거래소를 호출하면 특정 엔드포인트의 한도만 먼저 소진될 수 있다. 전체 한도를 먼저 차감해 두면 다른 API까지 기다려야 한다. 두 조건을 함께 검사하고 모두 통과했을 때 차감한다.

[한도 관리 코드](../internal/platform/ratelimit/owner.go) · [동시 요청과 한도 변경 테스트](../internal/platform/ratelimit/owner_test.go) · [여러 계정에 걸친 예약](troubleshooting/request-budget.md)

## 2. 한 계정의 주문 제한이 다른 계정에 전파되는 문제

![Binance의 계정별 주문 제한과 같은 IP를 쓰는 계정의 공통 제한을 비교한다](../assets/topics/limits.png)

제한을 너무 넓게 적용하면 정상 계정까지 멈춘다. 반대로 같은 IP에서 발생한 제한을 한 계정에만 적용하면 다른 계정이 계속 요청을 보낸다. 응답을 해석해 거래소와 제한 대상에 맞는 키로 기한을 관리한다.

[제한 범위 구현](../internal/platform/exchange/scopelimiter/scopelimiter.go) · [거래소별 범위 테스트](../internal/platform/exchange/scopelimiter/scopelimiter_test.go) · [복구 시점 판정](troubleshooting/cooldown-recovery.md)

## 3. 거래소와 서버의 시계가 다를 때 서명 시각 보정하기

![왕복 100ms인 표본은 수신보다 50ms 앞선 시각을 기준으로 계산하고 기본 한도 800ms를 넘는 표본은 버린다](../assets/topics/clock.png)

요청을 보낼 때마다 서버 시각을 조회하면 외부 호출이 하나씩 늘어난다. 현물과 선물의 시각 차이를 따로 갱신해 재사용한다. 왕복 시간이 긴 표본은 요청과 응답 사이의 어느 시점에 거래소 시각이 기록됐는지 추정하기 어려워 제외한다.

[서버 시각 동기화](../internal/platform/exchange/binance/servertime.go) · [지연 및 실패 테스트](../internal/platform/exchange/binance/servertime_test.go)

## 4. 거래소의 오류 메시지를 어디까지 남길까?

![오류 응답에서 허용된 진단 필드만 고르고 인증 정보와 원문을 제외한다](../assets/topics/error-filter.png)

최상위 오류 코드와 허용한 메시지만 추출한다. 메시지에 인증 정보로 보이는 문자열이 있으면 해당 문구를 버린다. 테스트는 유지해야 할 상태 코드와 절대 포함되면 안 되는 합성 문자열을 함께 확인한다.

[오류 정제 코드](../internal/platform/privateerror/privateerror.go) · [정상·민감·손상된 응답 테스트](../internal/platform/privateerror/privateerror_test.go)

## 5. 원장에 같은 내용을 기록할 때 같은 바이트 만들기

![입력 키가 뒤바뀌어도 키를 정렬해 같은 JSON 바이트를 만든다](../assets/topics/canonical.png)

원장 기록을 해시로 비교하려면 같은 의미의 객체가 항상 같은 바이트로 직렬화돼야 한다. 허용한 자료형 안에서 객체 키를 정렬하고 배열 순서를 보존한다. 테스트에서는 중첩 객체와 소수 수량 문자열을 포함한 입력을 고정된 기대값과 비교한다.

[직렬화 구현](../internal/hedge/ledger/canonical.go) · [키 순서와 자료형 테스트](../internal/hedge/ledger/canonical_test.go) · [원장과 임시 상태의 구분](adr/003-snapshot-design.md)
