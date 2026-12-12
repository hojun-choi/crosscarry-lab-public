# REST 조회 중 취소된 주문이 다시 보이는 문제

![오래된 REST 목록을 적용한 뒤 조회 도중 수신한 취소를 다시 적용해 주문 A를 제거한다](../../assets/topics/snapshot-replay.png)

[상태 병합 코드](../../internal/hedge/openorders/projection.go) · [회귀 테스트](../../internal/hedge/openorders/projection_test.go) · [벤치마크](../../internal/hedge/openorders/benchmark_test.go)

종목별 30초 폴링으로 미체결 주문을 표시하면 취소가 화면에 늦게 반영된다. WebSocket으로 변경을 받으면 지연이 줄지만, 재연결 중 놓친 이벤트와 처음 접속하기 전의 주문을 채우려면 전체 조회도 필요하다. 두 경로가 같은 목록을 갱신할 때 응답 도착 순서가 문제가 된다.

## 취소 이벤트가 사라지는 순서

| 순서 | 입력 | 단순 덮어쓰기 | 조회 중 이벤트 보관 |
|---|---|---|---|
| 1 | 주문 A가 열린 상태에서 REST 조회 시작 | A 표시 | A 표시, 조회 중 |
| 2 | WebSocket으로 A 취소 수신 | A 제거 | 취소 이벤트 보관 |
| 3 | 취소를 반영하지 못한 REST 응답 도착 | **A가 다시 표시됨** | 목록 교체 후 취소를 적용해 A 제거 |

조회 중 B가 새로 생기면 반대로 B가 사라질 수 있다. 두 경우 모두 조회 시작 전에 버퍼를 열어야 한다.

## 병합 규칙

1. 한 거래소 계정마다 `New`로 상태를 만들고 `SetScope`로 조회할 시장과 종목을 등록한다. 같은 심볼의 현물과 선물을 구분하려고 시장 종류를 키에 포함한다.
2. REST 요청 직전에 `BeginWindow`를 호출한다. 반환한 세대 번호가 응답을 적용할 수 있는 조회를 식별한다. 이때부터 `Apply`는 이벤트를 도착 순서대로 보관한다.
3. `ApplySnapshot`은 조회 세대와 조회 범위가 유효하고 응답이 완전할 때 목록을 교체한다. 같은 주문의 더 최신 상태가 이미 있다면 이를 유지한다. 버퍼를 순서대로 재생한 뒤 잠금을 해제한다.
4. `Snapshot().Complete()`가 참일 때만 화면에서 빈 목록을 미체결 0건으로 해석한다. 조회 중이거나 다시 동기화해야 하는 동안에는 직전 값과 조회 상태를 함께 보여준다.

로컬의 조회 시작 시각은 같은 프로세스에서 기록한 이벤트 수신 시각과 비교한다. 같은 주문의 변경 순서는 거래소가 발급한 숫자 버전을 우선하며 비교할 수 없으면 거래소 이벤트 시각을 사용한다. 예를 들어 문자열 순서로는 `"10"`이 `"9"`보다 앞서므로 숫자 버전은 정수로 변환한다.

## 실패 시 보장 범위

| 조건 | 처리 | 확인할 테스트 |
|---|---|---|
| 중간에 끊긴 응답 | 직전 목록을 유지하면서 버퍼에 들어온 변경을 반영 | `TestOpenOrderRefusedSnapshotKeepsRowsAndDrainsItsBuffer` |
| 조회 중 범위 변경 | 새 종목을 빈 목록으로 오인하지 않도록 이전 응답 거절 | `TestOpenOrderSnapshotIsRejectedWhenScopeChangesDuringItsWindow` |
| 취소 이후 오래된 응답 | 종료 기록보다 최신임을 확인한 경우에만 다시 표시 | `TestOpenOrderSnapshotCannotResurrectATerminalWithoutNewerEvidence` |
| 한 조회에서 이벤트 1,024건 초과 | 해당 조회를 폐기하고 기존 목록에 변경을 적용한 뒤 재조회 요청 | `TestOpenOrderBufferOverflowAbandonsTheWindowInsteadOfGoingLive` |

종료 기록은 최대 4,096건까지 유지한다. 기록이 사라진 뒤 도착한 과거 이벤트는 그 기록으로 판별할 수 없다. 버퍼링에는 조회가 끝날 때까지 변경 표시가 늦어지는 비용도 있다.

## 재연결 뒤 예전 소켓에서 이벤트가 도착하면

![연결 B로 교체한 뒤 A에서 늦게 들어온 이벤트를 세대 번호로 걸러낸다](../../assets/topics/stream-generation.png)

[Stream](../../internal/hedge/openorders/stream.go)은 REST 조회 세대와 별도로 WebSocket 연결마다 세대 번호를 발급한다. 연결 A가 끊어져 B로 교체되면 A에서 뒤늦게 도착한 변경과 종료 통지는 무시한다. 이벤트의 거래소 시각이 더 늦어도 마찬가지다.

1. `BeginStreamGeneration`으로 새 연결을 등록하면 진행하던 조회가 무효화되고 재조회가 필요해진다.
2. `ApplyStreamEvents`는 연결 세대 확인과 변경 적용을 같은 잠금 안에서 처리한다. 두 동작 사이에 재연결되어 A의 이벤트가 B의 버퍼로 들어가는 상황을 막는다.
3. `EndStreamGeneration`은 현재 연결이 끊겼을 때만 목록을 미확인 상태로 바꾼다. 공개 예제에서는 종료 후 늦게 도착하는 이벤트도 거절하도록 활성 여부를 명시했다.

[재연결 테스트](../../internal/hedge/openorders/stream_test.go)는 이전 소켓의 변경, 종료 통지, 오래된 REST 응답을 새 조회 중에 차례로 주입한다. 소켓 생성과 실제 재조회 스케줄링은 운영 서버가 맡는다.

## 로컬 재현

저장소 루트에서 실행한다. 입력은 모두 메모리에서 생성한다.

```bash
go test -v ./internal/hedge/openorders -run 'WindowReplay|BufferOverflow|CannotResurrect|TestStream'
go test ./internal/hedge/openorders -run '^$' -bench BenchmarkSnapshotReplay -benchmem -count=5
```

벤치마크 1회는 REST 100행과 조회 중 받은 WS 변경 20건을 병합하는 과정이다. 입력 데이터 생성, 정렬된 화면 사본 생성, 외부 통신은 측정에서 제외한다.
