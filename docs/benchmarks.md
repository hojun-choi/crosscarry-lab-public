# Go 백엔드 벤치마크

![미체결 100행과 이벤트 20건을 처리한 작업당 평균 시간의 5회 중앙값은 41.448마이크로초](../assets/topics/benchmarks.png)

외부 네트워크 없이 호출 제어, 공유 조회, 스냅샷 갱신, JSON 직렬화에 드는 비용을 측정했다. 각 벤치마크의 작업 단위는 아래 표에 정리했다.

## 측정 환경과 재현

- Linux amd64, AMD Ryzen 7 7800X3D, Go 1.26.8
- `GOMAXPROCS=4`로 고정, 항목별 목표 시간 1초, 5회 반복
- 각 회차에서 Go가 계산한 작업당 평균 시간의 중앙값·최솟값·최댓값을 표에 표시했다. 할당량과 할당 횟수도 각각 5회 중앙값이다.

저장소 루트에서 다음 명령을 실행한다.

```bash
go test -run '^$' -bench '^Benchmark(ReserveAcrossOwners|SharedRequest|SnapshotReplay|RateLimiter|Cooldown|CanonicalJSON)$' \
  -benchmem -cpu=4 -benchtime=1s -count=5 \
  ./internal/platform/privatebudget ./internal/platform/sharedrequest ./internal/hedge/openorders \
  ./internal/platform/ratelimit ./internal/platform/exchange/cooldown ./internal/hedge/ledger
```

## 측정 결과

| 벤치마크 | 1회 작업 | 중앙값 (ns/op) | 범위 (ns/op) | B/op | allocs/op |
|---|---|---:|---:|---:|---:|
| [ReserveAcrossOwners](../internal/platform/privatebudget/group_test.go) | 두 Owner에서 각각 한 건 예약 후 반환 | 3,976 | 3,910–4,043 | 2,032 | 32 |
| [SharedRequest](../internal/platform/sharedrequest/owner_test.go) | 병렬 호출자가 공유 조회 결과 한 건 수신 | 472.8 | 446.5–484.1 | 254 | 4 |
| [SnapshotReplay](../internal/hedge/openorders/benchmark_test.go) | 100행 스냅샷 반영과 변경 이벤트 20건 재적용 | 41,448 | 40,027–41,858 | 107,096 | 130 |
| [RateLimiter](../internal/platform/ratelimit/owner_bench_test.go) | 병렬 요청 한 건의 전체·엔드포인트 한도 확인과 차감 | 473.4 | 431.2–483.5 | 101 | 0 |
| [Cooldown](../internal/platform/exchange/cooldown/gate_bench_test.go) | 병렬 상태 조회 또는 짧은 제한 신호 처리 | 33.99 | 33.76–34.93 | 0 | 0 |
| [CanonicalJSON](../internal/hedge/ledger/canonical_bench_test.go) | 중첩 객체와 배열이 있는 레코드 한 건 직렬화 | 1,480 | 1,476–1,524 | 1,712 | 37 |

## 결과 해석

- **호출 예산**은 대기 없이 예약할 수 있는 두 Owner를 재사용했다. 한도 소진에 따른 대기와 실제 HTTP 전송 시간은 제외했다.
- **공유 조회**는 `RunParallel`로 동시에 호출하며 조회 함수는 고정값을 즉시 반환한다. 호출 한 건당 실제 조회 함수 실행 횟수는 중앙값 0.8374회, 범위 0.8357–0.8454회였다. 호출이 겹치는 정도에 따라 이 비율이 달라진다. 작업당 시간은 전체 경과 시간을 모든 호출 수로 나눈 값이라 개별 요청의 지연 시간을 추정하는 데 쓸 수 없다.
- **스냅샷 갱신**은 입력 생성과 표시용 정렬을 측정 구간에서 제외했다. 107,096 B/op는 한 번 갱신하면서 할당한 누적 바이트다. 갱신 후 계속 점유하는 메모리는 별도로 측정해야 한다.
- **호출 한도**는 1ms 단위로 기록을 정리한다. 합산 한도 100만, 개별 한도 50만으로 설정해 제한 대기 없이 동일 엔드포인트에서의 경합과 기록 정리 비용을 측정했다. Go는 작업당 평균 할당 횟수의 소수부를 버리므로 0 allocs/op여도 메모리 할당은 발생할 수 있다.
- **쿨다운**은 고정 시각에서 약 90%의 상태 조회와 10%의 기존 기한보다 짧은 제한 신호 처리를 섞었다. 실제 기한 변경 시 발생하는 로깅과 알림 비용은 제외했다.
- **JSON 직렬화**는 최상위 키 4개를 가진 같은 객체를 반복 사용했다. 해시 계산과 파일 쓰기는 제외했다.

운영 환경에서는 외부 응답 지연, 재연결, 한도 경쟁, 데이터 분포가 달라진다. 이 결과만으로 운영 처리량이나 p95 지연 시간을 추정하기 어렵다.
