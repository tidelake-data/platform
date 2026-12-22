---
spec: 005
status: 승인
---

# 005 설계

새 제품은 ClickHouse와 그 오퍼레이터, Flink 커넥터다. 선택의 이유는 ADR-0009에 있다.

## 데이터 흐름

```
Iceberg silver.behavior_events ──▶ gold-behavior 잡 ─┬─▶ Iceberg gold.* (upsert, 체크포인트마다 커밋)
   (스냅숏을 이어 읽음)                              └─▶ ClickHouse gold.* (ReplacingMergeTree, 적어도 한 번)

loadgen(쏠림, 늦은 이벤트) ─ 기대 결과 파일 ─▶ e2e(메인): Iceberg gold와 ClickHouse를 기대 결과와 비교
```

잡 하나(`gold-behavior`)가 silver를 한 번 읽어 세 갈래로 집계한다.

1. **읽기**: Iceberg source로 silver를 처음부터 읽고 새 스냅숏을 이어 읽는다. 워터마크는 004와 같이 도착 시각(`kafka_timestamp`)에서 만든다.
2. **구간 집계 둘**(종류·플랫폼별, 상품별): 두 단계로 나눈다.
   - 1차: 키에 분산 번호(`event_id`의 해시를 N으로 나눈 나머지)를 붙여 묶고 부분 합을 모은다. 처리 시간 1초마다 부분 합을 내보내고 비운다.
   - 2차: 원래 키(구간의 시작과 묶는 기준)로 묶어 부분 합을 더한다.
3. **세션 집계**: `session_id`로 묶어 이벤트 수와 시각의 최솟값·최댓값을 갱신한다.
4. **내보내기**: 값이 바뀐 키를 표시해 두고 내보내기 주기(처리 시간, 기본 5초)마다 최신 값 하나를 낸다.
5. **적재**: 같은 행을 Iceberg와 ClickHouse 두 sink로 보낸다.

## 주요 결정

- **값을 내는 때는 워터마크와 무관하다**: 처음 spec은 "워터마크가 구간의 끝을 지나면 첫 값을 낸다"였다. 아래 두 이유로 "반영될 때마다 내보내기 주기 안에 낸다"로 고쳤다(GOLD-R5).
  - Iceberg source의 워터마크는 읽는 파일 묶음의 최솟값이라, 입력이 끊기면 마지막 묶음의 구간은 값이 나오지 않는다(004 설계의 "입력이 끊김").
  - `streaming`의 규칙은 워터마크를 상태를 지우는 데만 쓴다.
  - 달라지는 점: 진행 중인 구간의 값도 보인다. 그 값은 구간이 끝날 때까지 늘어난다.
- **최종 값은 처리 시간에 흔들리지 않는다**: 처리 시간은 언제 내보낼지만 정한다. 값은 더하기와 최솟값·최댓값이라 묶는 순서와 무관하다(GOLD-R7).
- **쏠림**(GOLD-R9): 원시 이벤트를 받는 1차 집계는 분산 번호 때문에 상품 하나의 이벤트가 여러 병렬 작업에 나뉜다. 2차는 키마다 1초에 N건 이하의 부분 합만 받는다. GOLD-R9는 1차의 입력 건수로 잰다. N의 기본은 병렬도의 4배다. 종류·플랫폼별 집계도 키가 20개뿐이고 조회가 70%라 같은 구조를 쓴다.
- **상태를 지우는 때**(GOLD-R8): 구간은 워터마크가 구간의 끝 + 허용 기간(1시간) + 순서 어긋남 허용(1분)을 지나면, 세션은 마지막 도착 시각 + 보존 기간(1시간 30분) + 순서 어긋남 허용(1분)을 지나면 지운다. silver의 이벤트는 도착 시각이 발생 시각 + 1시간 이하이므로 구간의 상태가 지워진 뒤에 그 구간의 이벤트가 오지 않는다. 그래도 오면 새 상태를 만들지 않고 버린 건수를 지표로 센다(옛 값을 작은 값으로 덮어쓰지 않게).
- **끝난 세션은 다시 열지 않는다**(GOLD-R4): 세션의 기한은 도착 시각을 따라 움직여서, 상태를 지운 뒤에도 기한이 남은 이벤트가 같은 번호로 올 수 있다. 그대로 두면 새 행이 앞서 나간 행을 덮어쓴다. Iceberg는 새 행으로 바뀌고 ClickHouse는 `event_count`가 큰 옛 행이 남아 어긋난다. 그래서 지울 때 번호를 하루 기억하고 그동안 온 이벤트는 넣지 않고 센다. 끝난 세션마다 숫자 하나가 하루 동안 상태에 남는다.
- **silver에 도착 시각을 더한다**(SILVER-R9): 지금 silver에는 `kafka_timestamp`가 없어 워터마크를 만들 컬럼이 없다. silver 잡이 bronze의 값을 그대로 옮긴다. 테이블은 아직 실제 클러스터에 없어 옮길 데이터가 없다.
- **Iceberg 쓰기**: `FlinkSink`의 upsert. 키는 식별자 필드로 선언한다. 구간 테이블의 파티션은 `days(window_start)`(키에 포함), 세션 테이블은 파티션을 두지 않는다. 쓰는 병렬도는 1이다(같은 키가 한 작업으로 가야 한다).
- **ClickHouse 쓰기**: 공식 커넥터의 비동기 sink. 엔진은 `ReplacingMergeTree(event_count)`, 정렬 키는 테이블의 키다. `event_count`는 그 키에 반영된 이벤트 수다. 다시 시작해 같은 행이나 더 적게 반영한 행이 다시 가도 많이 반영한 행이 남는다.
- **ClickHouse 테이블은 잡이 만든다**: 시작할 때 계약의 스키마에서 컬럼을 만들어 `CREATE TABLE IF NOT EXISTS`를 실행한다(Iceberg 테이블과 같은 방식, GOLD-R13). 데이터베이스와 계정, 권한은 `infra`가 선언한다.
- **잡은 하나**: 세 집계를 잡 셋으로 나누면 메모리가 6Gi 더 든다. 한 잡의 장애가 세 테이블에 걸리는 것을 감수한다.
- **`loadgen`의 늦은 이벤트**: 발생 시각을 기준 시각보다 10분에서 30분 과거로 만든다. 판정 기간(1시간)의 경계에서 멀어 보내는 데 걸린 시간에 결과가 흔들리지 않는다.

## 계약 변경

| 스키마·토픽·API | 변경 | 수준(major/minor/patch) |
| --- | --- | --- |
| `BehaviorCount1m`, `ProductActivity1m`, `SessionFunnel`(Avro 레코드) | 추가 | minor(0.2.0 → 0.3.0) |
| `tables.toml`(테이블 이름, 스키마, 키 필드) | 추가. 검사 도구가 토픽과 같은 방식으로 예시를 검사한다 | minor |

| 테이블 | 키 | 값 |
| --- | --- | --- |
| `gold.behavior_counts_1m` | `window_start`, `event_type`, `platform` | `event_count` |
| `gold.product_activity_1m` | `window_start`, `product_id` | `view_count`, `click_count`, `add_to_cart_count`, `remove_from_cart_count`, `add_quantity`, `remove_quantity`, `event_count` |
| `gold.session_funnel` | `session_id` | `event_count`, `first_event_at`, `last_event_at`, `first_view_at`, `first_click_at`, `first_add_to_cart_at`(없으면 null) |

`event_type`과 `platform`은 문자열이다(004의 사유 코드와 같은 이유: enum에 값을 더하면 옛 소비자가 읽지 못한다). 기존 토픽과 스키마는 바뀌지 않는다.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `contracts` | gold 스키마 셋, `tables.toml`, 예시, 검사 도구, `VERSION` 0.3.0(GOLD-R13) |
| `loadgen` | 상품 쏠림, 늦은 이벤트, gold 기대 값(INGEST-R17~R19). `contracts.lock` 갱신 |
| `streaming` | silver에 `kafka_timestamp`(SILVER-R9), `jobs/gold-behavior` 추가(GOLD-R1~R10, R13), `libs/connectors`에 ClickHouse 접속과 sink 조립. 이미지에 jar 셋 |
| `infra` | Altinity 오퍼레이터, ClickHouse 선언, 인증서, 계정과 권한(INFRA-R19, R20), 상한 20GiB(INFRA-R8), 카탈로그 계정의 `gold` 권한, `gold-behavior`의 배포 선언 |
| `platform` | `e2e/`의 gold 비교(GOLD-R11, R12), 현재 동작 문서 `GOLD.md`, ADR-0009 |

순서: `contracts` → `loadgen`, `streaming`(병행) → `infra` → `platform`. `infra`의 ClickHouse는 이미지 저장소와 무관해 먼저 할 수 있다.

## 검사 시점

| 요구사항 | 검사 | 어디서 | 시점 |
| --- | --- | --- | --- |
| GOLD-R13 | 계약 검사 | `contracts` | 매 PR |
| INGEST-R17~R19 | 단위 테스트 | `loadgen` | 매 PR |
| GOLD-R2~R4 | `rule/`의 단위 테스트 | `streaming` | 매 PR |
| GOLD-R5, R6, R8 | 연산자 테스트 하네스 | `streaming` | 매 PR |
| GOLD-R1, R7, R9, R10, SILVER-R9 | 미니 클러스터 통합 테스트(로컬 카탈로그, ClickHouse sink는 가짜) | `streaming` | 매 PR |
| INFRA-R8, R19, R20 | 정적 테스트, 실제 클러스터 | `infra` | 매 PR, `cluster` 워크플로 |
| GOLD-R11, R12 | 실제 클러스터에서 끝에서 끝으로 | 메인 `e2e/` | 수동(이미지 저장소가 준비된 뒤) |

## 구현 전에 실측으로 확인할 것

문서로 확인하지 못했던 것을 각 레포의 작업에서 쟀다(2026-12-17, 2026-12-21).

| 항목 | 결과 |
| --- | --- |
| 공식 커넥터 0.3.0이 Flink 2.3.1에서 도는지 | 돈다. 미니 클러스터에서 ClickHouse 26.8.67.13에 썼고, 같은 키에 이벤트 수 1·3·2를 보내면 `FINAL` 조회에 3인 행이 남는다. null도 들어간다 |
| 커넥터가 JVM의 신뢰 저장소로 로컬 CA를 믿는지 | 믿는다. 신뢰 저장소가 없으면 인증서 검증에 실패한다 |
| `FlinkSink` upsert가 한 체크포인트 안에서 같은 키를 여러 번 고칠 때 최신 값만 남는지 | 남는다. `streaming`의 `[GOLD-R6]` 통합 테스트가 매 PR에서 본다 |
| e2e의 PyIceberg가 동등 삭제가 있는 테이블을 읽는지 | 읽지 못한다(0.12.0). 사용자 확인으로 PySpark 4.1과 Iceberg의 Spark 런타임 1.12.0으로 읽는다. 로컬 gold 테이블(위치 삭제와 동등 삭제 파일 포함)에서 키마다 최신 값 한 행이 나온다. JDK 17이나 21이 필요하다(24에서는 뜨지 않는다) |
| Altinity 오퍼레이터 0.28.0에서 평문 포트를 모두 닫을 수 있는지 | 닫을 수 있다. 오퍼레이터의 `insecure: "no"`는 Pod와 서비스의 포트만 바꾸므로 서버 설정에서 평문 포트를 지웠다. 오퍼레이터는 HTTPS로 붙어 로컬 CA로 검증한다 |
| ClickHouse가 메모리 2Gi에서 뜨고 e2e의 양을 받는지 | 뜬다(클러스터 테스트 뒤 686MiB). e2e의 양은 gold 잡을 배포한 뒤 본다 |

## 자원 예산

| 항목 | 메모리 상한 |
| --- | --- |
| 지금(silver 잡까지, 004 설계의 줄인 값) | 약 13.7Gi |
| Altinity 오퍼레이터(오퍼레이터, 지표 수집기) | 0.4Gi |
| ClickHouse 1대 | 2Gi |
| `gold-behavior` 잡(JobManager 1Gi, TaskManager 2Gi) | 3Gi |
| 합 | 약 19.1Gi |

새 상한은 20GiB다(ADR-0009). 더한 값은 계획이고 `infra` 작업에서 실측으로 맞춘다. 20GiB를 넘겨야 하면 spec을 고쳐 확인을 받는다.
로컬 장비는 32GB다. kind가 도는 컨테이너 런타임에 22GB 이상을 줘야 한다.

## 검토한 대안

| 대안 | 장점 | 단점 | 선택 |
| --- | --- | --- | --- |
| Flink의 창 연산자(`allowedLateness`)로 집계 | 코드가 적다 | 레코드의 타임스탬프를 발생 시각으로 지정해야 하는데, Iceberg source가 내는 도착 시각 워터마크와 함께 쓸 수 있는지 확인하지 못했다. 값을 내는 때가 워터마크에 묶인다 | 버림 |
| 구간이 끝난 뒤 허용 기간을 기다려 한 번만 내기 | 추가만 하면 된다 | 지표가 1시간 늦다 | 버림(사용자 결정) |
| 쏠림을 키 재분배(`rebalance`)만으로 풀기 | 단순하다 | 키로 묶는 상태 연산자 앞에서는 효과가 없다 | 버림 |
| 집계마다 잡 하나 | 장애와 배포가 나뉜다 | 메모리 6Gi 추가 | 버림 |
| ClickHouse만 먼저 쓰고 Iceberg는 batch가 채우기 | sink가 하나다 | 기준 저장소가 늦게 채워져 GOLD-R11을 실시간으로 볼 수 없다 | 버림 |

제품과 저장 방식의 대안은 ADR-0009에 있다.

## 장애 시 동작

- ClickHouse에 쓸 수 없음: sink가 다시 시도하고, 버퍼가 차면 잡 전체가 느려져 Iceberg gold도 멈춘다. 조용히 버리지 않는다. 길어지면 체크포인트가 실패해 잡이 다시 시작한다.
- 잡 재시작: 마지막 체크포인트에서 이어 간다. Iceberg는 겹치지 않는다. ClickHouse에는 같은 행이 다시 가지만 `event_count`가 큰 행이 남는다.
- 체크포인트 없이 처음부터 다시 시작: silver를 처음부터 다시 집계해 같은 값을 다시 쓴다. upsert와 `ReplacingMergeTree`라 결과는 같다.
- silver 잡이 멈춤: 새 스냅숏이 없어 gold도 새로 쓰지 않는다. 돌아오면 이어서 읽는다.
- 입력이 끊김: 값은 내보내기 주기에 모두 나간다. 워터마크가 멈춰 상태는 남는다. 늘지는 않으므로 그대로 둔다.
- 보존 기간이 지난 세션의 이벤트, 상태가 지워진 구간의 이벤트: 반영하지 않고 지표로 센다.

## 성능 목표와 측정 방법

목표 수치는 GOLD-R9의 쏠림 한도뿐이다. 004의 측정 명령을 gold까지 넓혀(보낸 뒤 두 저장소가 기대 결과와 같아질 때까지) 초당 건수와 걸린 시간을 재고, silver까지만 쌓을 때와의 차이를 기록한다.
