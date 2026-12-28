# GOLD: 지표 집계

silver의 이벤트를 화면이 바로 읽을 지표로 집계하는 스트리밍 잡이다.
집계 테이블 셋을 Iceberg `gold`에 만들고 같은 행을 ClickHouse에 사본으로 둔다. 어긋나면 Iceberg가 맞는 값이다(ADR-0009). 넷째 테이블은 [`ENRICH.md`](ENRICH.md)에 있다.

- 관련 레포: `contracts`, `streaming`, `infra`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/GOLD.md`](../trace/GOLD.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| GOLD-R1 | gold 잡은 `silver.behavior_events`에 쌓이는 행을 이어 읽어 Iceberg 테이블 `gold.behavior_counts_1m`, `gold.product_activity_1m`, `gold.session_funnel`에 적재한다. |
| GOLD-R2 | `gold.behavior_counts_1m`의 값은 silver의 이벤트를 구간, `event_type`, `platform`으로 묶어 센 건수와 같다. |
| GOLD-R3 | `gold.product_activity_1m`의 값은 silver에서 `product_id`가 있는 이벤트를 구간과 `product_id`로 묶어 센 행동 종류별 건수, 담은 수량의 합, 뺀 수량의 합과 같다. |
| GOLD-R4 | `gold.session_funnel`의 값은 silver의 이벤트를 `session_id`로 묶은 이벤트 수, 첫 발생 시각, 마지막 발생 시각, 조회·클릭·담기 각각의 첫 발생 시각과 같다. 세션 보존 기간이 지난 뒤에 온 이벤트와 끝난 세션의 번호로 기억 기간 안에 온 이벤트는 넣지 않고 지표로 센다. |
| GOLD-R5 | 값은 구간의 끝이나 늦은 이벤트를 기다리지 않고, 이벤트가 반영된 뒤 내보내기 주기 안에 나온다. |
| GOLD-R6 | 값이 이미 나간 키에 이벤트가 더 오면 그 키의 값이 고쳐지고, 테이블을 조회하면 키마다 최신 값 하나만 나온다. |
| GOLD-R7 | 같은 이벤트 집합은 도착 순서가 달라도 세 테이블에 같은 최종 값을 만든다. |
| GOLD-R8 | 집계 상태는 도착 시각 기준 워터마크가 구간은 그 끝 + 늦은 이벤트 허용 기간 + 순서 어긋남 허용을, 세션은 마지막 도착 시각 + 세션 보존 기간 + 순서 어긋남 허용을 지나면 지워진다. 끝난 세션의 기억은 그 뒤 기억 기간이 지나면 지워진다. |
| GOLD-R9 | 상품 하나가 전체 이벤트의 50%를 차지해도, 상품별 집계의 병렬 작업 가운데 가장 많이 받은 작업의 입력 건수는 평균의 2배 이하다. |
| GOLD-R10 | 잡이 체크포인트에서 다시 시작해도 세 테이블의 최종 값은 실패 없는 실행과 같다. |
| GOLD-R11 | ClickHouse의 세 테이블을 키별 최신 값으로 조회한 결과는 Iceberg `gold`의 같은 테이블과 같다. |
| GOLD-R12 | 결함, 늦은 이벤트, 상품 쏠림을 섞어 보낸 N건에 대해, Iceberg `gold`와 ClickHouse의 값이 `loadgen`이 남긴 기대 결과와 같다. |
| GOLD-R14 | 실제 클러스터에서 이벤트를 보내는 도중에 gold 잡의 Pod가 죽어도, 잡이 다시 뜬 뒤 Iceberg `gold`와 ClickHouse의 값이 `loadgen`의 기대 결과와 같다. |
| GOLD-R15 | 처리 능력보다 빠르게 이벤트가 들어오는 동안 gold 잡은 재시작하지 않고, 따라잡은 뒤 Iceberg `gold`와 ClickHouse의 값이 기대 결과와 같다. |
| GOLD-R16 | 이벤트를 보내는 도중에 ClickHouse가 내려갔다 돌아와도, gold 잡은 사람 손 없이 이어 가고 Iceberg `gold`와 ClickHouse의 값이 기대 결과와 같다. |
| GOLD-R13 | gold 세 테이블의 컬럼은 `contracts`의 스키마에서 만들고, Iceberg와 ClickHouse의 테이블 컬럼이 그 스키마와 같다. |

## 현재 동작

- **잡**: `repos/streaming/jobs/gold-behavior`. Iceberg의 Flink source로 silver를 처음부터 읽고 새 스냅숏을 이어 읽는다. 세 갈래로 집계해 같은 행을 Iceberg와 ClickHouse로 보낸다. 두 저장소의 테이블이 없으면 계약의 스키마로 만든다.
- **테이블**: 이름, 스키마, 키는 `repos/contracts/tables.toml`에 있다. 시각은 UTC이고 구간은 발생 시각(`occurred_at`)을 1분으로 자른 것이다.

| 테이블 | 키 | 값 |
| --- | --- | --- |
| `gold.behavior_counts_1m` | `window_start`, `event_type`, `platform` | `event_count` |
| `gold.product_activity_1m` | `window_start`, `product_id` | 조회·클릭·담기·빼기 건수, 담은 수량, 뺀 수량, `event_count` |
| `gold.session_funnel` | `session_id` | `event_count`, 첫·마지막 발생 시각, 조회·클릭·담기의 첫 발생 시각(없으면 null) |

- **`UNKNOWN`**: silver가 `event_type`의 `UNKNOWN`을 격리하므로(SILVER-R11) 새로 들어오지 않는다. 그 전에 들어간 것은 건수 테이블과 세션의 이벤트 수에 세고, `product_id`가 있으면 상품 테이블의 `event_count`에도 센다(종류별 건수에는 넣지 않는다).
- **구간 집계는 두 단계다**: 1차는 키에 분산 번호(`event_id`에서 만든다. 병렬도의 4배)를 붙여 묶고 1초마다 부분 합을 낸다. 2차는 원래 키로 부분 합을 더한다. 한 상품에 몰린 이벤트가 병렬 작업에 고르게 나뉜다(R9).
- **값을 내는 때**: 값이 바뀐 키의 최신 값을 내보내기 주기마다 하나씩 낸다. 워터마크를 기다리지 않아 진행 중인 구간의 값도 보인다.
- **값은 순서와 무관하다**: 더하기와 최솟값·최댓값만 쓴다.
- **상태를 지우는 때**: 워터마크는 도착 시각(`kafka_timestamp`)에서 만들고 상태를 지우는 데만 쓴다.

| 대상 | 지우는 때 | 기본값으로 계산한 예 |
| --- | --- | --- |
| 구간 | 구간의 끝 + 허용 기간(1시간) + 순서 어긋남 허용(1분) | 구간 12:00 → 13:02 |
| 세션 | 마지막 도착 시각 + 보존 기간(1시간 30분) + 순서 어긋남 허용(1분) | 정오 도착 → 13:31 |
| 끝난 세션의 기억 | 세션을 지운 때 + 기억 기간(하루) | 13:31 → 다음 날 13:31 |

- **끝난 세션은 다시 열지 않는다**: 세션을 지울 때 그 번호를 기억 기간 동안 남기고, 그동안 같은 번호로 온 이벤트는 넣지 않고 `expired` 지표로 센다. 새 행이 앞서 나간 행을 작은 값으로 덮어쓰면 두 저장소가 어긋나기 때문이다. 기억 기간이 지난 뒤 같은 번호가 오면 새 행으로 집계된다.
- **Iceberg 쓰기**: 키를 식별자 필드로 두고 고쳐 쓴다(upsert, 쓰는 병렬도 1). 구간 테이블은 `window_start`의 일 단위로 나누고 세션 테이블은 나누지 않는다.
- **ClickHouse 쓰기**: 공식 Flink 커넥터 0.3.0의 비동기 sink이고 전달은 적어도 한 번이다. 엔진은 `ReplacingMergeTree(event_count)`, 정렬 키는 테이블의 키다. 같은 행이나 덜 반영한 행이 다시 가도 많이 반영한 행이 남는다. 조회는 `FINAL`로 한다.
- **지연**: silver에 보인 뒤 새 스냅숏 확인(5초)과 내보내기 주기(5초), Iceberg gold는 커밋(최대 10초)이 더해진다.
- **uid**: 연산자의 uid를 바꾸면 last-state 배포가 실패해 `redeploy`로 올린다.
- **설정**: 기간과 주기는 환경변수로 바꾼다(`repos/streaming/.env.example`). 허용 기간은 silver의 판정 기간과 같게 둔다.
- **검사 시점**: 집계 규칙은 단위 테스트, 연산자는 테스트 하네스, 잡 전체·쏠림·복구는 미니 클러스터와 로컬 Iceberg 테이블로 매 PR에서 본다(R1~R10, R13). 이때 ClickHouse 자리에는 받은 행을 모으는 sink를 쓴다.
  실제 클러스터의 R11, R12는 메인의 `e2e/test_gold_pipeline.py`가 본다. Pod를 지우는 R14는 `e2e/test_recovery.py`, 과부하와 ClickHouse 정지(R15, R16)는 `e2e/test_backpressure.py`가 본다(`BRONZE.md`). Iceberg gold는 Spark로 읽는다(PyIceberg 0.12.0은 동등 삭제가 있는 테이블을 읽지 못한다).

## 아직 없는 것

- 전환율: 조회할 때 `gold.session_funnel`에서 계산한다.
- 구간 재처리와 컴팩션은 [`BATCH.md`](BATCH.md)에 있다. 화면과 조회 API: 9단계.
