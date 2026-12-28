# SILVER: 정제 적재

bronze에 쌓인 이벤트 가운데 믿고 집계할 수 있는 것만 Iceberg 테이블에 쌓는 스트리밍 잡이다.
`event_id`가 유일하고, 규칙을 지킨 이벤트만 있고, 도착 순서와 무관하게 결과가 같다. 걸러 낸 것은 사유와 함께 격리 토픽(DLQ)으로 간다.

- 관련 레포: `streaming`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/SILVER.md`](../trace/SILVER.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| SILVER-R1 | silver 잡은 `bronze.behavior_events`에 쌓이는 행을 이어 읽어, 규칙을 지킨 것을 Iceberg 테이블 `silver.behavior_events`에 적재한다. |
| SILVER-R2 | `silver.behavior_events`에서 `event_id`는 유일하다. 같은 `event_id`가 여러 번 오면 처음 온 것만 남는다. |
| SILVER-R3 | 같은 이벤트 집합은 도착 순서가 달라도 silver에 같은 `event_id` 집합을 만든다. |
| SILVER-R4 | 발생한 뒤 중복 판정 기간을 넘겨 도착한 이벤트는 silver에 넣지 않고 사유 `LATE`로 격리한다. |
| SILVER-R5 | 규칙을 어긴 이벤트는 silver에 넣지 않고 어긴 규칙의 사유 코드로 격리한다. |
| SILVER-R6 | 중복 판정에 쓰는 상태는 도착 시각 기준 워터마크가 그 이벤트의 판정 기간 끝을 지나면 지워진다. |
| SILVER-R7 | 잡이 체크포인트에서 다시 시작해도 silver에 빠지거나 겹친 `event_id`가 없다. |
| SILVER-R8 | 결함을 섞어 보낸 N건에 대해, silver의 `event_id` 집합과 사유별 격리 건수가 `loadgen`이 남긴 기대 결과와 같다. |
| SILVER-R9 | `silver.behavior_events`의 행은 bronze의 도착 시각 `kafka_timestamp`를 가진다. |
| SILVER-R10 | 실제 클러스터에서 이벤트를 보내는 도중에 silver 잡의 Pod가 죽어도, 잡이 다시 뜬 뒤 silver의 `event_id` 집합과 사유별 격리 건수가 `loadgen`의 기대 결과와 같다. |
| SILVER-R12 | 처리 능력보다 빠르게 이벤트가 들어오는 동안 silver 잡은 재시작하지 않고, 따라잡은 뒤 silver와 격리 토픽의 결과가 기대 결과와 같다. |
| SILVER-R11 | `event_type`이 `UNKNOWN`으로 읽힌 이벤트는 silver에 넣지 않고 사유 `UNKNOWN_EVENT_TYPE`으로 격리한다. |

## 현재 동작

- **잡**: `repos/streaming/jobs/silver-behavior`. Iceberg의 Flink source로 bronze 테이블을 처음부터 읽고 새 스냅숏을 이어 읽는다(확인 주기 기본 5초).
  규칙 판정 → `event_id`별 중복 판정 → `FlinkSink`로 추가의 순서다. 테이블이 없으면 만든다.
- **격리 사유**: 표의 순서에서 먼저 걸리는 사유 하나를 쓴다. `UNDECODABLE`만 bronze 잡이 판정한다([`BRONZE.md`](BRONZE.md)).

| 사유 코드 | 조건 |
| --- | --- |
| `UNKNOWN_EVENT_TYPE` | `event_type`이 `UNKNOWN`이다. 생산자가 잡보다 새 계약으로 보낸 종류다(`platform`의 `UNKNOWN`은 격리하지 않는다) |
| `MISSING_PRODUCT` | `event_type`이 `CLICK`, `ADD_TO_CART`, `REMOVE_FROM_CART`인데 `product_id`가 없다 |
| `INVALID_QUANTITY` | `event_type`이 `ADD_TO_CART`, `REMOVE_FROM_CART`인데 `quantity`가 없거나 1보다 작다 |
| `FUTURE_TIMESTAMP` | `occurred_at`이 도착 시각보다 5분 넘게 미래다 |
| `LATE` | 도착 시각이 `occurred_at`보다 중복 판정 기간(1시간) 넘게 뒤다 |

- **도착 시각**: bronze의 `kafka_timestamp`다. 브로커가 받은 시각이다(INFRA-R18).
- **판정은 이벤트의 값만 쓴다**: 처리 시각도 워터마크도 쓰지 않는다. bronze를 다시 읽어도 같은 이벤트는 같은 판정을 받는다.
- **중복 판정**: 처음 본 `event_id`에 표시를 남기고 뒤에 온 같은 값은 버린다(격리하지 않고 지표로만 센다).
  표시는 도착 시각에서 만든 워터마크가 `occurred_at` + 1시간 + 1분을 지나면 지운다. 그 뒤에 오는 같은 이벤트는 `LATE`라서 silver에 들어가지 않는다.
- **테이블**: `silver.behavior_events`. 컬럼은 계약의 필드 전부와 `kafka_partition`, `kafka_offset`(bronze의 원본 행을 찾는 값), `kafka_timestamp`(bronze의 도착 시각. gold 잡이 워터마크를 만든다)다. 파티션은 `occurred_at`의 일 단위다.
- **격리 레코드**: silver 잡이 보낸 것은 원본 바이트 없이 원본의 Kafka 위치만 가진다. 원본은 bronze의 그 행이다. 형식은 [`INGEST.md`](INGEST.md)의 INGEST-R12.
- **지연**: silver에 보이기까지 bronze의 커밋(최대 10초), 새 스냅숏 확인(5초), silver의 커밋(최대 10초)이 더해진다.
- **설정**: 기간과 주기는 환경변수로 바꾼다(`repos/streaming/.env.example`).
- **검사 시점**: 규칙은 단위 테스트, 중복 판정 연산자는 테스트 하네스, 잡 전체와 복구는 미니 클러스터와 로컬 Iceberg 테이블로 매 PR에서 본다(R1~R7, R9, R11).
  실제 클러스터의 R8은 메인의 `e2e/test_silver_pipeline.py`가 본다(손으로 실행한다. 2026-12-21에 통과했다). Pod를 지우는 R10은 `e2e/test_recovery.py`, 과부하(R12)는 `e2e/test_backpressure.py`가 본다([`BRONZE.md`](BRONZE.md)).

## 아직 없는 것

- `LATE`와 `FUTURE_TIMESTAMP`를 보정해 silver에 다시 넣는 일: 격리 토픽(보존 7일)과 bronze에만 있다.
- 체크포인트 없이 처음부터 다시 시작한 경우의 복구는 런북 [`batch-reprocess.md`](../runbooks/batch-reprocess.md)를 따른다([`BATCH.md`](BATCH.md)).
- 격리된 `UNKNOWN_EVENT_TYPE` 이벤트를 잡을 올린 뒤 silver에 다시 넣는 일.
