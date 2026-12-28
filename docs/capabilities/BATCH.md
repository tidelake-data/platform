# BATCH: 재처리, CDC 병합, 컴팩션

스트리밍 잡이 만든 silver와 gold를 bronze에서 다시 계산해 대조하거나 교체하고, 작은 파일을 합치고 오래된 스냅숏을 지우는 Spark 잡과 Airflow DAG다.
실행 위치의 결정은 ADR-0011에 있다.

- 관련 레포: `batch`, `infra`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/BATCH.md`](../trace/BATCH.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| BATCH-R1 | 잡 `rebuild_silver`가 `bronze.behavior_events`의 UTC 날짜 구간에서 계산한 행은 SILVER의 규칙을 지킨 이벤트이고 `event_id`가 유일하다. |
| BATCH-R2 | 잡 `rebuild_gold`가 `silver.behavior_events`의 날짜 구간에서 계산한 `gold.behavior_counts_1m`, `gold.product_activity_1m`의 행은 GOLD-R2, R3의 값과 같다. |
| BATCH-R3 | 잡 `merge_cdc`가 `bronze.cdc_<테이블>`에서 계산한 행은 기본 키마다 `source_lsn`이 가장 큰 레코드이고, 그 레코드가 삭제인 키는 없다. |
| BATCH-R4 | 대조 모드의 잡은 테이블을 바꾸지 않고, 다시 계산한 행과 대상 테이블의 행이 다르면 다른 행 수를 출력하고 실패로 끝난다. |
| BATCH-R5 | 교체 모드의 잡이 끝나면 대상 구간의 행은 다시 계산한 행과 같고, 구간 밖의 행은 실행 전과 같다. |
| BATCH-R6 | 같은 인자로 교체를 두 번 실행한 테이블의 행 집합은 한 번 실행한 것과 같다. |
| BATCH-R7 | 교체 모드의 잡이 읽기 시작한 뒤 대상 구간에 다른 커밋이 생기면, 잡은 테이블을 바꾸지 않고 실패로 끝난다. |
| BATCH-R8 | 실제 클러스터에서 스트리밍 잡이 만든 `silver.behavior_events`와 gold 두 구간 테이블의 행은, 같은 구간을 교체 모드로 재처리한 뒤의 행과 같다. |
| BATCH-R9 | 실제 클러스터에서 스트리밍 잡이 만든 `silver.<테이블>` 셋의 행은 `merge_cdc`를 교체 모드로 실행한 뒤의 행과 같다. |
| BATCH-R10 | 잡 `compact_table`이 끝나면 대상 파티션마다 목표 크기의 75%보다 작은 데이터 파일은 하나 이하다. |
| BATCH-R11 | `compact_table`과 `expire_snapshots` 실행 전후에 테이블의 행 집합은 같다. |
| BATCH-R12 | 쓰기가 없는 동안 컴팩션한 테이블을 읽을 때 적용되는 삭제 파일이 없다. |
| BATCH-R13 | 잡 `expire_snapshots`가 끝나면 지정한 시각보다 오래된 스냅숏은 최근 N개에 드는 것만 남는다. |
| BATCH-R14 | 스트리밍 잡 넷이 쓰는 도중에 모든 테이블을 컴팩션하고 스냅숏을 만료해도, 전송이 끝난 뒤 bronze·silver·gold·ClickHouse·CDC silver의 결과는 기대 결과와 같다. |
| BATCH-R15 | BATCH-R14의 실행 동안 스트리밍 잡 넷의 재시작 횟수는 늘지 않는다. |
| BATCH-R16 | 잡 `rollback_table`이 끝나면 테이블의 행 집합은 지정한 스냅숏의 행 집합과 같다. |
| BATCH-R17 | DAG를 날짜 하나로 실행하면 각 태스크는 그 날짜의 데이터 구간(시작, 끝)을 인자로 잡을 실행한다. |
| BATCH-R18 | 배치 잡은 계정 `batch`로 TLS와 인증을 거쳐 카탈로그와 오브젝트 스토리지에 붙고, 이 계정은 테이블을 만들거나 지울 수 없고 `lakehouse` 밖의 버킷에 닿지 못한다. |

## 현재 동작

- **실행 위치**: 잡은 호스트의 Spark local 모드(`local[2]`, PySpark 4.1.4, Iceberg 런타임 1.12.0, JDK 21)로 돌고 클러스터의 카탈로그와 오브젝트 스토리지에 호스트 포트로 붙는다. Airflow 3.4.1은 `airflow dags test`로만 돌리고 스케줄러와 API 서버를 띄우지 않는다.
- **재처리 잡**: `uv run python -m tidelake_batch.jobs.<잡> --start D --end D+1 --mode verify|replace`. 구간은 UTC 날짜 단위만 받는다.

| 잡 | 읽는 곳 | 대상 | 구간 |
| --- | --- | --- | --- |
| `rebuild_silver` | `bronze.behavior_events` | `silver.behavior_events` | `occurred_at`의 날짜 |
| `rebuild_gold` | `silver.behavior_events` | `gold.behavior_counts_1m`, `gold.product_activity_1m` | `window_start`의 날짜 |
| `merge_cdc --table T` | `bronze.cdc_<테이블>` 전체 | `silver.<테이블>` | 테이블 전체 |

- **규칙**: silver는 [`SILVER.md`](SILVER.md)의 사유 판정과 같은 순서, 같은 기본값이다. 중복은 (`kafka_timestamp`, `kafka_partition`, `kafka_offset`)이 가장 작은 행을 남긴다. 스트리밍은 먼저 처리한 것을 남기므로 대조는 계약의 필드만 비교한다.
- **대조**(`verify`, 기본): 다시 계산한 행과 대상 구간의 행을 양방향으로 비교한다.
- **교체**(`replace`): 읽기 시작할 때의 스냅숏 번호를 잡아 두고 구간 조건의 덮어쓰기에 `isolation-level=serializable`과 `validate-from-snapshot-id`를 준다. 그 뒤 구간에 커밋이 생겼으면 Iceberg가 커밋을 거부한다(R7).
- **결과 줄**: `job=.. mode=.. table=.. input=.. output=.. differing=.. previous_snapshot=..`.
- **유지 잡**: `compact_table`은 `rewrite_data_files`(binpack, 목표 크기는 기본값 512MB) 뒤에 `rewrite_position_delete_files`를 부른다. `--before <날짜>`는 그 날짜 앞의 파티션만 고른다. 합친 파일은 컴팩션을 시작할 때의 순번을 받아, 도는 동안 Flink가 커밋한 동등 삭제가 합친 파일에도 적용된다. `expire_snapshots`는 최근 10개보다 적게 남기라는 인자를 거절한다.
- **유지 대상**: `tables/names.py`의 bronze 넷, silver 넷, gold 셋이다. `batch`가 고정한 계약(0.5.0)에 없는 `gold.category_activity_1m`은 들지 않는다.
- **DAG**: 시간표는 `CronDataIntervalTimetable("@daily", timezone="UTC")`이고 `catchup=False`, `max_active_runs=1`이다. `airflow dags test <DAG> D`는 구간 [D-1, D)를 처리한다. 2026-12-27의 데이터는 `2026-12-28`을 넘겨 처리한다.

| DAG | 태스크 |
| --- | --- |
| `rebuild_behavior` | `rebuild_silver` → `rebuild_gold`. 모드는 `params.mode`(기본 `verify`) |
| `rebuild_cdc` | 테이블마다 `merge_cdc` |
| `maintain_tables` | 테이블마다 컴팩션 → 만료를 한 줄로 잇는다. 구간의 끝 앞의 파티션을 합치고, 끝에서 7일 전보다 오래된 스냅숏을 최근 20개만 남긴다 |

- **스냅숏을 남기는 이유**: 스트리밍 잡은 앞 단계 테이블의 스냅숏을 이어 읽고, 커밋의 중복을 스냅숏 요약의 체크포인트 번호로 가린다.
- **계정**(R18): 카탈로그 계정 `batch`(역할 `batch_maintainer`)는 테이블의 읽기·쓰기·속성 변경만 된다. S3 신원은 `lakehouse`의 읽기·쓰기·목록만 된다. 이 신원은 떠 있는 클러스터에는 들어가지 않아 `down.sh` 뒤 `up.sh`로 다시 만들어야 한다. 접속 정보는 `CATALOG_BATCH_*`, `S3_BATCH_*`다.
- **런북**: 재처리는 [`batch-reprocess.md`](../runbooks/batch-reprocess.md), 되돌리기는 [`table-rollback.md`](../runbooks/table-rollback.md)에 있다.
- **검사 시점**: 변환(R1~R3), 대조·교체(R4~R7), 유지(R10, R11, R13, R16), DAG(R17)는 `batch`의 단위 테스트와 로컬 Iceberg 카탈로그의 통합 테스트가 매 PR에서 본다. R18은 `infra`의 `tests/static/test_batch_account.py`와 `tests/cluster/test_batch_account.py`가 본다. 메인의 `e2e/test_batch.py`(R8, R9, R12)와 `e2e/test_batch_maintenance.py`(R14, R15)는 `-m "e2e and batch"`로 손으로 실행하고 결과를 `e2e/results/batch.json`에 남긴다. 교체가 테이블을 덮어쓰므로 평소의 `-m e2e`에서는 뺀다.

## 아직 없는 것

- Airflow와 Spark를 클러스터에 올리는 일, 스케줄 실행: 자원 한도(INFRA-R8)에 자리가 없다.
- `gold.session_funnel`과 `gold.category_activity_1m`의 재처리, 교체한 gold를 ClickHouse에 다시 싣는 일.
- `LATE`·`FUTURE_TIMESTAMP`의 보정과 `UNKNOWN_EVENT_TYPE`의 재적재, 고아 파일 정리.
