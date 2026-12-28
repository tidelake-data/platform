# 런북: 과거 구간을 batch로 재처리한다

스트리밍 잡의 상태를 잃어 체크포인트 없이 처음부터 다시 시작했을 때, 또는 silver·gold·CDC silver의 값이 의심스러울 때 본다. batch 잡은 같은 규칙으로 bronze에서 다시 계산해 대조(`verify`)하거나 구간을 교체(`replace`)한다(BATCH-R1~R7). 실제 클러스터에서 스트리밍 결과와 재처리 결과가 같다는 것은 `e2e/test_batch.py`가 검증한다(BATCH-R8, R9).

| 대상 | 잡 | 구간 |
| --- | --- | --- |
| `silver.behavior_events` | `rebuild_silver` | `occurred_at`의 UTC 날짜 `[start, end)` |
| `gold.behavior_counts_1m`, `gold.product_activity_1m` | `rebuild_gold` | `window_start`의 UTC 날짜 `[start, end)` |
| `silver.products`, `silver.customers`, `silver.orders` | `merge_cdc --table <테이블>` | 테이블 전체 |

다루지 않는 것: `gold.session_funnel`(세션 종료가 도착 순서에 달려 다시 계산할 수 없다), `gold.category_activity_1m`, 교체한 gold를 ClickHouse에 다시 싣는 일. 교체 뒤 ClickHouse의 gold는 Iceberg와 달라질 수 있다.

## 0. 준비

잡은 호스트에서 Spark local 모드로 돌고 계정 `batch`로 카탈로그와 오브젝트 스토리지에 붙는다(ADR-0011). JDK 21이 필요하다.

```bash
set -a; . repos/infra/.env.local; set +a          # CATALOG_BATCH_*, S3_BATCH_*, LOCAL_CA_FILE
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
cd repos/batch && uv sync
```

## 1. 먼저 대조한다

대조는 테이블을 바꾸지 않는다. 다른 행이 있으면 `differing`이 0보다 크고 종료 코드가 1이다.

```bash
uv run python -m tidelake_batch.jobs.rebuild_silver --start 2026-12-27 --end 2026-12-28 --mode verify
uv run python -m tidelake_batch.jobs.rebuild_gold   --start 2026-12-27 --end 2026-12-28 --mode verify
uv run python -m tidelake_batch.jobs.merge_cdc --table orders --mode verify
```

결과는 테이블마다 한 줄이다: `job=.. mode=.. table=.. input=.. output=.. differing=.. previous_snapshot=..`.

- 이벤트의 silver 대조는 계약의 필드만 비교한다. Kafka 위치 셋은 중복 가운데 어느 것을 남겼는지에 따라 다를 수 있다.
- 판정 기간(`FUTURE_TOLERANCE_SECONDS`, `DEDUP_PERIOD_SECONDS`)은 스트리밍 silver 잡과 같은 값이어야 한다. 다르면 대조가 어긋난다.
- CDC는 `cdc-tables`가 bronze와 silver를 따로 커밋하므로, 두 커밋 사이에 읽으면 차이가 보일 수 있다. 20초(체크포인트 주기의 두 배) 뒤에 한 번 더 대조해 값이 같으면 그 값을 믿는다.

## 2. 교체한다

1. 대상 테이블에 쓰는 입력을 멈춘다. 로컬에서는 `loadgen`(이벤트, 원천 변경)을 멈추는 것이다. 스트리밍 잡을 멈추는 선언 스위치는 아직 없다. 교체를 읽기 시작한 뒤 그 구간에 다른 커밋이 생기면 잡은 교체하지 않고 실패한다(BATCH-R7). 그때는 다시 실행한다.
2. silver를 먼저, gold를 나중에 교체한다. gold는 silver에서 다시 계산한다.

   ```bash
   uv run python -m tidelake_batch.jobs.rebuild_silver --start 2026-12-27 --end 2026-12-28 --mode replace
   uv run python -m tidelake_batch.jobs.rebuild_gold   --start 2026-12-27 --end 2026-12-28 --mode replace
   uv run python -m tidelake_batch.jobs.merge_cdc --table orders --mode replace
   ```

3. 결과 줄의 `previous_snapshot`을 적어 둔다. 교체가 틀렸으면 [`table-rollback.md`](table-rollback.md)로 그 스냅숏에 되돌린다.
4. 같은 인자로 다시 대조해 `differing=0`인지 본다. 교체는 두 번 해도 결과가 같다(BATCH-R6).

## 3. 여러 날을 처리한다

날짜마다 DAG를 한 번씩 부른다. 시간표가 하루짜리 데이터 구간이라 `airflow dags test <DAG> D`는 `[D-1, D)`를 처리한다. 2026-12-27의 데이터를 처리하려면 `2026-12-28`을 넘긴다. 모드는 DAG의 `params.mode`(기본 `verify`)다.

```bash
export AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
uv run airflow db migrate
for day in 2026-12-26 2026-12-27 2026-12-28; do   # 데이터 2026-12-25 ~ 2026-12-27
  uv run airflow dags test rebuild_behavior "$day"
done
```

교체로 돌리려면 실행 설정으로 모드를 넘긴다(`--conf '{"mode": "replace"}'`). 이 경로는 아직 써 보지 않았다. 처음 쓸 때 결과 줄의 `mode=replace`를 확인한다.

## 하지 않는 것

- 대조 없이 바로 교체하지 않는다. 교체는 스트리밍 잡이 쓴 행을 덮어쓴다.
- 날짜에 맞지 않는 구간(예: 시각이 붙은 값)을 넘기지 않는다. 잡이 Spark를 띄우기 전에 거절한다.
- 판정 기간을 batch 쪽에서만 바꾸지 않는다. 스트리밍과 batch의 두 곳을 함께 바꾼다.
