---
spec: 016
status: 초안
---

# 016 설계

## 결정 요약

| 항목 | 결정 | 근거 |
| --- | --- | --- |
| Spark 실행 위치 | 호스트(Mac)의 local 모드. 클러스터의 카탈로그와 오브젝트 스토리지에 호스트 포트로 붙는다 | 메인 `e2e/gold.py`가 같은 방식으로 Iceberg gold를 읽고 있다. 클러스터에 컨테이너를 더하지 않는다 |
| Airflow 실행 위치 | 호스트에서 `airflow dags test`로만 실행한다. 스케줄러, API 서버, 실행기를 띄우지 않는다 | 열리는 접속점이 없어 TLS·인증 대상이 생기지 않는다. 자원 한도에 자리가 없다 |
| 재처리의 쓰기 | 기본은 대조(쓰지 않음), 교체는 구간 단위 덮어쓰기에 동시 커밋 검증을 건다 | 스트리밍 잡이 쓰는 테이블을 조용히 덮어쓰지 않는다 |
| "병합"의 뜻 | CDC의 변경 이력(`bronze.cdc_<테이블>`)을 기본 키별 최신 값으로 합쳐 `silver.<테이블>`을 다시 만드는 일 | ADR-0002의 배치 행("백필, 병합, 컴팩션")과 ROADMAP의 silver 정의("CDC 병합한 현재 상태"), BRONZE-R13의 규칙 |
| 컴팩션 | Iceberg의 Spark 프로시저 `rewrite_data_files`, `rewrite_position_delete_files`, `expire_snapshots` | 동등 삭제를 읽고 합칠 수 있는 엔진이 Spark다(PyIceberg 0.12.0은 읽지 못한다. GOLD.md) |

## 버전

| 구성 요소 | 버전 | 확인한 곳(2026-12-27) |
| --- | --- | --- |
| PySpark | 4.1.4 | 메인 `uv.lock`이 고정한 값이다. PyPI의 4.1 계열 마지막 판이다(2026-10-27 올림). 4.2.1, 4.3.0이 있으나 Iceberg의 Spark 런타임이 4.1용이라 올리지 않는다 |
| Iceberg Spark 런타임 | `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`, `iceberg-aws-bundle:1.12.0` | `e2e/gold.py`와 `repos/streaming/gradle/libs.versions.toml`(Iceberg 1.12.0, ADR-0008). iceberg.apache.org의 최신 문서도 1.12.0이다 |
| 카탈로그 | Polaris 1.9.1(REST) | ADR-0008. 바꾸지 않는다 |
| Airflow | 3.4.1 | PyPI `apache-airflow`의 최신 판. `requires_python`은 `>=3.11, !=3.15.*`. 설치 문서(airflow.apache.org/docs/apache-airflow/stable/installation/prerequisites.html)가 시험한 Python은 3.11~3.14, 메타데이터 DB는 PostgreSQL 14~18, MySQL 8.0·8.4, SQLite 3.15 이상이다. SQLite는 운영에 쓰지 말라고 적혀 있다 |
| Python | 3.12 이상(`requires-python = ">=3.12"`) | 다른 Python 레포 셋과 같다. Airflow가 시험한 범위 안이고, 메인 레포가 같은 조건에서 PySpark 4.1.4를 쓰고 있다 |
| JDK | 21 | Spark 4.1은 17과 21에서 돈다. 이 Mac의 기본 JDK 24에서는 뜨지 않는다(STATUS). 호스트에 `openjdk@21`이 있다. CI는 `streaming`의 `checks.yml`이 고정한 `actions/setup-java`(v6.3.0)를 쓴다 |

`uv.lock`으로 고정한다. Airflow는 공식 constraints 파일 대신 `uv.lock`이 풀어 낸 값으로 고정하므로, 첫 순서에서 PySpark와 한 환경에 설치되는지 확인한다.

## 데이터 흐름

```
[호스트]  airflow dags test <dag> <날짜>            (SQLite 메타데이터, 프로세스 하나)
             └─ BashOperator: uv run python -m tidelake_batch.jobs.<잡> --start D --end D+1 ...
                  └─ SparkSession(local[2]) ──TLS+OAuth2──▶ Polaris  localhost:8181
                                             ──TLS+키────▶ SeaweedFS S3  localhost:8333
[클러스터] Flink 잡 넷이 같은 테이블에 계속 쓴다(변경 없음)
```

### 재처리 잡 셋

세 잡은 같은 틀이다: 인자 → 설정 → 읽기 → `transform.py`(순수 함수) → 대조 또는 교체.

| 잡 | 읽는 곳 | 계산 | 대상 | 구간 |
| --- | --- | --- | --- | --- |
| `rebuild_silver` | `bronze.behavior_events` | 격리 사유 다섯에 걸리지 않는 행을 `event_id`로 묶어 하나만 남긴다 | `silver.behavior_events` | `occurred_at`의 UTC 날짜 `[start, end)` |
| `rebuild_gold` | `silver.behavior_events` | 구간·`event_type`·`platform`별 건수, 구간·`product_id`별 종류별 건수와 수량 합 | `gold.behavior_counts_1m`, `gold.product_activity_1m` | `window_start`의 UTC 날짜 `[start, end)` |
| `merge_cdc` | `bronze.cdc_<테이블>` 전체 | 기본 키마다 `source_lsn`이 가장 큰 레코드, 삭제는 뺀다 | `silver.<테이블>` | 테이블 전체(현재 상태는 구간이 없다) |

- **구간은 날짜 단위만 받는다.** bronze, silver, gold 구간 테이블이 모두 같은 시각 컬럼의 일 단위로 나뉘어 있어(BRONZE-R3, SILVER.md, GOLD.md) 하루의 silver는 같은 날의 bronze에서만 나온다. 날짜에 맞지 않는 구간은 거절한다. 파일 일부만 걸치는 덮어쓰기를 만들지 않기 위해서다.
- **silver의 규칙**: SILVER.md의 사유 표와 같은 순서, 같은 기본값(`FUTURE_TOLERANCE_SECONDS=300`, `DEDUP_PERIOD_SECONDS=3600`)이다. 판정이 이벤트의 값만 쓰므로(SILVER.md "판정은 이벤트의 값만 쓴다") bronze에서 같은 결과가 나온다. 중복 가운데 남기는 행은 (`kafka_timestamp`, `kafka_partition`, `kafka_offset`)이 가장 작은 것이다. 스트리밍은 먼저 처리한 것을 남기므로 Kafka 위치 셋은 다를 수 있다. 그래서 대조는 계약의 필드만 비교한다.
- **gold의 규칙**: `loadgen`의 `behavior/aggregate.py`가 같은 규칙의 기대 값 계산이다. `UNKNOWN`의 처리(GOLD.md)도 같게 한다.
- **기간 설정의 중복**: 판정 기간은 `streaming`의 환경변수와 `batch`의 설정 두 곳에 있다. 어긋나면 BATCH-R8의 대조가 실패한다.
- **대조 모드**(기본): 다시 계산한 행과 대상 구간의 행을 양방향 `exceptAll`로 비교해 다른 행 수를 한 줄로 낸다. 쓰지 않는다.
- **교체 모드**: 읽기 시작할 때 대상 테이블의 스냅숏 번호를 잡아 두고, 구간 조건의 덮어쓰기(`writeTo(...).overwrite(조건)`)에 `isolation-level=serializable`과 `validate-from-snapshot-id`를 준다. 그 뒤에 구간에 커밋이 생겼으면 Iceberg가 커밋을 거부한다(R7). 교체 전의 스냅숏 번호를 결과 줄에 남긴다(되돌릴 때 쓴다).
- **결과 줄**: `job=<잡> mode=<모드> table=<테이블> input=<건수> output=<건수> differing=<건수> previous_snapshot=<번호>`. e2e와 런북이 읽는다.

### 유지 잡 셋

| 잡 | 하는 일 |
| --- | --- |
| `compact_table` | `rewrite_data_files`(binpack, `min-input-files=2`, `delete-file-threshold=1`, `remove-dangling-deletes=true`, `max-concurrent-file-group-rewrites=1`) 뒤에 `rewrite_position_delete_files`(`rewrite-all=true`). `--before <날짜>`를 주면 그 날짜 앞의 파티션만 고른다 |
| `expire_snapshots` | `expire_snapshots(older_than, retain_last, stream_results=true)`. 시각은 인자로 받는다 |
| `rollback_table` | `rollback_to_snapshot(table, snapshot_id)` |

- 목표 파일 크기는 프로시저의 기본값 512MB를 쓴다. 75% 미만이 다시 쓸 후보다(Iceberg 1.12.0 문서의 Procedures). 로컬의 파티션은 이보다 작아 파일 하나가 된다.
- `use-starting-sequence-number`는 기본값(true)을 둔다. 합친 파일이 컴팩션을 시작할 때의 순번을 받으므로, 도는 동안 Flink가 커밋한 동등 삭제가 합친 파일에도 적용된다.
- 대상 테이블 목록과 시각 컬럼은 `tables/names.py`의 상수다(bronze 넷, silver 넷, gold 셋).
- DAG는 `--before`에 데이터 구간의 끝을 넘겨 닫힌 날짜만 합친다. e2e는 다음 날을 넘겨 오늘 파티션까지 합친다(더 어려운 쪽을 검증한다).

### DAG 셋

| DAG | 스케줄 | 태스크 |
| --- | --- | --- |
| `rebuild_behavior` | `@daily`, `catchup=False`, `max_active_runs=1` | `rebuild_silver` → `rebuild_gold`. 모드는 `params.mode`(기본 `verify`) |
| `rebuild_cdc` | 같다 | `merge_products`, `merge_customers`, `merge_orders` |
| `maintain_tables` | 같다 | 테이블마다 `compact_<테이블>` → `expire_<테이블>`. 테이블 사이는 한 줄로 잇는다(S3 게이트웨이에 부하를 겹치지 않는다) |

태스크는 `BashOperator` 하나이고 명령은 `submit.py`의 순수 함수가 만든다. 재시도는 재처리 0회(대조 실패는 다시 해도 같다), 유지 2회에 간격 60초다. 범위를 여러 날로 돌리는 것은 런북이 날짜마다 `airflow dags test`를 부르는 것으로 한다.

시간표는 `CronDataIntervalTimetable("@daily", timezone="UTC")`를 명시한다. Airflow 3의 `schedule="@daily"`는 길이 0의 데이터 구간을 만들어 잡이 `end must be after start`로 거절하기 때문이다. 이 시간표에서 `airflow dags test <DAG> D`는 구간 [D-1, D)를 처리하므로, 2026-12-27의 데이터를 처리하려면 `2026-12-28`을 넘긴다.

## 자원

- **계속 떠 있는 컨테이너는 늘지 않는다.** INFRA-R8의 합(메모리 22.0GiB, CPU 12.0코어)은 그대로다. `infra`에 더하는 것은 계정 하나의 선언이고, 카탈로그 설정 Job은 값이 바뀌어 한 번 다시 돈다(Job은 합계에 들지 않는다. `tests/static/manifests.py`의 `LONG_RUNNING`).
- **호스트**: Spark 드라이버 하나(`local[2]`, `spark.driver.memory` 기본 2g)와 Airflow 프로세스 하나가 잡이 도는 동안만 뜬다.
- **클러스터가 받는 부하**: 컴팩션은 데이터를 S3 게이트웨이(512Mi)와 볼륨 서버(384Mi)로 읽고 다시 쓴다. 둘 다 잡 파일을 올릴 때 메모리 부족으로 죽은 적이 있다(STATUS 남은 문제 ②). 파일 묶음을 하나씩, 테이블을 차례로 처리한다.

## 계약 변경

없다. `batch`는 `contracts.lock`으로 계약의 커밋을 고정하고, 테이블의 컬럼과 키를 그 커밋의 `tables.toml`, `sources.toml`, 스키마에서 생성한다(`tools/generate_types.py`, `loadgen`과 같은 방식).

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| 메인 | `harness/config.toml`의 `[repos.batch]`(스택 `python`, `spark`, `coverage_min = 90`), `harness/repos/batch/checks.yml`·`lefthook.yml`, `tests/test_harness_config.py`, `CLAUDE.md`의 레포 지도, `e2e/batch.py`·`e2e/test_batch.py`(표식 `batch`), `docs/runbooks/` 둘, `docs/capabilities/BATCH.md`, ADR |
| `batch` | 새 레포. 잡 여섯, DAG 셋, `tables/`, `quality/`, `session.py`, `submit.py`, 테스트 |
| `infra` | 카탈로그 계정 `batch`(역할 `batch_maintainer`), S3 계정 `batch`, 비밀값 생성과 `.env.local` 항목 넷(`CATALOG_BATCH_CLIENT_ID`, `CATALOG_BATCH_CLIENT_SECRET`, `S3_BATCH_ACCESS_KEY`, `S3_BATCH_SECRET_KEY`), 정적·클러스터 테스트 |

`batch`의 구조는 `harness/rules/batch.md`를 따른다. 그 문서에 없는 것은 둘이다.

- `src/tidelake_batch/submit.py`: 잡 이름과 구간에서 실행 명령(인자 목록)을 만드는 순수 함수. DAG 파일이 정의만 가지게 한다. 운영에서 실행 방식을 바꿀 때 고칠 곳이 이 파일 하나다.
- `tools/generate_types.py`와 `contracts.lock`: `python.md`의 `tools/` 자리다.

커버리지 하한은 90%(줄과 분기)다. 재는 대상에서 `jobs/*/__main__.py`(진입점)와 `session.py`(접속 조립, e2e가 검증한다)를 뺀다. `dags/`는 `src/` 밖이라 재지 않는다(CONSTRAINTS "DAG 정의는 대상에서 뺀다"). `tables/`는 로컬 Iceberg 카탈로그로 도는 통합 테스트가 매 PR에서 덮는다. 의존 방향은 import-linter로 검사한다: `transform`, `quality`, `submit`은 `tables`와 `session`을 모른다.

카탈로그 계정 `batch`의 권한은 `TABLE_LIST`, `TABLE_READ_PROPERTIES`, `TABLE_WRITE_PROPERTIES`, `TABLE_READ_DATA`, `TABLE_WRITE_DATA`, `NAMESPACE_LIST`, `NAMESPACE_READ_PROPERTIES`다. 테이블을 만들거나 지우는 권한은 주지 않는다(`batch.md` "잡에서 테이블을 만들거나 컬럼을 바꾸지 않는다"). S3 계정은 `lakehouse`의 읽기·쓰기·목록이다. 접속 정보는 환경변수로만 받고 `.env.example`에 이름만 적는다.

## 현재 동작 문서에 반영할 것(마무리 때)

- 새 문서 `docs/capabilities/BATCH.md`. 요구사항 18개와 동작을 8000바이트 안에 쓴다.
- `BRONZE.md`의 "컴팩션과 스냅숏 정리: 7단계…" 줄을 "고아 파일 정리는 없다. 컴팩션과 스냅숏 만료는 [`BATCH.md`](BATCH.md)"로 바꾼다.
- `SILVER.md`의 "아직 없는 것" 셋 가운데 "체크포인트 없이 처음부터 다시 시작한 경우의 복구" 줄을 런북 `batch-reprocess.md`를 가리키게 바꾸고, 나머지 둘에서 "7단계"를 지운다(이번에 하지 않기로 했다).
- `GOLD.md`(7968바이트)는 "gold의 과거 구간 다시 만들기와 컴팩션: 7단계."(63바이트)를 "구간 재처리와 컴팩션: `BATCH.md`."(42바이트)로 바꾼다. 늘지 않는다.
- `STATUS.md`의 단계 표와 레포 상태, "아직 하지 않은 것"에 범위 밖 항목(세션 테이블 재처리, ClickHouse 재적재, 고아 파일 정리, 스케줄 실행).

## 검토한 대안

| 대안 | 장점 | 단점 | 선택 |
| --- | --- | --- | --- |
| (가) Airflow를 클러스터에 최소 구성으로 올리고 다른 컨테이너를 줄인다 | 스케줄 실행까지 본다 | Airflow 설치 문서의 권장 메모리가 4GB 이상이다. 합계 22.0GiB가 꽉 차 있고 2026-12-27의 조정은 128Mi 단위였다. S3 게이트웨이와 볼륨 서버는 이미 메모리 부족으로 죽은 적이 있어 4GiB를 덜 곳이 없다 | 버림 |
| (나)+(다) 호스트에서 Spark local 모드와 `airflow dags test` | 컨테이너가 늘지 않는다. e2e가 검증한 접속 방식을 그대로 쓴다. 열리는 포트가 없다 | 스케줄러가 없어 정해진 시각의 실행, 재시도 대기, 동시 실행 제한을 검증하지 못한다. 운영의 실행 방식(클러스터 안의 Spark)과 다르다 | **선택** |
| (라) Spark 잡을 Kubernetes Job으로 실행 | 운영과 같은 실행 방식이다. Job은 정적 합계에 들지 않는다 | Docker VM 23.4GiB에서 상한 합 22.0GiB를 빼면 1.4GiB가 남는다. Spark 드라이버 Pod는 기본 힙 1GiB에 오버헤드 384MiB로 1.4GiB쯤이라, 노드의 시스템 몫과 겹친다. 이미지 빌드 러너가 `streaming`에만 등록돼 있어(ADR-0010) 러너 등록과 이미지 워크플로가 더 든다 | 버림 |
| `airflow standalone`으로 화면까지 띄운다 | 화면에서 실행 이력을 본다 | API 서버가 평문 포트를 연다(ADR-0007에 어긋난다). TLS를 걸려면 인증서 배포가 더 든다 | 버림 |
| `SparkSubmitOperator`(apache-spark 프로바이더) | Airflow의 표준 연산자다 | 접속 정보를 Airflow의 메타데이터 DB에 둬야 한다. local 모드에서는 얻는 것이 없다 | 버림. 운영에서는 `submit.py`만 바꾼다 |
| 재처리 결과를 별도 테이블에 쓰고 비교한다 | 원본 테이블을 건드리지 않는다 | 잡이 테이블을 만들어야 한다(`batch.md` 위반). 계정에 생성 권한이 필요하다 | 버림. 대조 모드는 쓰지 않고 비교한다 |
| 교체를 `MERGE INTO`로 한다(CDC) | 바뀐 행만 쓴다 | silver에는 삭제된 키의 흔적이 없어, silver가 bronze보다 앞서 있으면 지워진 행을 되살린다 | 버림. 전체를 덮어쓰고 동시 커밋을 거부한다 |
| `remove_orphan_files`를 넣는다 | 실패한 쓰기의 파일까지 지운다 | 기준 시각을 잘못 주면 Flink가 쓰고 아직 커밋하지 않은 파일을 지운다. 기본값이 3일이라 로컬에서 검증할 대상을 만들 수 없다 | 버림(범위 밖) |

## 장애 시 동작

- **입력이 잘못됐을 때**: 날짜에 맞지 않는 구간, 끝이 시작보다 앞선 구간, 모르는 테이블은 Spark를 띄우기 전에 거절한다. 규칙을 어긴 이벤트는 예외가 아니라 결과에서 빠진다(SILVER의 격리와 같은 판정이다). 격리 토픽에는 쓰지 않는다.
- **교체 도중 스트리밍 잡이 같은 구간에 커밋했을 때**: 커밋이 거부되고 테이블은 그대로다(R7). 다시 실행한다. 런북은 대상 테이블에 쓰는 잡의 입력이 멈춘 뒤에 교체하라고 적는다.
- **CDC 교체의 남는 위험**: `cdc-tables`는 체크포인트마다 bronze와 silver를 따로 커밋한다. 그 사이에 잡이 bronze를 읽으면 silver보다 뒤처진 값으로 덮을 수 있다. 런북은 교체 전에 대조를 두 번(체크포인트 주기 10초의 두 배 간격) 돌려 값이 같은지 보게 한다.
- **컴팩션과 Flink 커밋이 겹칠 때**: 양쪽 다 Iceberg의 낙관적 동시성으로 커밋한다. 메타데이터 교체가 겹치면 진 쪽이 최신 메타데이터로 다시 시도한다(`commit.retry.num-retries` 기본 4회). 추가만 하는 테이블은 다시 쓴 파일과 새 파일이 겹치지 않는다. upsert 테이블은 위의 순번 규칙으로 동등 삭제가 유지된다. 재시도를 다 쓰면 잡이 실패하고 테이블은 그대로다. DAG가 다시 실행한다.
- **스냅숏 만료와 Flink**: (1) `silver-behavior`와 `gold-behavior`는 앞 단계 테이블의 스냅숏을 이어 읽는다. 마지막으로 읽은 스냅숏이 만료되면 이어 읽지 못한다. (2) Flink의 Iceberg 커미터는 스냅숏 요약에 남긴 체크포인트 번호로 같은 커밋을 다시 하지 않는다(`streaming`의 gold 잡 주석). Flink가 쓴 스냅숏이 모두 만료되면 복구 때 같은 파일을 다시 커밋할 수 있다. 그래서 DAG는 데이터 구간의 끝에서 7일 전을 기준으로, 최근 20개를 남긴다. 잡은 최근 10개보다 적게 남기라는 인자를 거절한다(e2e는 하한 그대로 10을 준다).
- **잡이 도중에 죽었을 때**: 대조는 쓴 것이 없다. 교체는 커밋 하나라 반영되거나 반영되지 않는다. 컴팩션이 쓰다 만 파일은 고아 파일로 남는다(범위 밖).
- **되돌리기**: 스트리밍 잡이 쓰는 테이블을 되돌리면 그 뒤의 커밋이 사라진다. 런북은 git으로 잡을 멈춘 뒤 되돌리고, 그 구간을 재처리로 채우게 한다.

## 성능 목표와 측정 방법

| 항목 | 목표 | 재는 방법 |
| --- | --- | --- |
| `batch`의 PR 검사 | 10분 이내(`harness.md`) | CI 실행 시간. Iceberg 런타임 jar를 받는 시간을 포함한다 |
| 재처리 잡 하나(로컬의 하루 구간) | 600초 이내(e2e의 기존 제한 시간과 같다) | `e2e/results/batch.json`에 잡별 걸린 시간, 입력·출력 건수 |
| 컴팩션 | 파티션마다 데이터 파일 하나 | 같은 파일에 테이블별 실행 전후의 데이터 파일 수, 삭제 파일 수, 걸린 시간 |
| 스트리밍 잡의 재시작 | 0회(R15) | Prometheus의 `flink_jobmanager_job_numRestarts`(`e2e/metrics.py`) |

## 구현 첫 순서에서 실측할 것

문서로 확인하지 못했다. 결과가 다르면 spec을 먼저 고친다.

1. Flink가 쓴 동등 삭제가 있는 테이블에서 `rewrite_data_files`가 끝난 뒤 R12의 조건이 성립하는지. Iceberg 문서는 `remove-dangling-deletes`가 "global equality deletes"에는 적용되지 않는다고 적는다. 나누지 않은 테이블(`gold.session_funnel`, `silver.<테이블>` 셋)의 동등 삭제가 여기에 든다. R12는 삭제 파일의 수가 아니라 순번으로 적었다.
2. 스트리밍 잡이 쓰는 중의 컴팩션에서 Flink의 커밋이 검증 오류로 실패하지 않는지(R15).
3. `silver-behavior`, `gold-behavior`의 Iceberg source가 컴팩션(replace)과 교체(overwrite) 스냅숏을 건너뛰는지. 건너뛰지 않으면 gold가 같은 이벤트를 두 번 센다(R14가 잡는다).
4. Polaris에서 위 권한 일곱으로 커밋과 프로시저가 되는지, SeaweedFS에서 파일 삭제가 되는지(R18).
5. Airflow 3.4.1과 PySpark 4.1.4가 한 `uv` 환경에 풀리는지, `airflow dags test`가 SQLite에서 도는지.
