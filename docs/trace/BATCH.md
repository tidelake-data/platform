<!-- scripts/harness.py trace가 생성한다. 직접 고치지 않는다. -->
# BATCH 추적 색인

| ID | 요구사항 | 테스트 | 구현 |
| --- | --- | --- | --- |
| BATCH-R1 | 잡 `rebuild_silver`가 `bronze.behavior_events`의 UTC 날짜 구간에서 계산한 행은 SILVER의 규칙을 지킨 이벤트이고 `event_id`가 유일하다. | `repos/batch/tests/jobs/rebuild_silver/test_transform.py` | `repos/batch/src/tidelake_batch/jobs/rebuild_silver/transform.py` |
| BATCH-R2 | 잡 `rebuild_gold`가 `silver.behavior_events`의 날짜 구간에서 계산한 `gold.behavior_counts_1m`, `gold.product_activity_1m`의 행은 GOLD-R2, R3의 값과 같다. | `repos/batch/tests/integration/test_reprocess.py`<br>`repos/batch/tests/jobs/rebuild_gold/test_transform.py` | `repos/batch/src/tidelake_batch/jobs/rebuild_gold/transform.py` |
| BATCH-R3 | 잡 `merge_cdc`가 `bronze.cdc_<테이블>`에서 계산한 행은 기본 키마다 `source_lsn`이 가장 큰 레코드이고, 그 레코드가 삭제인 키는 없다. | `repos/batch/tests/jobs/merge_cdc/test_transform.py` | `repos/batch/src/tidelake_batch/jobs/merge_cdc/transform.py` |
| BATCH-R4 | 대조 모드의 잡은 테이블을 바꾸지 않고, 다시 계산한 행과 대상 테이블의 행이 다르면 다른 행 수를 출력하고 실패로 끝난다. | `repos/batch/tests/integration/test_reprocess.py`<br>`repos/batch/tests/jobs/test_launch.py`<br>`repos/batch/tests/quality/test_compare.py`<br>`repos/batch/tests/quality/test_report.py` | `repos/batch/src/tidelake_batch/jobs/rebuild_silver/schema.py`<br>`repos/batch/src/tidelake_batch/jobs/reprocess.py`<br>`repos/batch/src/tidelake_batch/quality/compare.py` |
| BATCH-R5 | 교체 모드의 잡이 끝나면 대상 구간의 행은 다시 계산한 행과 같고, 구간 밖의 행은 실행 전과 같다. | `repos/batch/tests/integration/test_reprocess.py` | 없음 |
| BATCH-R6 | 같은 인자로 교체를 두 번 실행한 테이블의 행 집합은 한 번 실행한 것과 같다. | `repos/batch/tests/integration/test_reprocess.py` | 없음 |
| BATCH-R7 | 교체 모드의 잡이 읽기 시작한 뒤 대상 구간에 다른 커밋이 생기면, 잡은 테이블을 바꾸지 않고 실패로 끝난다. | `repos/batch/tests/integration/test_reprocess.py` | `repos/batch/src/tidelake_batch/jobs/launch.py`<br>`repos/batch/src/tidelake_batch/jobs/rebuild_gold/job.py`<br>`repos/batch/src/tidelake_batch/jobs/reprocess.py`<br>`repos/batch/src/tidelake_batch/tables/io.py` |
| BATCH-R8 | 실제 클러스터에서 스트리밍 잡이 만든 `silver.behavior_events`와 gold 두 구간 테이블의 행은, 같은 구간을 교체 모드로 재처리한 뒤의 행과 같다. | `e2e/batch.py`<br>`e2e/test_batch.py`<br>`tests/test_e2e_batch.py` | `repos/batch/src/tidelake_batch/jobs/rebuild_silver/config.py` |
| BATCH-R9 | 실제 클러스터에서 스트리밍 잡이 만든 `silver.<테이블>` 셋의 행은 `merge_cdc`를 교체 모드로 실행한 뒤의 행과 같다. | `e2e/test_batch.py` | 없음 |
| BATCH-R10 | 잡 `compact_table`이 끝나면 대상 파티션마다 목표 크기의 75%보다 작은 데이터 파일은 하나 이하다. | `repos/batch/tests/integration/test_maintenance.py`<br>`repos/batch/tests/jobs/test_configs.py` | `repos/batch/src/tidelake_batch/tables/io.py` |
| BATCH-R11 | `compact_table`과 `expire_snapshots` 실행 전후에 테이블의 행 집합은 같다. | `repos/batch/tests/integration/test_maintenance.py` | 없음 |
| BATCH-R12 | 쓰기가 없는 동안 컴팩션한 테이블을 읽을 때 적용되는 삭제 파일이 없다. | `e2e/batch.py`<br>`e2e/test_batch.py`<br>`tests/test_e2e_batch.py` | 없음 |
| BATCH-R13 | 잡 `expire_snapshots`가 끝나면 지정한 시각보다 오래된 스냅숏은 최근 N개에 드는 것만 남는다. | `repos/batch/tests/integration/test_maintenance.py`<br>`repos/batch/tests/jobs/test_configs.py` | `repos/batch/src/tidelake_batch/tables/io.py` |
| BATCH-R14 | 스트리밍 잡 넷이 쓰는 도중에 모든 테이블을 컴팩션하고 스냅숏을 만료해도, 전송이 끝난 뒤 bronze·silver·gold·ClickHouse·CDC silver의 결과는 기대 결과와 같다. | `e2e/test_batch.py`<br>`e2e/test_batch_maintenance.py`<br>`repos/batch/tests/dags/test_dags.py`<br>`repos/batch/tests/test_tables.py` | 없음 |
| BATCH-R15 | BATCH-R14의 실행 동안 스트리밍 잡 넷의 재시작 횟수는 늘지 않는다. | `e2e/test_batch_maintenance.py` | 없음 |
| BATCH-R16 | 잡 `rollback_table`이 끝나면 테이블의 행 집합은 지정한 스냅숏의 행 집합과 같다. | `repos/batch/tests/integration/test_maintenance.py` | 없음 |
| BATCH-R17 | DAG를 날짜 하나로 실행하면 각 태스크는 그 날짜의 데이터 구간(시작, 끝)을 인자로 잡을 실행한다. | `repos/batch/tests/dags/test_dags.py`<br>`repos/batch/tests/test_submit.py` | `repos/batch/src/tidelake_batch/submit.py` |
| BATCH-R18 | 배치 잡은 계정 `batch`로 TLS와 인증을 거쳐 카탈로그와 오브젝트 스토리지에 붙고, 이 계정은 테이블을 만들거나 지울 수 없고 `lakehouse` 밖의 버킷에 닿지 못한다. | `repos/infra/tests/cluster/test_batch_account.py`<br>`repos/infra/tests/static/test_batch_account.py` | `repos/batch/.env.example`<br>`repos/infra/environments/local/catalog-setup.values.yaml`<br>`repos/infra/scripts/up.sh` |
