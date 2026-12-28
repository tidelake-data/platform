"""원천 테이블에 계약 밖의 컬럼을 더하고 지워도 CDC 경로가 멈추지 않는지 끝에서 끝으로 검증한다.

    uv run pytest -m e2e --no-cov e2e/test_cdc_schema_change.py

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다(KUBECONFIG,
COMMERCE_DB_MIGRATOR_* 포함). Iceberg를 Spark로 읽으므로 JAVA_HOME이 JDK 17이나 21을 가리켜야 한다.

컬럼 이름에 시드를 넣어 실행마다 다르게 하고, 실패해도 끝에서 컬럼을 지운다. 계약에 올리는
컬럼은 streaming의 미니 클러스터 테스트가 본다(design 015 "검사 시점").
"""

import time
from typing import TYPE_CHECKING

import pytest

from e2e import cdcops
from e2e.cdc import (
    difference,
    make_changes,
    settled,
    silver_rows,
    source_rows,
    source_table,
    table_columns,
)
from e2e.stack import CDC_DLQ_TOPIC, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.e2e

PRODUCTS = "commerce.public.products"
# 컬럼을 더한 뒤와 지운 뒤에 만드는 변경의 건수(테이블마다).
CHANGES = 100
WAIT_SECONDS = 300
# silver가 맞은 뒤 격리가 하나도 오지 않는지 더 기다리는 시간. 잡의 체크포인트(10초)의 세 배다.
QUIET_SECONDS = 30


def test_columns_outside_the_contract_do_not_stop_the_connector(
    stack: Stack, spark: "SparkSession", seed: int
) -> None:
    """[CDCOPS-R6] 계약 밖의 컬럼을 더하고 지워도 태스크는 실패하지 않고 계약의 필드만 쌓인다."""
    table = source_table(PRODUCTS)
    column = f"e2e_note_{seed}"
    before = cdcops.connector_status(stack.env)
    assert before.running, f"시작할 때 커넥터가 돌고 있지 않다: {before}"
    mark = stack.dlq_mark(CDC_DLQ_TOPIC)
    watch = cdcops.ConnectorWatch(stack.env).start()
    added = False
    try:
        code, output = cdcops.change_column(stack.env, "add", table.name, column)
        assert code == 0, output
        added = True
        with_column = make_changes(stack.env, CHANGES, seed, prefix=f"e2e-schema-{seed}-a")
        assert with_column.exit_code == 0, with_column.output
        code, output = cdcops.change_column(stack.env, "drop", table.name, column)
        assert code == 0, output
        added = False
        without = make_changes(stack.env, CHANGES, seed + 1, prefix=f"e2e-schema-{seed}-b")
        assert without.exit_code == 0, without.output
    finally:
        if added:
            cdcops.change_column(stack.env, "drop", table.name, column)
        samples = watch.stop()

    rows = source_rows(stack.env, table)
    found = settled(
        lambda: difference(rows, silver_rows(spark, table)),
        lambda gap: gap.empty,
        time.monotonic() + WAIT_SECONDS,
    )
    assert found.empty, found.summary()
    after = cdcops.connector_status(stack.env)
    assert samples, "커넥터 상태를 한 번도 읽지 못했다"
    assert [s for s in samples if not s.running] == []
    assert (after.running, after.auto_restarts) == (True, before.auto_restarts)
    assert stack.quarantined_since(mark, 1, QUIET_SECONDS) == []
    assert column not in table_columns(spark, table.bronze)
    assert column not in table_columns(spark, table.silver)
