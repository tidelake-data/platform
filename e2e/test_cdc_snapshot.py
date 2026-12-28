"""커넥터의 초기 스냅숏 앞과 뒤에 걸쳐 변경이 커밋돼도 silver가 원천과 같은지 검증한다.

새 클러스터가 필요해 기본 실행과 `-m e2e`에서 빠진다(표식 `snapshot`). 약 30분이 걸린다.

    # infra 레포에서: 클러스터를 지우고 커넥터를 멈춘 채로 띄운 뒤 접속 정보를 올린다
    ./scripts/down.sh && CDC_CONNECTOR_STATE=stopped ./scripts/up.sh
    set -a; . ./.env.local; set +a
    # 메인 레포에서
    uv run pytest -m snapshot --no-cov e2e/test_cdc_snapshot.py

테스트가 원천 변경을 초당 100건으로 만드는 도중에 infra의 up.sh를 `CDC_CONNECTOR_STATE=running`으로
다시 실행해 커넥터를 돌린다(design 015 "스냅숏 전환과 복구"). 스냅숏 앞에 커밋된 행은 `op`가 `r`,
뒤에 커밋된 변경은 `c`·`u`·`d`로 오므로, 둘 다 bronze에 있어야 걸쳤다는 증거다.
"""

import json
import time
from typing import TYPE_CHECKING

import pytest

from e2e import cdcops
from e2e.cdc import (
    SOURCES,
    Difference,
    Rows,
    SourceTable,
    bronze_ops,
    difference,
    settled,
    silver_rows,
    source_rows,
    source_table,
    start_changes,
)
from e2e.stack import ROOT, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.snapshot

# 테이블마다 20,000건을 셋 합쳐 초당 100건으로 만들면 약 600초다.
# up.sh의 재실행과 스냅숏이 그 안에 끝나야 한다.
CHANGES = 20_000
RATE = 100
# 변경이 쌓인 뒤 커넥터를 돌린다. 이 동안 커밋된 행이 스냅숏에 r로 담긴다.
SWITCH_AFTER_SECONDS = 60
# up.sh는 준비를 기다리는 데 최대 1,500초를 쓴다(UP_TIMEOUT 기본값).
UP_TIMEOUT_SECONDS = 1800
RUNNING_TIMEOUT_SECONDS = 600
POLL_SECONDS = 5
WAIT_SECONDS = 600
RESULTS = ROOT / "e2e" / "results" / "cdc_snapshot.json"


def topic_is_empty(stack: Stack, table: SourceTable) -> bool:
    return all(high == low for low, high in stack.watermarks(table.topic).values())


def wait_connector_running(stack: Stack, deadline: float) -> cdcops.ConnectorStatus:
    status = cdcops.connector_status(stack.env)
    while not status.running and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
        status = cdcops.connector_status(stack.env)
    return status


def test_silver_matches_the_source_across_the_initial_snapshot(
    stack: Stack, spark: "SparkSession", seed: int
) -> None:
    """[CDCOPS-R10] 초기 스냅숏 앞과 뒤에 걸쳐 변경이 커밋돼도 silver 셋이 원천과 같다."""
    tables = [source_table(source) for source in SOURCES]
    before = cdcops.connector_status(stack.env)
    assert before.declared == "stopped", "커넥터를 stopped로 띄운 새 클러스터에서 돌린다"
    assert all(topic_is_empty(stack, table) for table in tables), (
        "CDC 토픽에 이미 레코드가 있다. 스냅숏이 이미 지나간 클러스터다"
    )
    prefix = f"e2e-snapshot-{seed}"

    started = time.monotonic()
    changes = start_changes(stack.env, CHANGES, seed, prefix, rate=RATE)
    time.sleep(SWITCH_AFTER_SECONDS)
    assert changes.running, "커넥터를 돌리기 전에 변경이 끝났다"
    up = cdcops.start_connector_state(stack.env, "running")
    up_output, _ = up.communicate(timeout=UP_TIMEOUT_SECONDS)
    assert up.returncode == 0, up_output[-4000:]
    status = wait_connector_running(stack, time.monotonic() + RUNNING_TIMEOUT_SECONDS)
    switched = time.monotonic() - started
    assert status.running, f"커넥터가 돌지 않는다: {status}"
    assert changes.running, "커넥터가 돈 뒤에 커밋된 변경이 없다(변경이 먼저 끝났다)"
    applied = changes.finish()
    committed = time.monotonic()
    assert applied.exit_code == 0, applied.output

    record: dict[str, object] = {"changes": CHANGES, "rate": RATE, "switched_at": round(switched)}
    for table in tables:
        rows = source_rows(stack.env, table)

        def silver_gap(table: SourceTable = table, rows: Rows = rows) -> Difference:
            return difference(rows, silver_rows(spark, table))

        found = settled(silver_gap, lambda gap: gap.empty, committed + WAIT_SECONDS)
        ops = bronze_ops(spark, table, prefix)
        assert found.empty, f"{table.name}: {found.summary()}"
        assert {"r", "c", "u", "d"} <= ops, f"{table.name}의 이번 실행 op: {sorted(ops)}"
        record[table.name] = {"ops": sorted(ops), "rows": len(rows)}
    RESULTS.parent.mkdir(exist_ok=True)
    RESULTS.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
