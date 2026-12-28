"""변경을 만드는 도중에 cdc-tables와 커넥터의 Pod를 지워도 silver가 원천과 같은지 검증한다.

    uv run pytest -m "e2e and recovery" --no-cov e2e/test_cdc_recovery.py

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다(KUBECONFIG 포함).
cdc-tables의 TaskManager, JobManager, 커넥터가 도는 Connect의 Pod를 차례로 지운다(CDCOPS-R11).
커넥터는 커밋된 오프셋부터 다시 보내고(중복), 잡은 source_lsn으로 거른다(design 015).
다시 뜨는 데 걸린 시간은 e2e/results/recovery.json에 `cdc-tables`, `cdc-connect`로 남긴다.
"""

import json
import time
from typing import TYPE_CHECKING

import pytest

from e2e import cdcops, chaos
from e2e.cdc import (
    SOURCES,
    Difference,
    Rows,
    SourceTable,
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

pytestmark = [pytest.mark.e2e, pytest.mark.recovery]

JOB = "cdc-tables"
# 테이블마다 15,000건을 셋 합쳐 초당 100건으로 만들면 약 450초다. 그 사이에 Pod 셋을 지운다.
CHANGES = 15_000
RATE = 100
# 체크포인트(10초)가 몇 번 지난 뒤에 처음 지우고, 다시 뜬 뒤에도 한 번은 지나게 둔다.
FIRST_KILL_AFTER_SECONDS = 30
SETTLE_SECONDS = 15
REPLACE_TIMEOUT_SECONDS = 300
RUNNING_TIMEOUT_SECONDS = 300
POLL_SECONDS = 5
WAIT_SECONDS = 600
RESULTS = ROOT / "e2e" / "results" / "recovery.json"


def record(name: str, values: dict[str, float | int]) -> None:
    RESULTS.parent.mkdir(exist_ok=True)
    known = json.loads(RESULTS.read_text(encoding="utf-8")) if RESULTS.exists() else {}
    known[name] = values
    RESULTS.write_text(json.dumps(known, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def kill_and_wait(stack: Stack, namespace: str, labels: str) -> float:
    """준비된 Pod를 지우고 새 Pod가 준비될 때까지 기다린 시간(초)."""
    old = chaos.ready_pods_in(stack.env, namespace, labels)
    assert old, f"{namespace}/{labels}의 Pod가 준비돼 있지 않다"
    chaos.kill_pods(stack.env, namespace, labels)
    return chaos.wait_pods_replaced(stack.env, namespace, labels, old, REPLACE_TIMEOUT_SECONDS)


def test_silver_matches_the_source_when_cdc_pods_are_killed(
    stack: Stack, spark: "SparkSession", seed: int
) -> None:
    """[CDCOPS-R11] 변경 도중에 cdc-tables와 커넥터의 Pod가 죽어도 silver 셋이 원천과 같다."""
    chaos.wait_running(stack.env, JOB, RUNNING_TIMEOUT_SECONDS)
    assert cdcops.connector_status(stack.env).running, "시작할 때 커넥터가 돌고 있지 않다"
    victims = (
        ("taskmanager", chaos.NAMESPACE, chaos.selector(JOB, "taskmanager")),
        ("jobmanager", chaos.NAMESPACE, chaos.selector(JOB, "jobmanager")),
        ("connect", chaos.CONNECT_NAMESPACE, chaos.CONNECT_SELECTOR),
    )
    changes = start_changes(stack.env, CHANGES, seed, f"e2e-cdc-recovery-{seed}", rate=RATE)
    time.sleep(FIRST_KILL_AFTER_SECONDS)
    seconds: dict[str, float] = {}
    for name, namespace, labels in victims:
        assert changes.running, f"{name}를 지우기 전에 변경이 끝났다"
        seconds[name] = kill_and_wait(stack, namespace, labels)
        time.sleep(SETTLE_SECONDS)
    applied = changes.finish()
    committed = time.monotonic()
    assert applied.exit_code == 0, applied.output
    chaos.wait_running(stack.env, JOB, RUNNING_TIMEOUT_SECONDS)
    deadline = time.monotonic() + RUNNING_TIMEOUT_SECONDS
    while not cdcops.connector_status(stack.env).running and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)

    for source in SOURCES:
        table = source_table(source)
        rows = source_rows(stack.env, table)

        def silver_gap(table: SourceTable = table, rows: Rows = rows) -> Difference:
            return difference(rows, silver_rows(spark, table))

        found = settled(silver_gap, lambda gap: gap.empty, committed + WAIT_SECONDS)
        assert found.empty, f"{table.name}: {found.summary()}"
    record(JOB, {
        "taskmanager_seconds": round(seconds["taskmanager"], 1),
        "jobmanager_seconds": round(seconds["jobmanager"], 1),
        "changes": CHANGES,
        "rate": RATE,
    })  # fmt: skip
    record("cdc-connect", {"pod_seconds": round(seconds["connect"], 1), "rate": RATE})
