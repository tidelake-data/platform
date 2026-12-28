"""CDC 토픽에 결함 레코드를 섞어도 잡 cdc-tables가 멈추지 않고 격리하는지 끝에서 끝으로 검증한다.

    uv run pytest -m e2e --no-cov e2e/test_cdc_faults.py

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다(KUBECONFIG,
GRAFANA_URL, CDC_FAULT_KAFKA_* 포함). Iceberg를 Spark로 읽으므로 JAVA_HOME이 JDK 17이나 21을
가리켜야 한다.

원천 변경 500건 → 결함 20건 → 원천 변경 500건 순서로 넣는다. 결함이 정상 변경 사이에 끼어 있어야
잡이 결함을 지나 뒤의 정상 레코드까지 반영하는지 본다. 결함 레코드의 키(`fault-<시드>-<번호>`)는
원천의 행과 겹치지 않는다.
"""

import collections
import json
import time
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pytest

from e2e import cdcops, chaos, metrics
from e2e.cdc import (
    SOURCES,
    Difference,
    Rows,
    SourceTable,
    bronze_positions,
    difference,
    make_changes,
    position_gap,
    positions_between,
    quarantined_positions,
    rows_with_key_prefix,
    settled,
    silver_rows,
    source_rows,
    source_table,
)
from e2e.stack import CDC_DLQ_TOPIC, Quarantined, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.e2e

JOB = "cdc-tables"
# 테이블마다 정상 변경 1,000건(두 번에 나눠)과 결함 20건(CDCOPS-R5의 수용 기준).
HALF = 500
FAULTS = 20
WAIT_SECONDS = 300
RUNNING_TIMEOUT_SECONDS = 240
DLQ_READ_SECONDS = 120


@dataclass(frozen=True, slots=True)
class Faulted:
    """결함을 섞은 실행 한 번의 결과. 세 테스트가 나눠 본다."""

    seed: int
    expected: dict[str, Any]
    quarantined: list[Quarantined]
    restarts_before: float | None
    restarts_after: float | None
    pods_before: set[str]
    pods_after: set[str]


def job_pods(stack: Stack) -> set[str]:
    return chaos.ready_pods(stack.env, JOB, "jobmanager") | chaos.ready_pods(
        stack.env, JOB, "taskmanager"
    )


@pytest.fixture(scope="module")
def faulted(stack: Stack, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Faulted]:
    chaos.wait_running(stack.env, JOB, RUNNING_TIMEOUT_SECONDS)
    seed = time.time_ns() % 2**31
    expect_file = tmp_path_factory.mktemp("cdc-faults") / "expected.json"
    mark = stack.dlq_mark(CDC_DLQ_TOPIC)
    restarts_before = metrics.by_job(stack.env, metrics.RESTARTS).get(JOB)
    pods_before = job_pods(stack)

    first = make_changes(stack.env, HALF, seed, prefix=f"e2e-faults-{seed}-a")
    injected = cdcops.inject_faults(stack.env, FAULTS, seed, expect_file)
    second = make_changes(stack.env, HALF, seed + 1, prefix=f"e2e-faults-{seed}-b")

    assert first.exit_code == 0, first.output
    assert injected.exit_code == 0, injected.output
    assert (injected.acked, injected.failed) == (FAULTS, 0), injected.output
    assert second.exit_code == 0, second.output
    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    total = sum(cdcops.expected_reasons(expected).values())
    quarantined = stack.quarantined_since(mark, total, WAIT_SECONDS)
    yield Faulted(
        seed=seed,
        expected=expected,
        quarantined=quarantined,
        restarts_before=restarts_before,
        restarts_after=metrics.by_job(stack.env, metrics.RESTARTS).get(JOB),
        pods_before=pods_before,
        pods_after=job_pods(stack),
    )


def test_cdc_tables_quarantines_faults_by_reason_without_restarting(
    stack: Stack, spark: "SparkSession", faulted: Faulted
) -> None:
    """[CDCOPS-R5] 결함을 넣어도 cdc-tables는 재시작하지 않고 사유별 격리 건수가 기대와 같다."""
    assert faulted.restarts_before is not None, "cdc-tables의 재시작 지표가 없다"
    assert faulted.restarts_after == faulted.restarts_before
    assert faulted.pods_after == faulted.pods_before
    reasons = collections.Counter(item.reason for item in faulted.quarantined)
    assert dict(reasons) == cdcops.expected_reasons(faulted.expected)
    assert {item.job for item in faulted.quarantined} == {JOB}
    topics = {source_table(source).topic for source in SOURCES}
    assert {item.source[0] for item in faulted.quarantined} <= topics

    for source in SOURCES:
        table = source_table(source)
        rows = source_rows(stack.env, table)

        def silver_gap(table: SourceTable = table, rows: Rows = rows) -> Difference:
            return difference(rows, silver_rows(spark, table))

        found = settled(silver_gap, lambda gap: gap.empty, time.monotonic() + WAIT_SECONDS)
        assert found.empty, f"{table.name}: {found.summary()}"


@pytest.mark.parametrize("source", SOURCES)
def test_faulty_records_stay_out_of_bronze_and_silver(
    spark: "SparkSession", faulted: Faulted, source: str
) -> None:
    """[BRONZE-R10] 격리한 결함 레코드(키 `fault-<시드>-`)는 bronze에도 silver에도 행이 없다."""
    table = source_table(source)
    prefix = f"fault-{faulted.seed}-"

    assert rows_with_key_prefix(spark, table.bronze, table.key, prefix) == 0
    assert rows_with_key_prefix(spark, table.silver, table.key, prefix) == 0


@pytest.mark.parametrize("source", SOURCES)
def test_bronze_and_quarantine_split_every_record_of_the_faulted_topic(
    stack: Stack, spark: "SparkSession", faulted: Faulted, source: str
) -> None:
    """[BRONZE-R12] 결함을 넣은 토픽의 레코드 자리는 bronze의 행과 격리로 겹침 없이 나뉜다."""
    table = source_table(source)
    topic = positions_between(stack.watermarks(table.topic))
    quarantined = quarantined_positions(
        (item.source for item in stack.quarantined_all(CDC_DLQ_TOPIC, DLQ_READ_SECONDS)),
        table.topic,
    )

    gap = settled(
        lambda: position_gap(topic, bronze_positions(spark, table), quarantined),
        lambda found: not found,
        time.monotonic() + WAIT_SECONDS,
    )

    # 이번 실행의 결함 가운데 이 토픽의 몫이 격리 자리에 들어 있어야 판정에 뜻이 있다.
    ours = quarantined_positions((item.source for item in faulted.quarantined), table.topic)
    assert ours, f"{table.topic}에 이번 실행의 격리가 없다"
    assert ours <= quarantined
    assert not gap, f"{table.name}: {gap}"
