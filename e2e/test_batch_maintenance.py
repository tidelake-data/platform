"""스트리밍 잡 넷이 쓰는 도중에 maintain_tables DAG로 모든 테이블을 컴팩션하고 스냅숏을 만료한다.

    uv run pytest -m "e2e and batch" --no-cov e2e/test_batch_maintenance.py

준비는 test_batch.py와 같다(CATALOG_BATCH_*, S3_BATCH_*, KUBECONFIG, GRAFANA_URL, JAVA_HOME=JDK 21,
`repos/batch`의 `uv sync`). Airflow는 `airflow dags test`로만 돌고 메타데이터는 임시 폴더에 둔다.

DAG에 내일 날짜를 넘긴다. 시간표가 하루짜리 데이터 구간이라 `dags test maintain_tables D`는
[D-1, D)를 처리하고, 컴팩션은 D 앞의 파티션을 고르므로 오늘 파티션까지 합친다(design 016).
대조는 BRONZE-R7, SILVER-R10, GOLD-R14, CDC-R10과 같은 방식이다.
"""

import collections
import datetime as dt
import json
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from e2e import chaos, metrics
from e2e.batch import airflow, run_state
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
from e2e.gold import Rows as GoldRows
from e2e.gold import gold_tables, settled_iceberg, wait_for_rows, wanted_rows
from e2e.stack import BRONZE, ROOT, SILVER, DlqMark, Faults, LoadgenResult, Quarantined, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = [pytest.mark.e2e, pytest.mark.batch]

JOBS = ("bronze-behavior", "silver-behavior", "gold-behavior", "cdc-tables")
DAG = "maintain_tables"
# 이벤트는 복구 검증과 같이 초당 250건으로 120초 동안 보낸다(BATCH-R14의 수용 기준).
COUNT = 30_000
RATE = 250
# 원천 변경은 DAG가 도는 동안(테이블 열하나, 약 15분으로 추정) 이어지게 느리게 만든다.
CDC_CHANGES = 3_000
CDC_RATE = 10
# 보내기 시작한 뒤 DAG를 시작한다. 체크포인트(10초)가 한 번은 지나 커밋이 쌓여 있게 한다.
DAG_AFTER_SECONDS = 20
RUNNING_TIMEOUT_SECONDS = 240
WAIT_SECONDS = 600
RESULTS = ROOT / "e2e" / "results" / "batch.json"


@dataclass(frozen=True, slots=True)
class Before:
    """보내기 전의 상태. 앞선 실행이 남긴 값과 이번 실행의 몫을 가른다."""

    gold: dict[str, GoldRows]
    bronze: collections.Counter[str]
    silver: collections.Counter[str]
    dlq: DlqMark
    restarts: dict[str, float]


@dataclass(frozen=True, slots=True)
class Maintained:
    """보내는 도중에 유지 DAG를 돌린 실행 한 번의 결과. 두 테스트가 나눠 본다."""

    expected: dict[str, Any]
    dag_state: str | None
    dag_output: str
    bronze_new: collections.Counter[str]
    silver_new: collections.Counter[str]
    quarantined: list[Quarantined]
    gold_wanted: dict[str, GoldRows]
    gold_found: dict[str, tuple[GoldRows, GoldRows]]
    restarts_before: dict[str, float]
    restarts_after: dict[str, float]


def record(name: str, values: dict[str, Any]) -> None:
    RESULTS.parent.mkdir(exist_ok=True)
    known = json.loads(RESULTS.read_text(encoding="utf-8")) if RESULTS.exists() else {}
    known[name] = values
    RESULTS.write_text(json.dumps(known, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def capture(stack: Stack, spark: "SparkSession") -> Before:
    for job in JOBS:
        chaos.wait_running(stack.env, job, RUNNING_TIMEOUT_SECONDS)
    return Before(
        gold=settled_iceberg(stack.env, spark, gold_tables()),
        bronze=collections.Counter(stack.event_ids(BRONZE)),
        silver=collections.Counter(stack.event_ids(SILVER)),
        dlq=stack.dlq_mark(),
        restarts=metrics.by_job(stack.env, metrics.RESTARTS),
    )


def run_dag(stack: Stack, home: Path, day: dt.date) -> tuple[str | None, str]:
    """유지 DAG를 그 날짜로 한 번 돌리고, 메타데이터에 남은 실행 상태와 출력을 돌려준다."""
    migrated = airflow(stack.env, home, "db", "migrate")
    assert migrated.returncode == 0, migrated.stdout[-2000:] + migrated.stderr[-2000:]
    tested = airflow(stack.env, home, "dags", "test", DAG, day.isoformat())
    output = tested.stdout + tested.stderr
    assert tested.returncode == 0, output[-4000:]
    listed = airflow(stack.env, home, "dags", "list-runs", DAG, "--output", "json")
    assert listed.returncode == 0, listed.stderr[-2000:]
    return run_state(listed.stdout, day), output


def maintain_while_sending(
    stack: Stack, folder: Path, faults: Faults
) -> tuple[LoadgenResult, str | None, str]:
    """이벤트와 원천 변경을 보내는 도중에 유지 DAG를 끝까지 돌린다."""
    seed = time.time_ns() % 2**31
    events = stack.start_loadgen(COUNT, seed, faults=faults, rate=RATE)
    changes = start_changes(stack.env, CDC_CHANGES, seed, f"e2e-maintain-{seed}", rate=CDC_RATE)
    time.sleep(DAG_AFTER_SECONDS)
    assert events.sending, "DAG를 시작하기 전에 보내기가 끝났다"
    tomorrow = dt.datetime.now(dt.UTC).date() + dt.timedelta(days=1)
    started = time.monotonic()
    dag_state, dag_output = run_dag(stack, folder / "airflow", tomorrow)
    record("maintenance", {"dag_seconds": round(time.monotonic() - started, 1), "rate": RATE})
    sent, applied = events.finish(), changes.finish()
    assert applied.exit_code == 0, applied.output
    return sent, dag_state, dag_output


@pytest.fixture(scope="module")
def maintained(
    stack: Stack, spark: "SparkSession", tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Maintained]:
    folder = tmp_path_factory.mktemp("maintenance")
    before = capture(stack, spark)
    expect_file = folder / "expected.json"
    faults = Faults(
        expect_file, duplicate=0.05, out_of_order=0.1, violation=0.02,
        undecodable=0.001, skew=0.5, late=0.05,
    )  # fmt: skip
    sent, dag_state, dag_output = maintain_while_sending(stack, folder, faults)

    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert sent.exit_code == 0, sent.output
    assert (sent.acked, sent.failed) == (expected["sent"], 0)
    silver_after, _ = stack.wait_for(SILVER, set(expected["silver_event_ids"]), WAIT_SECONDS)
    tables = gold_tables()
    gold_wanted = wanted_rows(tables, before.gold, expected["gold"])
    total = sum(expected["quarantined"].values())
    yield Maintained(
        expected=expected,
        dag_state=dag_state,
        dag_output=dag_output,
        bronze_new=collections.Counter(stack.event_ids(BRONZE)) - before.bronze,
        silver_new=collections.Counter(silver_after) - before.silver,
        quarantined=stack.quarantined_since(before.dlq, total, WAIT_SECONDS),
        gold_wanted=gold_wanted,
        gold_found=wait_for_rows(stack.env, spark, tables, gold_wanted),
        restarts_before=before.restarts,
        restarts_after=metrics.by_job(stack.env, metrics.RESTARTS),
    )


def test_results_match_the_expected_after_maintenance_during_writes(
    stack: Stack, spark: "SparkSession", maintained: Maintained
) -> None:
    """[BATCH-R14] 쓰는 도중에 모든 테이블을 컴팩션·만료해도 모든 층의 결과가 기대와 같다."""
    assert maintained.dag_state == "success", maintained.dag_output[-4000:]
    # BRONZE-R7과 같이: 풀 수 없는 메시지만 빼고 보낸 이벤트가 한 번씩 쌓였다.
    expected = maintained.expected
    undecodable = expected["quarantined"].get("UNDECODABLE", 0)
    assert sum(maintained.bronze_new.values()) == expected["sent"] - undecodable
    # SILVER-R10과 같이: silver의 새 이벤트와 사유별 격리 건수가 기대와 같다.
    assert set(maintained.silver_new) == set(expected["silver_event_ids"])
    assert [e for e, count in maintained.silver_new.items() if count > 1] == []
    reasons = collections.Counter(item.reason for item in maintained.quarantined)
    assert dict(reasons) == expected["quarantined"]
    # GOLD-R14와 같이: 두 저장소의 gold가 기대와 같다(ClickHouse 포함).
    for name, wanted in maintained.gold_wanted.items():
        iceberg, clickhouse = maintained.gold_found[name]
        assert iceberg == wanted, f"Iceberg {name}"
        assert clickhouse == wanted, f"ClickHouse {name}"
    # CDC-R10과 같이: silver 셋이 원천 테이블과 같다.
    for source in SOURCES:
        table = source_table(source)
        rows = source_rows(stack.env, table)

        def silver_gap(table: SourceTable = table, rows: Rows = rows) -> Difference:
            return difference(rows, silver_rows(spark, table))

        found = settled(silver_gap, lambda gap: gap.empty, time.monotonic() + WAIT_SECONDS)
        assert found.empty, f"{table.name}: {found.summary()}"


def test_streaming_jobs_do_not_restart_during_maintenance(maintained: Maintained) -> None:
    """[BATCH-R15] 유지 DAG가 도는 동안 스트리밍 잡 넷의 재시작 횟수가 늘지 않는다."""
    for job in JOBS:
        assert job in maintained.restarts_before, f"{job}의 재시작 지표가 없다"
        assert maintained.restarts_after.get(job) == maintained.restarts_before[job], job
