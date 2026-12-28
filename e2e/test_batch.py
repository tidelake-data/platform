"""batch 잡의 재처리·병합·컴팩션을 실제 클러스터에서 스트리밍 결과와 대조한다.

    uv run pytest -m "e2e and batch" --no-cov e2e/test_batch.py

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다(CATALOG_BATCH_*,
S3_BATCH_*, KUBECONFIG, GRAFANA_URL 포함). batch 잡과 e2e의 Spark가 JDK 21을 쓰므로 JAVA_HOME이
JDK 21을 가리켜야 하고, `repos/batch`에서 `uv sync`를 먼저 해 둔다.
교체(replace)는 스트리밍 잡이 쓰는 테이블을 덮어쓰므로 평소의 `-m e2e`에서는 `and not batch`로 뺀다.
컴팩션과 만료를 쓰는 도중에 돌리는 검증(BATCH-R14, R15)은 test_batch_maintenance.py에 있다.
걸린 시간과 파일 수는 e2e/results/batch.json에 남긴다.
"""

import datetime as dt
import json
import time
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from e2e.batch import (
    contract_rows,
    day_range,
    days_arguments,
    delete_problems,
    live_entries,
    millis,
    run_job,
)
from e2e.cdc import (
    SOURCES,
    Difference,
    Rows,
    SourceTable,
    difference,
    make_changes,
    settled,
    silver_rows,
    source_rows,
    source_table,
)
from e2e.gold import (
    WAIT_SECONDS,
    GoldTable,
    gold_tables,
    iceberg_rows,
    settled_iceberg,
    wait_for_rows,
    wanted_rows,
)
from e2e.stack import ROOT, SILVER, Faults, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = [pytest.mark.e2e, pytest.mark.batch]

COUNT = 10_000
CDC_CHANGES = 1_000
# rebuild_gold가 다시 만드는 구간 테이블 둘. 세션 테이블은 재처리 범위 밖이다(spec 016).
REBUILT_GOLD = ("gold.behavior_counts_1m", "gold.product_activity_1m")
RESULTS = ROOT / "e2e" / "results" / "batch.json"


def record(name: str, values: dict[str, Any]) -> None:
    RESULTS.parent.mkdir(exist_ok=True)
    known = json.loads(RESULTS.read_text(encoding="utf-8")) if RESULTS.exists() else {}
    known[name] = values
    RESULTS.write_text(json.dumps(known, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def all_faults(expect_file: Path) -> Faults:
    return Faults(
        expect_file, duplicate=0.05, out_of_order=0.1, violation=0.02,
        undecodable=0.001, skew=0.5, late=0.05,
    )  # fmt: skip


def send_and_wait(stack: Stack, spark: "SparkSession", seed: int, tmp_path: Path) -> None:
    """결함을 섞은 이벤트를 보내고 silver와 gold에 다 반영될 때까지 기다린다."""
    expect_file = tmp_path / "expected.json"
    tables = gold_tables()
    before = settled_iceberg(stack.env, spark, tables)
    result = stack.loadgen(COUNT, seed, faults=all_faults(expect_file))
    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert result.exit_code == 0, result.output
    wanted = set(expected["silver_event_ids"])
    found, _ = stack.wait_for(SILVER, wanted, WAIT_SECONDS)
    assert wanted <= set(found), f"silver에 빠진 이벤트 {len(wanted - set(found))}건"
    gold_wanted = wanted_rows(tables, before, expected["gold"])
    gold_found = wait_for_rows(stack.env, spark, tables, gold_wanted)
    for table in tables:
        rows = gold_wanted[table.name]
        assert gold_found[table.name] == (rows, rows), f"gold에 덜 반영됐다 {table.name}"


def gold_in_days(
    spark: "SparkSession", table: GoldTable, start: dt.date, end: dt.date
) -> Counter[tuple[Any, ...]]:
    first, last = millis(start), millis(end)
    return Counter(
        tuple(sorted(row.items()))
        for row in iceberg_rows(spark, table)
        if first <= int(row["window_start"] or 0) < last
    )


def behavior_rows(
    spark: "SparkSession", start: dt.date, end: dt.date
) -> dict[str, Counter[tuple[Any, ...]]]:
    """[BATCH-R8] e2e 계정으로 읽은 silver와 gold 구간 테이블 둘의 날짜 구간 행."""
    gold = {table.name: table for table in gold_tables()}
    found = {SILVER: contract_rows(spark, SILVER, "occurred_at", start, end)}
    return found | {name: gold_in_days(spark, gold[name], start, end) for name in REBUILT_GOLD}


def test_reprocessed_behavior_tables_equal_the_streaming_results(
    stack: Stack, spark: "SparkSession", seed: int, tmp_path: Path
) -> None:
    """[BATCH-R8] 스트리밍의 silver와 gold 구간 테이블 둘이 같은 구간을 교체 재처리한 뒤와 같다."""
    send_and_wait(stack, spark, seed, tmp_path)
    start, end = day_range(dt.datetime.now(dt.UTC))
    before = behavior_rows(spark, start, end)
    assert before[SILVER], "구간 안에 silver 행이 없다"

    runs = {}
    for mode in ("verify", "replace"):
        for job in ("rebuild_silver", "rebuild_gold"):
            run = run_job(stack.env, job, days_arguments(start, end, mode))
            assert run.exit_code == 0, run.output[-4000:]
            runs[f"{job}_{mode}"] = run
    for job in ("rebuild_silver", "rebuild_gold"):
        differing = runs[f"{job}_verify"].values("differing")
        assert differing, runs[f"{job}_verify"].output[-2000:]
        assert set(differing.values()) == {"0"}, differing

    after = behavior_rows(spark, start, end)
    for name, rows in before.items():
        assert after[name] == rows, name
    record("reprocess", {name: round(run.seconds, 1) for name, run in runs.items()})


def merge_and_compare(stack: Stack, spark: "SparkSession", table: SourceTable) -> dict[str, float]:
    """스트리밍 silver가 원천과 같아진 뒤 merge_cdc로 대조하고 교체한다. 걸린 시간을 돌려준다."""
    rows = source_rows(stack.env, table)

    def silver_gap(table: SourceTable = table, rows: Rows = rows) -> Difference:
        return difference(rows, silver_rows(spark, table))

    gap = settled(silver_gap, lambda found: found.empty, time.monotonic() + WAIT_SECONDS)
    assert gap.empty, f"스트리밍 silver가 원천과 다르다 {table.name}: {gap.summary()}"
    verify = run_job(stack.env, "merge_cdc", ["--table", table.name, "--mode", "verify"])
    assert verify.exit_code == 0, verify.output[-4000:]
    assert set(verify.values("differing").values()) == {"0"}, verify.output[-2000:]
    replace = run_job(stack.env, "merge_cdc", ["--table", table.name, "--mode", "replace"])
    assert replace.exit_code == 0, replace.output[-4000:]
    after = difference(source_rows(stack.env, table), silver_rows(spark, table))
    assert after.empty, f"교체 뒤 {table.name}: {after.summary()}"
    return {"verify": round(verify.seconds, 1), "replace": round(replace.seconds, 1)}


def test_merged_cdc_tables_equal_the_streaming_silver(
    stack: Stack, spark: "SparkSession", seed: int
) -> None:
    """[BATCH-R9] 스트리밍이 만든 silver 셋이 merge_cdc를 교체 모드로 실행한 뒤의 행과 같다."""
    result = make_changes(stack.env, CDC_CHANGES, seed, prefix=f"e2e-batch-{seed}")
    assert result.exit_code == 0, result.output

    seconds = {}
    for source in SOURCES:
        table = source_table(source)
        seconds[table.name] = merge_and_compare(stack, spark, table)
    record("merge_cdc", seconds)


def test_compacted_tables_apply_no_delete_files(stack: Stack, spark: "SparkSession") -> None:
    """[BATCH-R12] 반영이 끝난 뒤 컴팩션한 gold 셋과 CDC silver 셋에는 적용될 삭제 파일이 없다."""
    gold = gold_tables()
    settled_iceberg(stack.env, spark, gold)
    targets = [table.name for table in gold]
    targets += [f"silver.{source_table(source).name}" for source in SOURCES]

    counts = {}
    for name in targets:
        run = run_job(stack.env, "compact_table", ["--table", name])
        assert run.exit_code == 0, run.output[-4000:]
        problems = delete_problems(live_entries(spark, name))
        assert not problems, f"{name}: {problems}"
        counts[name] = {**run.results[0], "seconds": round(run.seconds, 1)}
    record("compaction", counts)
