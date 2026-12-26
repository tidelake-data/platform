"""원천 DB의 상품, 회원, 주문 변경이 bronze와 silver까지 가는 길을 끝에서 끝으로 검증한다.

    uv run pytest -m e2e --no-cov e2e/test_cdc_pipeline.py

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다.
Iceberg를 Spark로 읽으므로 JAVA_HOME이 JDK 17이나 21을 가리켜야 한다.

원천 테이블에는 DB를 만들 때 넣은 100건씩과 앞선 실행의 행이 남아 있다. 테이블 전체를
비교하므로 커넥터가 뜨기 전에 있던 행(초기 스냅숏)도 같이 검증된다. 일치까지 걸린 시간은
e2e/results/cdc.json에 남긴다.
"""

import json
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

import pytest

from e2e.cdc import (
    ROOT,
    SOURCES,
    Difference,
    Rows,
    SourceTable,
    bronze_positions,
    difference,
    latest_bronze_rows,
    make_changes,
    position_gap,
    positions_between,
    silver_rows,
    source_rows,
    source_table,
)
from e2e.stack import Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.e2e

# 테이블마다 만드는 변경의 건수다.
COUNT = 10_000
# 커넥터의 전송, 잡의 체크포인트(10초), Iceberg 커밋이 차례로 지나야 한다.
WAIT_SECONDS = 300
POLL_SECONDS = 5
SEEDED = 100
RESULTS = ROOT / "e2e" / "results" / "cdc.json"


def settled[T](read: Callable[[], T], done: Callable[[T], bool], deadline: float) -> T:
    """조건이 맞거나 기한이 지날 때까지 다시 읽은 마지막 값. 판정은 호출한 쪽이 한다."""
    found = read()
    while not done(found) and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
        found = read()
    return found


def test_silver_tables_match_the_source_tables(
    stack: Stack, spark: "SparkSession", seed: int
) -> None:
    """[CDC-R10] 테이블마다 삽입·수정·삭제 N건을 만든 뒤 silver의 행 집합이 원천 테이블과 같다."""
    tables = [source_table(source) for source in SOURCES]

    result = make_changes(stack.env, COUNT, seed, prefix=f"e2e-{seed}")
    committed = time.monotonic()

    assert result.exit_code == 0, result.output
    record = {}
    for table in tables:
        counts = result.of(table.name)
        assert counts.total == COUNT, result.output
        # 삭제와 수정이 없으면 추가만 되는 경로와 다른 점을 검증하지 못한다.
        assert counts.updated > 0, result.output
        assert counts.deleted > 0, result.output

        source = source_rows(stack.env, table)

        def silver_gap(table: SourceTable = table, source: Rows = source) -> Difference:
            return difference(source, silver_rows(spark, table))

        found = settled(silver_gap, lambda gap: gap.empty, committed + WAIT_SECONDS)
        seconds = time.monotonic() - committed

        assert found.empty, f"{table.name}: {found.summary()}"
        # [CDC-R5] 커넥터가 뜨기 전에 있던 행도 원천에 있고, 위 비교로 silver에도 있다.
        assert sum(key.startswith("seed-") for key in source) == SEEDED, table.name
        record[table.name] = {
            "changes": COUNT,
            "inserted": counts.inserted,
            "updated": counts.updated,
            "deleted": counts.deleted,
            "rows": len(source),
            "seconds_to_match": round(seconds, 1),
        }
    RESULTS.parent.mkdir(exist_ok=True)
    RESULTS.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")


@pytest.mark.parametrize("source", SOURCES)
def test_bronze_holds_every_record_of_the_topic(
    stack: Stack, spark: "SparkSession", source: str
) -> None:
    """[BRONZE-R12] 토픽에 들어온 레코드와 bronze의 행은 건수와 (파티션, 오프셋)의 집합이 같다."""
    table = source_table(source)
    topic = positions_between(stack.watermarks(table.topic))

    gap = settled(
        lambda: position_gap(topic, bronze_positions(spark, table)),
        lambda found: not found,
        time.monotonic() + WAIT_SECONDS,
    )

    # 토픽이 비어 있으면 같다는 판정에 뜻이 없다. 초기 스냅숏만으로도 100건이 있다.
    assert len(topic) >= SEEDED, table.topic
    assert not gap, f"{table.name}: {gap}"


@pytest.mark.parametrize("source", SOURCES)
def test_bronze_alone_rebuilds_the_source_table(
    stack: Stack, spark: "SparkSession", source: str
) -> None:
    """[BRONZE-R13] bronze를 키마다 가장 뒤의 변경으로 줄이고 삭제를 빼면 원천 테이블과 같다."""
    table = source_table(source)
    rows = source_rows(stack.env, table)

    found: Difference = settled(
        lambda: difference(rows, latest_bronze_rows(spark, table)),
        lambda gap: gap.empty,
        time.monotonic() + WAIT_SECONDS,
    )

    assert rows, table.name
    assert found.empty, f"{table.name}: {found.summary()}"
