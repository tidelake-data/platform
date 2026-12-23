"""결함, 늦은 이벤트, 상품 쏠림을 섞어 보낸 이벤트의 gold 값을 끝에서 끝으로 검증한다.

    uv run pytest -m e2e --no-cov e2e

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다.
Iceberg gold를 Spark로 읽으므로 JAVA_HOME이 JDK 17이나 21을 가리켜야 한다.

gold 테이블에는 앞선 실행의 값이 남아 있다. 그래서 보내기 전의 값에 이번 실행의 기대 값을
합친 것과 비교한다. 세션 번호에는 시드가 들어가 실행마다 겹치지 않는다.
"""

import json
import time
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from e2e.gold import (
    POLL_SECONDS,
    WAIT_SECONDS,
    Rows,
    gold_tables,
    read_both,
    settled_iceberg,
    wait_for_rows,
    wanted_rows,
)
from e2e.stack import Faults, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.e2e

COUNT = 10_000


def test_gold_values_match_the_expected_result_in_both_stores(
    stack: Stack, spark: "SparkSession", seed: int, tmp_path: Path
) -> None:
    """[GOLD-R12] 결함, 늦은 이벤트, 쏠림을 섞은 N건의 gold 값이 두 저장소에서 기대 결과와 같다."""
    expect_file = tmp_path / "expected.json"
    faults = Faults(
        expect_file,
        duplicate=0.05,
        out_of_order=0.1,
        violation=0.02,
        undecodable=0.001,
        skew=0.5,
        late=0.05,
    )
    tables = gold_tables()
    # Iceberg가 기준이다. 보내기 전의 값에 이번 실행의 몫을 합친 것이 있어야 할 값이다.
    before = settled_iceberg(stack.env, spark, tables)

    result = stack.loadgen(COUNT, seed, faults=faults)

    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (expected["sent"], 0)
    wanted = wanted_rows(tables, before, expected["gold"])
    found = wait_for_rows(stack.env, spark, tables, wanted)
    for table in tables:
        iceberg, clickhouse = found[table.name]
        assert iceberg == wanted[table.name], f"Iceberg {table.name}"
        assert clickhouse == wanted[table.name], f"ClickHouse {table.name}"


def test_clickhouse_holds_the_same_rows_as_iceberg_gold(
    stack: Stack, spark: "SparkSession"
) -> None:
    """[GOLD-R11] ClickHouse의 키별 최신 값이 Iceberg gold의 같은 테이블과 같다(테이블 전체)."""
    tables = gold_tables()
    deadline = time.monotonic() + WAIT_SECONDS
    found: dict[str, tuple[Rows, Rows]] = {}
    while True:
        found = {table.name: read_both(stack.env, spark, table) for table in tables}
        settled = all(iceberg and iceberg == clickhouse for iceberg, clickhouse in found.values())
        if settled or time.monotonic() >= deadline:
            break
        time.sleep(POLL_SECONDS)

    for table in tables:
        iceberg, clickhouse = found[table.name]
        assert iceberg, f"Iceberg {table.name}이 비어 있다"
        assert clickhouse == iceberg, table.name
