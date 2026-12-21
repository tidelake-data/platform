"""결함, 늦은 이벤트, 상품 쏠림을 섞어 보낸 이벤트의 gold 값을 끝에서 끝으로 검증한다.

    uv run pytest -m e2e --no-cov e2e

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다.
Iceberg gold를 Spark로 읽으므로 JAVA_HOME이 JDK 17이나 21을 가리켜야 한다.

gold 테이블에는 앞선 실행의 값이 남아 있다. 그래서 보내기 전의 값에 이번 실행의 기대 값을
합친 것과 비교한다. 세션 번호에는 시드가 들어가 실행마다 겹치지 않는다.
"""

import json
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from e2e.gold import (
    GoldTable,
    Key,
    Row,
    by_key,
    clickhouse_rows,
    gold_tables,
    iceberg_rows,
    merged,
    spark_session,
)
from e2e.stack import Faults, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.e2e

COUNT = 10_000
# silver까지의 지연(약 25초)에 gold의 새 스냅숏 확인, 내보내기 주기, 커밋이 더해진다.
WAIT_SECONDS = 600
POLL_SECONDS = 5
# 단계마다 체크포인트 10초와 새 스냅숏 확인 주기가 있어 세 단계를 지나는 데 40초쯤 걸린다.
# 이 시간 동안 gold가 바뀌지 않으면 앞서 보낸 이벤트가 다 반영된 것으로 본다.
QUIET_SECONDS = 60

Rows = dict[Key, Row]


@pytest.fixture(scope="module")
def spark(stack: Stack, tmp_path_factory: pytest.TempPathFactory) -> Iterator["SparkSession"]:
    session = spark_session(stack.env, tmp_path_factory.mktemp("spark"))
    yield session
    session.stop()


def read_both(stack: Stack, spark: "SparkSession", table: GoldTable) -> tuple[Rows, Rows]:
    """한 테이블을 Iceberg와 ClickHouse에서 읽는다."""
    return by_key(table, iceberg_rows(spark, table)), by_key(
        table, clickhouse_rows(stack.env, table)
    )


def settled_iceberg(
    stack: Stack, spark: "SparkSession", tables: tuple[GoldTable, ...]
) -> dict[str, Rows]:
    """앞선 테스트가 보낸 이벤트가 gold에 다 반영된 뒤의 Iceberg 값.

    반영되는 중에 읽은 값을 기준으로 삼으면 그 뒤에 더해진 몫이 이번 실행의 몫으로 보인다.
    """
    deadline = time.monotonic() + WAIT_SECONDS
    previous: dict[str, tuple[Rows, Rows]] | None = None
    while True:
        current = {table.name: read_both(stack, spark, table) for table in tables}
        agreed = all(iceberg == clickhouse for iceberg, clickhouse in current.values())
        if agreed and current == previous:
            return {name: iceberg for name, (iceberg, _) in current.items()}
        assert time.monotonic() < deadline, (
            "앞서 보낸 이벤트가 제한 시간 안에 gold에 다 반영되지 않았다"
        )
        previous = current
        time.sleep(QUIET_SECONDS)


def only(rows: Rows, keys: set[Key]) -> Rows:
    return {key: row for key, row in rows.items() if key in keys}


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
    before = settled_iceberg(stack, spark, tables)

    result = stack.loadgen(COUNT, seed, faults=faults)

    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (expected["sent"], 0)
    wanted: dict[str, Rows] = {}
    for table in tables:
        added = by_key(table, expected["gold"][table.name.split(".")[1]])
        assert added, f"기대 결과에 {table.name}의 행이 없다"
        wanted[table.name] = {
            key: merged(table, before[table.name].get(key), row) for key, row in added.items()
        }

    deadline = time.monotonic() + WAIT_SECONDS
    found: dict[str, tuple[Rows, Rows]] = {}
    while True:
        for table in tables:
            keys = set(wanted[table.name])
            iceberg, clickhouse = read_both(stack, spark, table)
            found[table.name] = (only(iceberg, keys), only(clickhouse, keys))
        settled = all(found[name] == (rows, rows) for name, rows in wanted.items())
        if settled or time.monotonic() >= deadline:
            break
        time.sleep(POLL_SECONDS)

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
        found = {table.name: read_both(stack, spark, table) for table in tables}
        settled = all(iceberg and iceberg == clickhouse for iceberg, clickhouse in found.values())
        if settled or time.monotonic() >= deadline:
            break
        time.sleep(POLL_SECONDS)

    for table in tables:
        iceberg, clickhouse = found[table.name]
        assert iceberg, f"Iceberg {table.name}이 비어 있다"
        assert clickhouse == iceberg, table.name
