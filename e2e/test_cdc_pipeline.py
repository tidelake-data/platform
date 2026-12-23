"""원천 DB의 상품 변경이 silver까지 가는 길을 끝에서 끝으로 검증한다.

    uv run pytest -m e2e --no-cov e2e/test_cdc_pipeline.py

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다.
silver를 Spark로 읽으므로 JAVA_HOME이 JDK 17이나 21을 가리켜야 한다.

원천 테이블에는 DB를 만들 때 넣은 상품 100건과 앞선 실행의 상품이 남아 있다. 테이블 전체를
비교하므로 커넥터가 뜨기 전에 있던 행(초기 스냅숏)도 같이 검증된다. 일치까지 걸린 시간은
e2e/results/cdc.json에 남긴다.
"""

import json
import time
from typing import TYPE_CHECKING

import pytest

from e2e.cdc import ROOT, Difference, difference, make_changes, silver_rows, source_rows
from e2e.cdc import source_table as contract_table
from e2e.stack import Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.e2e

COUNT = 10_000
# 커넥터의 전송, 잡의 체크포인트(10초), Iceberg 커밋이 차례로 지나야 한다.
WAIT_SECONDS = 300
POLL_SECONDS = 5
SEEDED = 100
RESULTS = ROOT / "e2e" / "results" / "cdc.json"


def test_silver_products_match_the_source_table(
    stack: Stack, spark: "SparkSession", seed: int
) -> None:
    """[CDC-R10] 삽입·수정·삭제 N건을 만든 뒤 silver.products의 행 집합이 원천 테이블과 같다."""
    table = contract_table()

    result = make_changes(stack.env, COUNT, seed, prefix=f"e2e-{seed}")
    committed = time.monotonic()

    assert result.exit_code == 0, result.output
    assert result.total == COUNT, result.output
    # 삭제와 수정이 없으면 추가만 되는 경로와 다른 점을 검증하지 못한다.
    assert result.updated > 0, result.output
    assert result.deleted > 0, result.output

    source = source_rows(stack.env, table)
    deadline = committed + WAIT_SECONDS
    found: Difference = difference(source, silver_rows(spark, table))
    while not found.empty and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
        found = difference(source, silver_rows(spark, table))
    seconds = time.monotonic() - committed

    assert found.empty, found.summary()
    # [CDC-R5] 커넥터가 뜨기 전에 있던 행도 원천에 있고, 위 비교로 silver에도 있다.
    assert sum(key.startswith("seed-") for key in source) == SEEDED
    record = {
        "changes": COUNT,
        "inserted": result.inserted,
        "updated": result.updated,
        "deleted": result.deleted,
        "rows": len(source),
        "seconds_to_match": round(seconds, 1),
    }
    RESULTS.parent.mkdir(exist_ok=True)
    RESULTS.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
