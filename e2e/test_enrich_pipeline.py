"""상품 변경과 이벤트를 섞어 보낸 뒤 카테고리 지표의 값을 끝에서 끝으로 검증한다.

    uv run pytest -m e2e --no-cov e2e/test_enrich_pipeline.py

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다.
Iceberg gold를 Spark로 읽으므로 JAVA_HOME이 JDK 17이나 21을 가리켜야 한다.
이 검증은 혼자 돌린다. 같은 분에 다른 원천 변경이 있으면 주문 값이 기대 행과 어긋난다.
걸린 시간은 e2e/results/enrich.json에 남긴다.
"""

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from e2e.cdc import run_rows, source_rows, source_table, start_changes
from e2e.enrich import (
    category_changes_within,
    category_table,
    event_times,
    events_arguments,
    expected_rows,
    history_state,
    parse_history,
    product_keys,
    products_around,
    read_scoped,
    reported_rows,
    wanted_rows,
    window_range,
)
from e2e.gold import POLL_SECONDS, WAIT_SECONDS, settled_iceberg
from e2e.stack import ROOT, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.e2e

# 원천 변경은 테이블마다 3,000건을 초당 60건으로(약 150초) 적용한다.
# 이벤트는 1만 건이고 발생 시각이 약 100초에 걸친다.
CHANGES = 3_000
CHANGE_RATE = 60
EVENTS = 10_000
# 원천 변경을 시작한 뒤 이 시간이 지나면 그때까지 이력에 나온 상품으로 이벤트를 보낸다(design 014).
EVENTS_AFTER_SECONDS = 10
MICROS_PER_MILLI = 1_000
RESULTS = ROOT / "e2e" / "results" / "enrich.json"


@dataclass(frozen=True, slots=True)
class Sent:
    """원천 변경과 이벤트를 보낸 시각. 시각은 호스트의 시계다."""

    base_time_ms: int
    events_from_us: int
    events_until_us: int
    finished: float


@dataclass(frozen=True, slots=True)
class Files:
    history: Path
    products: Path
    events: Path
    expect: Path

    @classmethod
    def under(cls, folder: Path) -> "Files":
        names = ("history.jsonl", "products.txt", "events.jsonl", "expected.json")
        return cls(*(folder / name for name in names))


def send(stack: Stack, seed: int, prefix: str, files: Files) -> Sent:
    """원천 변경을 배경에서 적용하는 도중에 그때까지의 상품으로 이벤트를 보낸다."""
    # 원천 변경을 적용하며 변경마다 DB가 정한 시각을 이력에 남긴다.
    base_time_ms = time.time_ns() // 1_000_000
    changes = start_changes(stack.env, CHANGES, seed, prefix, CHANGE_RATE, files.history)
    time.sleep(EVENTS_AFTER_SECONDS)
    products = product_keys(files.history.read_text(encoding="utf-8"))
    assert products, "이벤트를 보낼 때까지 이력에 상품이 없다"
    files.products.write_text("\n".join(products) + "\n", encoding="utf-8")

    # 이력의 상품으로 이벤트를 보내고 silver에 있어야 할 이벤트를 남긴다.
    events_from_us = time.time_ns() // 1_000
    arguments = events_arguments(EVENTS, seed, base_time_ms, files.products, files.events)
    events = stack.start_loadgen_command(arguments).finish()
    events_until_us = time.time_ns() // 1_000
    assert events.exit_code == 0, events.output
    assert (events.acked, events.failed) == (EVENTS, 0), events.output
    assert changes.running, "이벤트를 다 보내기 전에 원천 변경이 끝났다. 늦게 닿는 상품 변경이 없다"
    applied = changes.finish()
    assert applied.exit_code == 0, applied.output
    return Sent(base_time_ms, events_from_us, events_until_us, time.monotonic())


def check_inputs(stack: Stack, prefix: str, files: Files, sent: Sent) -> dict[str, int]:
    """기대 행의 입력이 원천과 같고, 시점 결합을 검증할 조건이 갖춰졌는지 본다."""
    history = parse_history(files.history.read_text(encoding="utf-8"))
    for name in ("products", "orders"):
        source = source_table(f"commerce.public.{name}")
        assert history_state(history, source) == run_rows(source_rows(stack.env, source), prefix)
    earlier, later = products_around(history, sent.events_from_us, sent.events_until_us)
    assert (earlier > 0, later > 0) == (True, True), f"이벤트 전 {earlier}건, 뒤 {later}건"
    occurred = event_times(files.events.read_text(encoding="utf-8"))
    changed = category_changes_within(
        history, sent.base_time_ms * MICROS_PER_MILLI, max(occurred) * MICROS_PER_MILLI
    )
    assert changed >= 1, "이벤트 구간 안의 category 수정이 없다. 시점 결합을 검증하지 못한다"
    return {
        "category_changes_within_events": changed,
        "product_changes_before_events": earlier,
        "product_changes_after_events": later,
    }


def test_category_activity_matches_the_expected_rows_in_both_stores(
    stack: Stack, spark: "SparkSession", seed: int, tmp_path: Path
) -> None:
    """[ENRICHOPS-R8] 상품 변경과 이벤트를 섞어 보낸 뒤 두 저장소의 값이 loadgen 기대 행과 같다."""
    table = category_table()
    prefix = f"e2e-enrich-{seed}"
    files = Files.under(tmp_path)
    before = settled_iceberg(stack.env, spark, (table,))[table.name]

    sent = send(stack, seed, prefix, files)
    inputs = check_inputs(stack, prefix, files, sent)

    # 기대 행을 계산해 앞선 값에 더한다.
    exit_code, output = expected_rows(files.events, files.history, files.expect)
    assert exit_code == 0, output
    added = json.loads(files.expect.read_text(encoding="utf-8"))[table.name]
    assert reported_rows(output) == len(added) > 0, output
    wanted = wanted_rows(table, before, added)
    first, last = window_range(added)
    deadline = sent.finished + WAIT_SECONDS
    found = read_scoped(stack.env, spark, table, first, last)
    while found != (wanted, wanted) and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
        found = read_scoped(stack.env, spark, table, first, last)
    seconds = time.monotonic() - sent.finished

    iceberg, clickhouse = found
    assert iceberg == wanted, "Iceberg gold.category_activity_1m"
    assert clickhouse == wanted, "ClickHouse gold.category_activity_1m"
    record: dict[str, float] = {"changes_per_table": CHANGES, "events": EVENTS}
    record |= {"expected_rows": len(added), **inputs}
    record |= {"seconds_to_match_after_changes": round(seconds, 1)}
    RESULTS.parent.mkdir(exist_ok=True)
    RESULTS.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
