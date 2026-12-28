"""e2e가 원천, bronze, silver를 비교할 때 쓰는 순수 로직(e2e/cdc.py)의 검증. 스택 없이 돈다."""

from pathlib import Path

import pytest

from e2e.cdc import (
    Counts,
    SourceTable,
    by_key,
    changes_command,
    difference,
    latest_query,
    parse_report,
    position_gap,
    positions_between,
    quarantined_positions,
    run_rows,
    source_table,
)

PRODUCTS = SourceTable(
    schema="public",
    name="products",
    topic="commerce.cdc.products.v1",
    key="product_id",
    columns=("product_id", "price", "updated_at"),
    times=frozenset({"updated_at"}),
)


def product(number: str, price: int = 1000, updated: int = 1) -> dict[str, int | str | None]:
    return {"product_id": number, "price": price, "updated_at": updated}


def test_source_table_comes_from_the_contract(tmp_path: Path) -> None:
    (tmp_path / "sources.toml").write_text(
        """
[sources."shop.sales.items"]
topic = "shop.cdc.items.v1"
primary_key = ["item_id"]
columns = [
  { name = "item_id", type = "text", nullable = false },
  { name = "changed_at", type = "timestamptz", nullable = false },
]
""",
        encoding="utf-8",
    )

    table = source_table("shop.sales.items", tmp_path)

    assert table == SourceTable(
        schema="sales",
        name="items",
        topic="shop.cdc.items.v1",
        key="item_id",
        columns=("item_id", "changed_at"),
        times=frozenset({"changed_at"}),
    )


def test_a_source_table_names_its_bronze_and_silver_tables() -> None:
    assert PRODUCTS.bronze == "lakehouse.bronze.cdc_products"
    assert PRODUCTS.silver == "lakehouse.silver.products"


def test_by_key_keeps_only_the_contract_columns() -> None:
    rows = by_key(PRODUCTS, [{**product("p1"), "source_lsn": 7}])

    assert rows == {"p1": product("p1")}


def test_by_key_rejects_two_rows_with_the_same_key() -> None:
    with pytest.raises(ValueError, match="p1"):
        by_key(PRODUCTS, [product("p1"), product("p1", price=2000)])


def test_cdc_r10_identical_rows_have_no_difference() -> None:
    """[CDC-R10] 두 쪽의 행이 같으면 어긋남이 없다."""
    rows = by_key(PRODUCTS, [product("p1"), product("p2")])

    assert difference(rows, dict(rows)).empty


def test_cdc_r10_difference_names_missing_extra_and_changed_rows() -> None:
    """[CDC-R10] 빠진 행, 남은 행(삭제가 반영되지 않은 행), 값이 다른 행을 따로 가린다."""
    source = by_key(PRODUCTS, [product("kept"), product("new"), product("edited", price=2000)])
    silver = by_key(PRODUCTS, [product("kept"), product("deleted"), product("edited", price=1000)])

    found = difference(source, silver)

    assert (found.missing, found.extra, found.changed) == (("new",), ("deleted",), ("edited",))
    assert not found.empty
    assert "빠진 행 1건" in found.summary()


def test_cdc_r10_a_different_update_time_is_a_changed_row() -> None:
    """[CDC-R10] 수정 시각만 달라도 값이 다른 행이다."""
    source = by_key(PRODUCTS, [product("p1", updated=2)])
    silver = by_key(PRODUCTS, [product("p1", updated=1)])

    assert difference(source, silver).changed == ("p1",)


def test_parse_report_reads_the_counts_of_each_table() -> None:
    result = parse_report(
        0,
        "products inserted=3 updated=6 deleted=1\norders inserted=5 updated=4 deleted=1\n",
        "",
    )

    assert result.of("products") == Counts(inserted=3, updated=6, deleted=1)
    assert result.of("orders").total == 10


def test_parse_report_without_a_result_line_counts_nothing() -> None:
    result = parse_report(1, "", "connection refused")

    assert (result.exit_code, result.of("products").total) == (1, 0)
    assert "connection refused" in result.output


def test_bronze_r12_positions_cover_every_offset_before_the_end() -> None:
    """[BRONZE-R12] 끝 자리는 다음에 쓸 자리이므로 빼고, 빈 파티션에는 자리가 없다."""
    found = positions_between({0: (0, 2), 1: (5, 6), 2: (0, 0)})

    assert found == frozenset({(0, 0), (0, 1), (1, 5)})


def test_bronze_r12_equal_positions_leave_no_gap() -> None:
    """[BRONZE-R12] 자리의 집합과 건수가 같으면 어긋남이 없다."""
    topic = frozenset({(0, 0), (0, 1), (1, 0)})

    assert position_gap(topic, [(1, 0), (0, 1), (0, 0)]) == ""


def test_bronze_r12_gap_names_missing_extra_and_duplicated_rows() -> None:
    """[BRONZE-R12] 빠진 자리, 토픽에 없는 자리, 두 번 들어간 행을 따로 센다."""
    topic = frozenset({(0, 0), (0, 1)})

    gap = position_gap(topic, [(0, 0), (0, 0), (2, 9)])

    assert "빠진 자리 1건 [(0, 1)]" in gap
    assert "토픽에 없는 자리 1건 [(2, 9)]" in gap
    assert "중복 1행" in gap


def test_bronze_r13_latest_query_keeps_one_live_row_per_key() -> None:
    """[BRONZE-R13] 키마다 가장 뒤의 변경 하나를 고르고 삭제를 뺀다. 시각은 마이크로초로 읽는다."""
    query = latest_query(PRODUCTS)

    assert "PARTITION BY product_id" in query
    assert "ORDER BY coalesce(source_lsn, 0) DESC, kafka_offset DESC" in query
    assert "recency = 1 AND op <> 'd'" in query
    assert "unix_micros(CAST(updated_at AS TIMESTAMP)) AS updated_at" in query
    assert "FROM lakehouse.bronze.cdc_products" in query


def test_bronze_r12_quarantined_positions_close_the_gap() -> None:
    """[BRONZE-R12] 격리한 자리는 bronze에 없어도 빠진 자리가 아니다."""
    topic = frozenset({(0, 0), (0, 1), (1, 0)})

    assert position_gap(topic, [(0, 0), (1, 0)], frozenset({(0, 1)})) == ""


def test_bronze_r12_a_position_in_both_bronze_and_quarantine_is_a_gap() -> None:
    """[BRONZE-R12] 격리한 레코드가 bronze에도 있으면 겹친 것이다(BRONZE-R10)."""
    topic = frozenset({(0, 0), (0, 1)})

    gap = position_gap(topic, [(0, 0), (0, 1)], frozenset({(0, 1)}))

    assert "bronze와 격리에 다 있는 자리 1건 [(0, 1)]" in gap


def test_bronze_r12_quarantined_positions_keep_only_the_topic() -> None:
    """[BRONZE-R12] 격리 레코드의 원본 위치 가운데 그 토픽의 (파티션, 오프셋)만 고른다."""
    sources = [("t.products", 0, 4), ("t.orders", 0, 4), ("t.products", 2, 7)]

    assert quarantined_positions(sources, "t.products") == frozenset({(0, 4), (2, 7)})


def test_run_rows_keeps_the_rows_of_one_run() -> None:
    rows = by_key(PRODUCTS, [product("run-1-p-000001"), product("run-10-p-000001")])

    assert run_rows(rows, "run-1") == {"run-1-p-000001": product("run-1-p-000001")}


def test_changes_command_adds_rate_and_history_only_when_given(tmp_path: Path) -> None:
    plain = changes_command(100, 7, "run-7")
    paced = changes_command(100, 7, "run-7", rate=60, history=tmp_path / "h.jsonl")

    assert plain[-6:] == ["--count", "100", "--seed", "7", "--id-prefix", "run-7"]
    assert paced[-4:] == ["--rate", "60", "--history-file", str(tmp_path / "h.jsonl")]
