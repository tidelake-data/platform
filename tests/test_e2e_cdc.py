"""e2e가 원천과 silver의 상품을 비교할 때 쓰는 순수 로직(e2e/cdc.py)의 검증. 스택 없이 돈다."""

from pathlib import Path

import pytest

from e2e.cdc import SourceTable, by_key, difference, parse_report, source_table

PRODUCTS = SourceTable(
    schema="public",
    name="products",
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

    table = source_table(tmp_path, "shop.sales.items")

    assert table == SourceTable(
        schema="sales",
        name="items",
        key="item_id",
        columns=("item_id", "changed_at"),
        times=frozenset({"changed_at"}),
    )


def test_source_table_of_the_pinned_contract_has_the_product_key() -> None:
    table = source_table()

    assert table.key == "product_id"
    assert table.key in table.columns
    assert table.times == frozenset({"updated_at"})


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


def test_parse_report_reads_the_counts() -> None:
    result = parse_report(0, "inserted=3 updated=6 deleted=1\n", "")

    assert (result.inserted, result.updated, result.deleted, result.total) == (3, 6, 1, 10)


def test_parse_report_without_a_result_line_counts_nothing() -> None:
    result = parse_report(1, "", "connection refused")

    assert (result.exit_code, result.total) == (1, 0)
    assert "connection refused" in result.output
