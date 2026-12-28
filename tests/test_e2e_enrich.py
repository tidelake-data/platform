"""e2e가 카테고리 지표를 대조할 때 쓰는 순수 로직(e2e/enrich.py)의 검증. 스택 없이 돈다."""

import json
from pathlib import Path

import pytest

from e2e.cdc import SourceTable
from e2e.enrich import (
    HistoryLine,
    category_changes_within,
    category_table,
    event_times,
    events_arguments,
    history_state,
    in_windows,
    nonzero,
    parse_history,
    product_keys,
    products_around,
    reported_rows,
    wanted_rows,
    window_range,
)
from e2e.gold import GoldTable

ORDERS = SourceTable(
    schema="public",
    name="orders",
    topic="commerce.cdc.orders.v1",
    key="order_id",
    columns=("order_id", "amount", "status", "ordered_at", "updated_at"),
    times=frozenset({"ordered_at", "updated_at"}),
)
CATEGORY = GoldTable(
    name="gold.category_activity_1m",
    key=("window_start", "category"),
    columns=("window_start", "category", "event_count", "order_count"),
    times=frozenset({"window_start"}),
)
MINUTE = 60_000


def line(table: str, kind: str, key: str, updated: int | None, **values: int | str) -> str:
    return json.dumps(
        {
            "table": table,
            "kind": kind,
            "key": key,
            "values": values,
            "updated_at": updated,
            "ordered_at": updated if table == "orders" and kind != "delete" else None,
        }
    )


def product(kind: str, key: str, updated: int | None, category: str) -> HistoryLine:
    (found,) = parse_history(line("products", kind, key, updated, category=category, price=1000))
    return found


def activity(window: int, category: str, events: int, orders: int = 0) -> dict[str, int | str]:
    return {
        "window_start": window,
        "category": category,
        "event_count": events,
        "order_count": orders,
    }


def test_category_table_comes_from_the_contract_without_the_version_column(
    tmp_path: Path,
) -> None:
    """버전 컬럼 emitted_at은 내보낸 처리 시각이라 비교할 컬럼에서 뺀다."""
    # 하위 레포는 CI의 단위 테스트 단계에 없다. 같은 형식의 계약을 임시 폴더에 둔다.
    time = {"type": "long", "logicalType": "timestamp-millis"}
    schema = {
        "type": "record",
        "name": "CategoryActivity1m",
        "fields": [
            {"name": "window_start", "type": time},
            {"name": "category", "type": "string"},
            {"name": "event_count", "type": "long"},
            {"name": "emitted_at", "type": time},
        ],
    }
    (tmp_path / "CategoryActivity1m.avsc").write_text(json.dumps(schema), encoding="utf-8")
    (tmp_path / "tables.toml").write_text(
        '[tables."gold.category_activity_1m"]\nschema = "CategoryActivity1m.avsc"\n'
        'key = ["window_start", "category"]\nversion = "emitted_at"\n',
        encoding="utf-8",
    )

    table = category_table(tmp_path)

    assert table.key == ("window_start", "category")
    assert "emitted_at" not in table.columns
    assert table.times == frozenset({"window_start"})


def test_product_keys_skips_a_half_written_last_line() -> None:
    text = "\n".join(
        [
            line("products", "insert", "r-p-1", 1, category="books", price=1),
            line("customers", "insert", "r-c-1", 2, grade="GOLD"),
            line("products", "update", "r-p-1", 3, category="food", price=1),
            line("products", "insert", "r-p-2", 4, category="books", price=1),
            '{"table": "products", "kind": "ins',
        ]
    )

    assert product_keys(text) == ("r-p-1", "r-p-2")


def test_product_keys_rejects_a_broken_line_in_the_middle() -> None:
    text = '{"table": \n' + line("products", "insert", "r-p-1", 1, category="b", price=1)

    with pytest.raises(json.JSONDecodeError):
        product_keys(text)


def test_enrichops_r8_history_state_follows_inserts_updates_and_deletes() -> None:
    """[ENRICHOPS-R8] 이력의 마지막 상태: 수정은 값을 바꾸고 삭제는 행을 없앤다."""
    history = parse_history(
        "\n".join(
            [
                line("orders", "insert", "o1", 10, amount=100, status="CREATED"),
                line("orders", "insert", "o2", 11, amount=200, status="CREATED"),
                line("orders", "update", "o1", 12, amount=100, status="CANCELLED"),
                line("orders", "delete", "o2", None, amount=200, status="CREATED"),
                line("products", "insert", "p1", 13, category="books", price=1),
            ]
        )
    )

    state = history_state(history, ORDERS)

    assert state == {
        "o1": {
            "order_id": "o1",
            "amount": 100,
            "status": "CANCELLED",
            "ordered_at": 12,
            "updated_at": 12,
        }
    }


def test_history_state_names_a_missing_column() -> None:
    history = parse_history(line("orders", "insert", "o1", 10, amount=100))

    with pytest.raises(ValueError, match="status"):
        history_state(history, ORDERS)


def test_enrichops_r8_category_changes_count_only_updates_inside_the_window() -> None:
    """[ENRICHOPS-R8] 이벤트 구간 안에서 category가 실제로 바뀐 상품 수정만 센다."""
    history = [
        product("insert", "p1", 5, "books"),
        product("update", "p1", 15, "food"),  # 구간 안, 바뀜
        product("update", "p1", 16, "food"),  # 구간 안, 그대로
        product("insert", "p2", 17, "books"),  # 삽입은 수정이 아니다
        product("update", "p2", 30, "toys"),  # 구간 밖
        product("delete", "p1", None, "food"),
    ]

    assert category_changes_within(history, 10, 20) == 1


def test_enrichops_r8_products_around_counts_changes_before_and_after_the_events() -> None:
    """[ENRICHOPS-R8] 이벤트보다 먼저 닿는 상품 변경과 나중에 닿는 상품 변경을 따로 센다."""
    history = [
        product("insert", "p1", 5, "books"),
        product("update", "p1", 15, "food"),
        product("update", "p1", 25, "toys"),
        product("delete", "p1", None, "toys"),
    ]

    assert products_around(history, 10, 20) == (1, 1)


def test_event_times_reads_occurred_at() -> None:
    text = '{"occurred_at": 30}\n\n{"occurred_at": 10}\n'

    assert event_times(text) == (30, 10)


def test_events_arguments_pass_the_product_list_and_the_events_file(tmp_path: Path) -> None:
    """이력의 상품 목록과 silver에 있어야 할 이벤트 파일을 넘긴다."""
    found = events_arguments(10_000, 7, 1_000, tmp_path / "p.txt", tmp_path / "e.jsonl")

    assert found[:6] == ["--count", "10000", "--seed", "7", "--base-time-ms", "1000"]
    assert found[8:10] == ["--products-file", str(tmp_path / "p.txt")]
    assert found[-4:] == ["--skew-rate", "0.5", "--late-rate", "0.05"]


@pytest.mark.parametrize(("output", "rows"), [("rows=12\n", 12), ("failed\n", None)])
def test_reported_rows_reads_the_result_line(output: str, rows: int | None) -> None:
    assert reported_rows(output) == rows


def test_enrichops_r8_rows_whose_counts_are_all_zero_are_absent() -> None:
    """[ENRICHOPS-R8] 모든 건수가 0인 행은 없는 행으로 본다."""
    rows = {(0, "a"): activity(0, "a", 0), (0, "b"): activity(0, "b", 1)}

    assert nonzero(CATEGORY, rows) == {(0, "b"): activity(0, "b", 1)}


def test_window_range_and_in_windows_select_the_run_minutes() -> None:
    rows = [activity(MINUTE, "a", 1), activity(3 * MINUTE, "b", 1)]
    stored = {(w, "a"): activity(w, "a", 1) for w in (0, MINUTE, 2 * MINUTE, 4 * MINUTE)}

    first, last = window_range(rows)

    assert (first, last) == (MINUTE, 3 * MINUTE)
    assert set(in_windows(CATEGORY, stored, first, last)) == {(MINUTE, "a"), (2 * MINUTE, "a")}


def test_window_range_rejects_no_rows() -> None:
    with pytest.raises(ValueError, match="기대 행"):
        window_range([])


def test_enrichops_r8_wanted_rows_add_the_run_to_what_was_there_in_its_windows() -> None:
    """[ENRICHOPS-R8] 앞선 값에 이번 몫을 더하고, 범위 안의 건드리지 않은 행은 그대로 둔다."""
    before = {
        (MINUTE, "a"): activity(MINUTE, "a", 3, 1),
        (MINUTE, "z"): activity(MINUTE, "z", 2),
        (MINUTE, "zero"): activity(MINUTE, "zero", 0),
        (9 * MINUTE, "a"): activity(9 * MINUTE, "a", 5),
    }
    added = [activity(MINUTE, "a", 2, 1), activity(2 * MINUTE, "b", 4)]

    wanted = wanted_rows(CATEGORY, before, added)

    assert wanted == {
        (MINUTE, "a"): activity(MINUTE, "a", 5, 2),
        (MINUTE, "z"): activity(MINUTE, "z", 2),
        (2 * MINUTE, "b"): activity(2 * MINUTE, "b", 4),
    }
