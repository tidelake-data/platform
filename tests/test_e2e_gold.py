"""e2e가 gold 값을 비교할 때 쓰는 순수 로직(e2e/gold.py)의 검증. 스택 없이 돈다."""

import json
from pathlib import Path

import pytest

from e2e.gold import GoldTable, by_key, contract_tables, gold_tables, merged

SESSIONS = GoldTable(
    name="gold.session_funnel",
    key=("session_id",),
    columns=("session_id", "event_count", "first_event_at", "last_event_at", "first_click_at"),
    times=frozenset({"first_event_at", "last_event_at", "first_click_at"}),
)


def session(count: int, first: int, last: int, click: int | None) -> dict[str, int | str | None]:
    return {
        "session_id": "s1",
        "event_count": count,
        "first_event_at": first,
        "last_event_at": last,
        "first_click_at": click,
    }


def test_gold_tables_come_from_the_contract(tmp_path: Path) -> None:
    time = {"type": "long", "logicalType": "timestamp-millis"}
    schema = {
        "type": "record",
        "name": "Visit",
        "fields": [
            {"name": "visit_id", "type": "string"},
            {"name": "event_count", "type": "long"},
            {"name": "first_event_at", "type": time},
            {"name": "first_click_at", "type": ["null", time], "default": None},
        ],
    }
    (tmp_path / "Visit.avsc").write_text(json.dumps(schema), encoding="utf-8")
    (tmp_path / "tables.toml").write_text(
        '[tables."gold.visits"]\nschema = "Visit.avsc"\nkey = ["visit_id"]\n', encoding="utf-8"
    )

    tables = gold_tables(tmp_path)

    assert tables == (
        GoldTable(
            name="gold.visits",
            key=("visit_id",),
            columns=("visit_id", "event_count", "first_event_at", "first_click_at"),
            # null일 수 있는 시각도 시각 컬럼으로 읽는다.
            times=frozenset({"first_event_at", "first_click_at"}),
        ),
    )


def test_merged_returns_the_added_row_when_nothing_was_there() -> None:
    added = session(2, 100, 200, None)

    assert merged(SESSIONS, None, added) == added


def test_merged_adds_counts_and_keeps_the_earliest_first_and_latest_last() -> None:
    before = session(3, 100, 300, 250)
    added = session(2, 50, 200, 120)

    assert merged(SESSIONS, before, added) == session(5, 50, 300, 120)


@pytest.mark.parametrize(
    ("old", "new", "expected"), [(None, 120, 120), (250, None, 250), (None, None, None)]
)
def test_merged_takes_the_present_side_of_a_missing_time(
    old: int | None, new: int | None, expected: int | None
) -> None:
    merged_row = merged(SESSIONS, session(1, 100, 100, old), session(1, 100, 100, new))

    assert merged_row["first_click_at"] == expected


def test_merged_rejects_text_outside_the_key() -> None:
    table = GoldTable(name="t", key=("id",), columns=("id", "label"), times=frozenset())

    with pytest.raises(TypeError, match=r"t\.label"):
        merged(table, {"id": "a", "label": "x"}, {"id": "a", "label": "y"})


def test_by_key_indexes_rows_by_the_table_key() -> None:
    row = session(1, 100, 100, None)

    assert by_key(SESSIONS, [row]) == {("s1",): row}


def _contract_with_two_tables(folder: Path) -> Path:
    schema = {
        "type": "record",
        "name": "Count",
        "fields": [
            {"name": "k", "type": "string"},
            {"name": "event_count", "type": "long"},
            {"name": "emitted_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        ],
    }
    (folder / "Count.avsc").write_text(json.dumps(schema), encoding="utf-8")
    (folder / "tables.toml").write_text(
        '[tables."gold.counts"]\nschema = "Count.avsc"\nkey = ["k"]\n\n'
        '[tables."gold.shrinking"]\nschema = "Count.avsc"\nkey = ["k"]\nversion = "emitted_at"\n',
        encoding="utf-8",
    )
    return folder


def test_contract_tables_reads_the_version_column_with_event_count_as_default(
    tmp_path: Path,
) -> None:
    found = contract_tables(_contract_with_two_tables(tmp_path))

    assert [(table.name, version) for table, version in found] == [
        ("gold.counts", "event_count"),
        ("gold.shrinking", "emitted_at"),
    ]


def test_gold_tables_leaves_out_tables_whose_version_is_not_event_count(tmp_path: Path) -> None:
    """건수가 줄 수 있는 테이블(버전이 emitted_at)은 더하기로 합치는 기존 대조에서 뺀다."""
    found = gold_tables(_contract_with_two_tables(tmp_path))

    assert [table.name for table in found] == ["gold.counts"]


def test_gold_tables_of_the_real_contract_leave_out_category_activity() -> None:
    names = {table.name for table in gold_tables()}

    assert "gold.category_activity_1m" not in names
    assert "gold.behavior_counts_1m" in names
