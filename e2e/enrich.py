"""상품 정보를 붙인 카테고리 지표(gold.category_activity_1m)를 대조하는 도구. 판정은 테스트가 한다.

loadgen의 세 명령(원천 변경과 이력, 이벤트와 이벤트 파일, 기대 행 계산)을 잇고, 두 저장소의 값을
기대 행과 같은 모양으로 맞춘다. 이력 파일과 이벤트 파일의 형식은 loadgen의 README가 원본이다.

이 테이블은 건수가 줄 수 있다(카테고리가 바뀌거나 주문이 취소될 때). 그래서 버전 컬럼
`emitted_at`은 비교하지 않고, 모든 건수가 0인 행은 없는 행으로 본다(ENRICHOPS-R8).
"""

import json
import re
import subprocess
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING

from e2e.cdc import Rows as SourceRows
from e2e.cdc import SourceTable
from e2e.gold import (
    CONTRACTS,
    ROOT,
    GoldTable,
    Key,
    Row,
    by_key,
    clickhouse_rows,
    contract_tables,
    iceberg_rows,
    merged,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

TABLE = "gold.category_activity_1m"
WINDOW = "window_start"
# 이벤트 명령의 결함 비율. 쏠림 상품(product-hot)은 이력에 없어 UNKNOWN으로 집계된다.
SKEW_RATE = 0.5
LATE_RATE = 0.05
MEAN_INTERVAL_MS = 10
EXPECTED_ROWS = re.compile(r"^rows=(\d+)$", re.MULTILINE)

GoldRows = dict[Key, Row]
Value = int | str


@dataclass(frozen=True, slots=True)
class HistoryLine:
    """원천 변경 이력의 한 줄. 시각은 UTC 마이크로초이고 삭제 줄에는 없다."""

    table: str
    kind: str
    key: str
    values: tuple[tuple[str, Value], ...]
    updated_at: int | None
    ordered_at: int | None

    def value(self, column: str) -> Value:
        for name, found in self.values:
            if name == column:
                return found
        raise ValueError(f"{self.table} {self.key}의 이력에 {column}이 없다")


def category_table(contracts: Path = CONTRACTS) -> GoldTable:
    """계약의 카테고리 지표 테이블. 버전 컬럼은 내보낸 처리 시각이라 비교할 컬럼에서 뺀다."""
    for table, version in contract_tables(contracts):
        if table.name == TABLE:
            return replace(
                table,
                columns=tuple(column for column in table.columns if column != version),
                times=table.times - {version},
            )
    raise ValueError(f"계약에 {TABLE}이 없다")


def _line(raw: str) -> HistoryLine:
    found = json.loads(raw)
    values = found["values"]
    if not isinstance(values, dict):
        raise ValueError(f"values가 객체가 아니다: {raw[:80]!r}")
    return HistoryLine(
        table=str(found["table"]),
        kind=str(found["kind"]),
        key=str(found["key"]),
        values=tuple(values.items()),
        updated_at=found["updated_at"],
        ordered_at=found["ordered_at"],
    )


def parse_history(text: str) -> tuple[HistoryLine, ...]:
    """다 쓴 이력 파일의 줄. 틀린 줄이 있으면 ValueError다."""
    return tuple(_line(raw) for raw in text.splitlines() if raw.strip())


def product_keys(text: str) -> tuple[str, ...]:
    """쓰고 있는 이력 파일에서 지금까지 나온 상품의 키(처음 나온 순서).

    loadgen이 적용할 때마다 한 줄씩 쓰므로 마지막 줄은 덜 쓴 것일 수 있다. 그 줄만 건너뛴다.
    """
    lines = [raw for raw in text.splitlines() if raw.strip()]
    keys: dict[str, None] = {}
    for number, raw in enumerate(lines, start=1):
        try:
            line = _line(raw)
        except (json.JSONDecodeError, KeyError):
            if number == len(lines):
                break
            raise
        if line.table == "products":
            keys[line.key] = None
    return tuple(keys)


def history_state(lines: Iterable[HistoryLine], table: SourceTable) -> SourceRows:
    """[ENRICHOPS-R8] 이력을 적용 순서대로 따라간 테이블의 마지막 상태. 원천과 같아야 한다."""
    state: SourceRows = {}
    for line in lines:
        if line.table != table.name:
            continue
        if line.kind == "delete":
            state.pop(line.key, None)
            continue
        times = {"updated_at": line.updated_at, "ordered_at": line.ordered_at}
        state[line.key] = {
            column: line.key
            if column == table.key
            else times[column]
            if column in table.times
            else line.value(column)
            for column in table.columns
        }
    return state


def category_changes_within(lines: Iterable[HistoryLine], start_us: int, end_us: int) -> int:
    """[ENRICHOPS-R8] 시각이 [start_us, end_us] 안인 상품 수정 가운데 category가 바뀐 것의 수."""
    current: dict[str, Value] = {}
    changed = 0
    for line in lines:
        if line.table != "products" or line.kind == "delete":
            continue
        category = line.value("category")
        before = current.get(line.key)
        current[line.key] = category
        moment = line.updated_at
        inside = moment is not None and start_us <= moment <= end_us
        if line.kind == "update" and before is not None and before != category and inside:
            changed += 1
    return changed


def products_around(lines: Iterable[HistoryLine], start_us: int, end_us: int) -> tuple[int, int]:
    """[ENRICHOPS-R8] 이벤트를 보내기 전과 다 보낸 뒤에 적용된 상품 변경의 수(삭제 제외).

    앞의 것은 이벤트보다 먼저, 뒤의 것은 이벤트보다 나중에 잡에 닿는다.
    """
    times = [
        line.updated_at
        for line in lines
        if line.table == "products" and line.updated_at is not None
    ]
    return sum(t < start_us for t in times), sum(t > end_us for t in times)


def event_times(text: str) -> tuple[int, ...]:
    """이벤트 파일의 발생 시각(UTC 밀리초)."""
    return tuple(int(json.loads(raw)["occurred_at"]) for raw in text.splitlines() if raw.strip())


def events_arguments(
    count: int, seed: int, base_time_ms: int, products_file: Path, events_file: Path
) -> list[str]:
    """이력의 상품으로 이벤트를 보내고 silver에 있어야 할 이벤트를 남기는 인자."""
    return [
        "--count", str(count), "--seed", str(seed), "--base-time-ms", str(base_time_ms),
        "--mean-interval-ms", str(MEAN_INTERVAL_MS),
        "--products-file", str(products_file), "--events-file", str(events_file),
        "--skew-rate", str(SKEW_RATE), "--late-rate", str(LATE_RATE),
    ]  # fmt: skip


def expected_rows(events_file: Path, history_file: Path, expect_file: Path) -> tuple[int, str]:
    """loadgen이 계산한 기대 행을 파일로 남긴다. 종료 코드와 출력을 돌려준다."""
    command = ["uv", "run", "--quiet", "python", "-m", "tidelake_loadgen.enrich"]
    command += ["--events-file", str(events_file), "--history-file", str(history_file)]
    command += ["--expect-file", str(expect_file)]
    done = subprocess.run(  # noqa: S603  # 테스트가 만든 임시 파일의 경로만 넘긴다
        command, cwd=ROOT / "repos" / "loadgen", capture_output=True, text=True, check=False
    )
    return done.returncode, done.stdout + done.stderr


def reported_rows(output: str) -> int | None:
    found = EXPECTED_ROWS.search(output)
    return int(found[1]) if found else None


def nonzero(table: GoldTable, rows: Mapping[Key, Row]) -> GoldRows:
    """모든 값이 0인 행을 뺀다. 잡은 건수가 0이 된 행을 지우지 않고 0으로 남긴다(design 014)."""
    values = [column for column in table.columns if column not in table.key]
    return {key: dict(row) for key, row in rows.items() if any(row[c] != 0 for c in values)}


def window_range(rows: Iterable[Row]) -> tuple[int, int]:
    """기대 행이 걸친 구간 시작 시각의 처음과 끝(밀리초)."""
    starts = [int(row[WINDOW] or 0) for row in rows]
    if not starts:
        raise ValueError("기대 행이 없다")
    return min(starts), max(starts)


def in_windows(table: GoldTable, rows: Mapping[Key, Row], first: int, last: int) -> GoldRows:
    """구간 시작이 [first, last] 안인 행만. 이번 실행이 바꿀 수 있는 범위다."""
    index = table.key.index(WINDOW)
    return {key: dict(row) for key, row in rows.items() if first <= int(key[index] or 0) <= last}


def wanted_rows(table: GoldTable, before: Mapping[Key, Row], added: Iterable[Row]) -> GoldRows:
    """[ENRICHOPS-R8] 보내기 전의 값에 이번 실행의 기대 행을 더한, 그 구간 범위에 있어야 할 값.

    건수와 금액은 모두 더하는 값이다. 범위 안의 앞선 행 가운데 이번에 건드리지 않은 것은 그대로다.
    """
    added_rows = by_key(table, added)
    first, last = window_range(added_rows.values())
    scope = in_windows(table, before, first, last)
    keys = scope.keys() | added_rows.keys()
    combined = {
        key: merged(table, scope.get(key), added_rows[key]) if key in added_rows else scope[key]
        for key in keys
    }
    return nonzero(table, combined)


def read_scoped(
    env: Mapping[str, str], spark: "SparkSession", table: GoldTable, first: int, last: int
) -> tuple[GoldRows, GoldRows]:
    """두 저장소에서 범위 안의 0이 아닌 행. ClickHouse는 키마다 emitted_at이 가장 큰 행이다."""
    iceberg = by_key(table, iceberg_rows(spark, table))
    clickhouse = by_key(table, clickhouse_rows(env, table))
    return (
        nonzero(table, in_windows(table, iceberg, first, last)),
        nonzero(table, in_windows(table, clickhouse, first, last)),
    )
