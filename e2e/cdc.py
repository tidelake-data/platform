"""원천 테이블과 silver의 상품 행을 읽고 비교하는 도구.

컬럼은 계약의 원천 테이블 정의(sources.toml)에서 읽는다. 두 저장소의 행을 같은 모양으로
맞춘 뒤 행 단위로 비교한다. 시각은 두 쪽 모두 마이크로초 단위의 정수로 읽는다.
"""

import re
import subprocess
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "repos" / "contracts"
SOURCE = "commerce.public.products"
SILVER = "lakehouse.silver.products"
REPORT = re.compile(r"^inserted=(\d+) updated=(\d+) deleted=(\d+)$", re.MULTILINE)
TIME_TYPES = frozenset({"timestamptz"})

Row = dict[str, int | str | None]
Rows = dict[str, Row]


@dataclass(frozen=True, slots=True)
class SourceTable:
    """계약이 정한 원천 테이블 하나."""

    schema: str
    name: str
    key: str
    columns: tuple[str, ...]
    times: frozenset[str]


@dataclass(frozen=True, slots=True)
class Difference:
    """원천을 기준으로 본 silver의 어긋남. 값은 상품 번호다."""

    missing: tuple[str, ...]
    extra: tuple[str, ...]
    changed: tuple[str, ...]

    @property
    def empty(self) -> bool:
        return not (self.missing or self.extra or self.changed)

    def summary(self) -> str:
        return (
            f"빠진 행 {len(self.missing)}건 {self.missing[:5]}, "
            f"남은 행 {len(self.extra)}건 {self.extra[:5]}, "
            f"값이 다른 행 {len(self.changed)}건 {self.changed[:5]}"
        )


@dataclass(frozen=True, slots=True)
class ChangeResult:
    exit_code: int
    inserted: int
    updated: int
    deleted: int
    output: str

    @property
    def total(self) -> int:
        return self.inserted + self.updated + self.deleted


def source_table(contracts: Path = CONTRACTS, source: str = SOURCE) -> SourceTable:
    """계약에서 원천 테이블의 컬럼과 기본 키를 읽는다."""
    with (contracts / "sources.toml").open("rb") as file:
        definition = tomllib.load(file)["sources"][source]
    _, schema, name = source.split(".")
    (key,) = definition["primary_key"]
    columns = definition["columns"]
    return SourceTable(
        schema=schema,
        name=name,
        key=key,
        columns=tuple(column["name"] for column in columns),
        times=frozenset(column["name"] for column in columns if column["type"] in TIME_TYPES),
    )


def by_key(table: SourceTable, rows: Iterable[Mapping[str, int | str | None]]) -> Rows:
    """행을 기본 키로 묶는다. 같은 키가 두 번 나오면 최신 값 하나라는 약속이 깨진 것이다."""
    found: Rows = {}
    for row in rows:
        key = str(row[table.key])
        if key in found:
            raise ValueError(f"{table.key}={key}인 행이 둘 이상이다")
        found[key] = {column: row[column] for column in table.columns}
    return found


def difference(source: Rows, silver: Rows) -> Difference:
    """[CDC-R10] 원천에만 있는 행, silver에만 있는 행, 값이 다른 행."""
    return Difference(
        missing=tuple(sorted(source.keys() - silver.keys())),
        extra=tuple(sorted(silver.keys() - source.keys())),
        changed=tuple(sorted(k for k in source.keys() & silver.keys() if source[k] != silver[k])),
    )


def parse_report(exit_code: int, stdout: str, stderr: str) -> ChangeResult:
    """loadgen의 결과 줄을 읽는다. 줄이 없으면 건수는 0이고 호출한 쪽이 종료 코드로 판정한다."""
    match = REPORT.search(stdout)
    inserted, updated, deleted = (int(n) for n in match.groups()) if match else (0, 0, 0)
    return ChangeResult(exit_code, inserted, updated, deleted, stdout + stderr)


def make_changes(env: Mapping[str, str], count: int, seed: int, prefix: str) -> ChangeResult:
    """loadgen 계정으로 원천 테이블에 삽입, 수정, 삭제를 만든다. 끝나면 모두 커밋된 것이다."""
    command = ["uv", "run", "--quiet", "python", "-m", "tidelake_loadgen.products"]
    command += ["--count", str(count), "--seed", str(seed), "--id-prefix", prefix]
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령과 숫자·접두사 인자만 넘긴다
        command,
        cwd=ROOT / "repos" / "loadgen",
        capture_output=True,
        text=True,
        check=False,
        env={
            **env,
            "COMMERCE_DB_USER": "loadgen",
            "COMMERCE_DB_PASSWORD": env["COMMERCE_DB_LOADGEN_PASSWORD"],
            "COMMERCE_DB_CA_FILE": env["LOCAL_CA_FILE"],
        },
    )
    return parse_report(done.returncode, done.stdout, done.stderr)


def source_rows(env: Mapping[str, str], table: SourceTable) -> Rows:
    """e2e 계정(읽기만)으로 읽은 원천 테이블의 지금 행."""
    # 스택이 있어야 쓰는 클라이언트다. 순수 로직의 테스트가 싣지 않게 한다.
    import psycopg
    from psycopg import sql
    from psycopg.rows import dict_row

    select = sql.SQL(", ").join(
        sql.SQL("(extract(epoch from {c}) * 1000000)::bigint AS {c}").format(c=sql.Identifier(c))
        if c in table.times
        else sql.Identifier(c)
        for c in table.columns
    )
    query = sql.SQL("SELECT {} FROM {}").format(select, sql.Identifier(table.schema, table.name))
    with psycopg.connect(
        host=env["COMMERCE_DB_HOST"],
        port=int(env["COMMERCE_DB_PORT"]),
        dbname=env["COMMERCE_DB_NAME"],
        user="e2e",
        password=env["COMMERCE_DB_E2E_PASSWORD"],
        sslmode="verify-full",
        sslrootcert=env["LOCAL_CA_FILE"],
        row_factory=dict_row,
    ) as connection:
        return by_key(table, connection.execute(query).fetchall())


def silver_rows(spark: "SparkSession", table: SourceTable) -> Rows:
    """Iceberg silver의 행. 삭제 파일을 반영한 값이다. 테이블이 아직 없으면 비어 있다."""
    if not spark.catalog.tableExists(SILVER):
        return {}
    select = ", ".join(
        f"unix_micros({column}) AS {column}" if column in table.times else column
        for column in table.columns
    )
    # 이름은 계약에서 읽은 것이다.
    found = spark.sql(f"SELECT {select} FROM {SILVER}").collect()  # noqa: S608
    return by_key(table, (row.asDict() for row in found))
