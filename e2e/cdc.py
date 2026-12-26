"""원천 테이블과 그 변경이 쌓인 Iceberg 테이블(bronze, silver)을 읽고 비교하는 도구.

테이블과 컬럼은 계약의 원천 테이블 정의(sources.toml)에서 읽는다. 저장소마다 읽은 행을 같은
모양으로 맞춘 뒤 행 단위로 비교한다. 시각은 어느 쪽이든 마이크로초 단위의 정수로 읽는다.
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
CATALOG = "lakehouse"
# 주문이 회원과 상품을 가리키므로 loadgen도 이 순서로 만든다.
SOURCES = (
    "commerce.public.products",
    "commerce.public.customers",
    "commerce.public.orders",
)
REPORT = re.compile(r"^(\w+) inserted=(\d+) updated=(\d+) deleted=(\d+)$", re.MULTILINE)
TIME_TYPES = frozenset({"timestamptz"})

Row = dict[str, int | str | None]
Rows = dict[str, Row]
Position = tuple[int, int]
"""Kafka에서 레코드 하나의 자리. (파티션, 오프셋)이다."""


@dataclass(frozen=True, slots=True)
class SourceTable:
    """계약이 정한 원천 테이블 하나와 그 변경이 가는 곳."""

    schema: str
    name: str
    topic: str
    key: str
    columns: tuple[str, ...]
    times: frozenset[str]

    @property
    def bronze(self) -> str:
        return f"{CATALOG}.bronze.cdc_{self.name}"

    @property
    def silver(self) -> str:
        return f"{CATALOG}.silver.{self.name}"


@dataclass(frozen=True, slots=True)
class Difference:
    """원천을 기준으로 본 어긋남. 값은 기본 키다."""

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
class Counts:
    """테이블 하나에 만든 변경의 건수."""

    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def total(self) -> int:
        return self.inserted + self.updated + self.deleted


@dataclass(frozen=True, slots=True)
class ChangeResult:
    exit_code: int
    tables: Mapping[str, Counts]
    output: str

    def of(self, table: str) -> Counts:
        """그 테이블의 건수. 결과 줄이 없으면 0이고 호출한 쪽이 건수로 판정한다."""
        return self.tables.get(table, Counts())


def source_table(source: str, contracts: Path = CONTRACTS) -> SourceTable:
    """계약에서 원천 테이블의 토픽, 컬럼, 기본 키를 읽는다."""
    with (contracts / "sources.toml").open("rb") as file:
        definition = tomllib.load(file)["sources"][source]
    _, schema, name = source.split(".")
    (key,) = definition["primary_key"]
    columns = definition["columns"]
    return SourceTable(
        schema=schema,
        name=name,
        topic=definition["topic"],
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


def difference(source: Rows, other: Rows) -> Difference:
    """[CDC-R10] [BRONZE-R13] 원천에만 있는 행, 다른 쪽에만 있는 행, 값이 다른 행."""
    return Difference(
        missing=tuple(sorted(source.keys() - other.keys())),
        extra=tuple(sorted(other.keys() - source.keys())),
        changed=tuple(sorted(k for k in source.keys() & other.keys() if source[k] != other[k])),
    )


def parse_report(exit_code: int, stdout: str, stderr: str) -> ChangeResult:
    """loadgen이 테이블마다 한 줄씩 내는 결과를 읽는다."""
    tables = {
        name: Counts(int(inserted), int(updated), int(deleted))
        for name, inserted, updated, deleted in REPORT.findall(stdout)
    }
    return ChangeResult(exit_code, tables, stdout + stderr)


def positions_between(watermarks: Mapping[int, tuple[int, int]]) -> frozenset[Position]:
    """[BRONZE-R12] 파티션마다 처음과 끝 사이에 있는 레코드의 자리. 끝은 다음에 쓸 자리다.

    변경 토픽에는 트랜잭션 표식이 없고, 쓰는 중인 세그먼트는 압축되지 않아 자리가 비지 않는다.
    """
    return frozenset(
        (partition, offset)
        for partition, (low, high) in watermarks.items()
        for offset in range(low, high)
    )


def position_gap(topic: frozenset[Position], bronze: Iterable[Position]) -> str:
    """[BRONZE-R12] 토픽과 bronze의 자리가 어긋난 내용. 같으면 빈 문자열이다.

    bronze를 목록으로 받아 같은 자리가 두 번 들어간 것(중복 행)도 가린다.
    """
    rows = list(bronze)
    found = frozenset(rows)
    missing = sorted(topic - found)
    extra = sorted(found - topic)
    duplicated = len(rows) - len(found)
    if not (missing or extra or duplicated):
        return ""
    return (
        f"토픽 {len(topic)}건, bronze {len(rows)}행: 빠진 자리 {len(missing)}건 {missing[:5]}, "
        f"토픽에 없는 자리 {len(extra)}건 {extra[:5]}, 중복 {duplicated}행"
    )


def latest_query(table: SourceTable) -> str:
    """[BRONZE-R13] bronze의 행을 키마다 가장 뒤의 변경 하나로 줄이고 삭제를 빼는 조회.

    한 키의 변경은 한 파티션에 있으므로 오프셋이 순서다. 잡이 silver를 고를 때와 같이 원천의
    위치(source_lsn)를 먼저 본다. bronze는 시각을 문자열 그대로 두므로 여기서 시각으로 바꾼다.
    """
    select = ", ".join(
        f"unix_micros(CAST({column} AS TIMESTAMP)) AS {column}" if column in table.times else column
        for column in table.columns
    )
    # 이름은 계약에서 읽은 것이다.
    return (
        f"SELECT {select} FROM ("  # noqa: S608
        f"SELECT *, row_number() OVER (PARTITION BY {table.key} "
        "ORDER BY coalesce(source_lsn, 0) DESC, kafka_offset DESC) AS recency "
        f"FROM {table.bronze}) WHERE recency = 1 AND op <> 'd'"
    )


def make_changes(env: Mapping[str, str], count: int, seed: int, prefix: str) -> ChangeResult:
    """loadgen 계정으로 원천 테이블마다 count건의 변경을 만든다. 끝나면 모두 커밋된 것이다."""
    command = ["uv", "run", "--quiet", "python", "-m", "tidelake_loadgen.commerce"]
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
    if not spark.catalog.tableExists(table.silver):
        return {}
    select = ", ".join(
        f"unix_micros({column}) AS {column}" if column in table.times else column
        for column in table.columns
    )
    # 이름은 계약에서 읽은 것이다.
    found = spark.sql(f"SELECT {select} FROM {table.silver}").collect()  # noqa: S608
    return by_key(table, (row.asDict() for row in found))


def bronze_positions(spark: "SparkSession", table: SourceTable) -> list[Position]:
    """bronze의 행마다 적힌 Kafka의 자리. 테이블이 아직 없으면 비어 있다."""
    if not spark.catalog.tableExists(table.bronze):
        return []
    # 이름은 계약에서 읽은 것이다.
    found = spark.sql(f"SELECT kafka_partition, kafka_offset FROM {table.bronze}").collect()  # noqa: S608
    return [(row["kafka_partition"], row["kafka_offset"]) for row in found]


def latest_bronze_rows(spark: "SparkSession", table: SourceTable) -> Rows:
    """[BRONZE-R13] bronze만으로 다시 만든 테이블의 지금 행."""
    if not spark.catalog.tableExists(table.bronze):
        return {}
    return by_key(table, (row.asDict() for row in spark.sql(latest_query(table)).collect()))
