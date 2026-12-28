"""gold 세 테이블을 Iceberg와 ClickHouse에서 같은 모양의 행으로 읽는 도구. 판정은 테스트가 한다.

Iceberg gold는 키로 고쳐 쓰는 테이블이라 동등 삭제 파일이 있다. PyIceberg는 그런 테이블을 읽지 못해
Spark로 읽는다(JDK 17이나 21이 필요하다. JAVA_HOME으로 알린다).
시각은 두 저장소 모두 UTC 밀리초로 바꿔 읽는다.
"""

import json
import shutil
import subprocess
import time
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "repos" / "contracts"
# streaming이 쓰는 Iceberg와 같은 판이다(repos/streaming/gradle/libs.versions.toml).
ICEBERG_VERSION = "1.12.0"
SPARK_PACKAGES = (
    f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION}",
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
)
CATALOG = "lakehouse"
TRUSTSTORE_PASSWORD = "changeit"  # noqa: S105  # JDK 신뢰 저장소의 공개된 기본값이다. 비밀이 아니다
# ClickHouse가 없는 테이블을 물으면 돌려주는 오류 코드(UNKNOWN_TABLE).
UNKNOWN_TABLE = "60"
# 계약이 버전 컬럼을 적지 않은 테이블의 버전(ADR-0009).
DEFAULT_VERSION = "event_count"

Row = dict[str, int | str | None]
Key = tuple[int | str | None, ...]


@dataclass(frozen=True, slots=True)
class GoldTable:
    """계약(tables.toml)이 정한 gold 테이블 하나."""

    name: str
    key: tuple[str, ...]
    columns: tuple[str, ...]
    times: frozenset[str]

    def key_of(self, row: Mapping[str, int | str | None]) -> Key:
        return tuple(row[column] for column in self.key)


def contract_tables(contracts: Path = CONTRACTS) -> tuple[tuple[GoldTable, str], ...]:
    """계약의 모든 gold 테이블과 그 버전 컬럼(적지 않았으면 `event_count`, spec 014)."""
    declared = tomllib.loads((contracts / "tables.toml").read_text(encoding="utf-8"))["tables"]
    tables = []
    for name, table in declared.items():
        schema = json.loads((contracts / table["schema"]).read_text(encoding="utf-8"))
        fields = schema["fields"]
        gold = GoldTable(
            name=name,
            key=tuple(table["key"]),
            columns=tuple(field["name"] for field in fields),
            times=frozenset(field["name"] for field in fields if _is_time(field["type"])),
        )
        tables.append((gold, str(table.get("version", DEFAULT_VERSION))))
    return tuple(tables)


def gold_tables(contracts: Path = CONTRACTS) -> tuple[GoldTable, ...]:
    """버전 컬럼이 `event_count`인 gold 테이블. 계약의 테이블 정의와 스키마에서 읽는다.

    이 테이블들은 건수가 늘기만 해서 앞선 값에 이번 몫을 더하는 합치기(merged)가 맞다.
    건수가 줄 수 있는 테이블(버전이 `emitted_at`)은 e2e/enrich.py가 따로 대조한다.
    """
    declared = contract_tables(contracts)
    return tuple(table for table, version in declared if version == DEFAULT_VERSION)


def _is_time(avro_type: Any) -> bool:
    if isinstance(avro_type, list):
        return any(_is_time(member) for member in avro_type)
    return isinstance(avro_type, dict) and avro_type.get("logicalType") == "timestamp-millis"


def by_key(table: GoldTable, rows: Iterable[Mapping[str, int | str | None]]) -> dict[Key, Row]:
    return {table.key_of(row): dict(row) for row in rows}


def merged(table: GoldTable, before: Row | None, added: Row) -> Row:
    """앞서 있던 행에 이번 실행의 기대 행을 합친 값. gold 잡의 합치기와 같은 규칙이다.

    건수와 수량은 더하고, 첫 시각(first_*)은 이른 쪽, 마지막 시각(last_*)은 늦은 쪽이다.
    """
    if before is None:
        return dict(added)
    result: Row = {}
    for column in table.columns:
        old, new = before[column], added[column]
        if column in table.key:
            result[column] = new
        elif old is None or new is None:
            result[column] = new if old is None else old
        elif isinstance(old, str) or isinstance(new, str):
            raise TypeError(f"{table.name}.{column}은 합칠 수 없는 값이다")
        elif column.startswith("first_"):
            result[column] = min(old, new)
        elif column.startswith("last_"):
            result[column] = max(old, new)
        else:
            result[column] = old + new
    return result


def clickhouse_rows(env: Mapping[str, str], table: GoldTable) -> list[Row]:
    """ClickHouse의 키별 최신 값(FINAL). 테이블이 아직 없으면 빈 목록이다."""
    select = ", ".join(
        f"toUnixTimestamp64Milli({column}) AS {column}" if column in table.times else column
        for column in table.columns
    )
    response = httpx.post(
        env["CLICKHOUSE_URL"],
        # 이름은 계약에서 읽은 것이다.
        content=f"SELECT {select} FROM {table.name} FINAL FORMAT JSONEachRow",  # noqa: S608
        params={"output_format_json_quote_64bit_integers": "0"},
        auth=("e2e", env["CLICKHOUSE_E2E_PASSWORD"]),
        verify=env["LOCAL_CA_FILE"],
        timeout=60,
    )
    if response.headers.get("X-ClickHouse-Exception-Code") == UNKNOWN_TABLE:
        return []
    response.raise_for_status()
    return [json.loads(line) for line in response.text.splitlines() if line]


def truststore(env: Mapping[str, str], workdir: Path) -> Path:
    """JDK의 기본 신뢰 저장소에 로컬 CA를 더한 사본. Spark가 카탈로그와 S3의 인증서를 믿게 한다."""
    java_home = Path(env["JAVA_HOME"])
    target = workdir / "truststore.jks"
    shutil.copyfile(java_home / "lib" / "security" / "cacerts", target)
    subprocess.run(  # noqa: S603  # JDK의 keytool에 고정된 인자와 레포 밖 접속 정보의 경로만 넘긴다
        [
            str(java_home / "bin" / "keytool"),
            "-importcert",
            "-noprompt",
            "-alias",
            "tidelake-local-ca",
            "-file",
            env["LOCAL_CA_FILE"],
            "-keystore",
            str(target),
            "-storepass",
            TRUSTSTORE_PASSWORD,
        ],
        check=True,
        capture_output=True,
    )
    return target


def spark_session(env: Mapping[str, str], workdir: Path) -> "SparkSession":
    """e2e 계정으로 카탈로그와 S3에 붙는 로컬 Spark. 읽기만 한다."""
    # JVM이 필요해 gold 검증에서만 불러온다.
    from pyspark.sql import SparkSession

    trust = f"-Djavax.net.ssl.trustStore={truststore(env, workdir)}"
    trust += f" -Djavax.net.ssl.trustStorePassword={TRUSTSTORE_PASSWORD}"
    prefix = f"spark.sql.catalog.{CATALOG}"
    credential = f"{env['CATALOG_E2E_CLIENT_ID']}:{env['CATALOG_E2E_CLIENT_SECRET']}"
    settings = {
        "spark.jars.packages": ",".join(SPARK_PACKAGES),
        "spark.driver.extraJavaOptions": trust,
        # macOS에서 드라이버가 바깥 주소에 묶이면 뜨지 못한다.
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.host": "127.0.0.1",
        "spark.ui.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": env["CATALOG_URI"],
        f"{prefix}.warehouse": env["CATALOG_WAREHOUSE"],
        f"{prefix}.credential": credential,
        f"{prefix}.scope": "PRINCIPAL_ROLE:ALL",
        f"{prefix}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        # 잡이 커밋할 때마다 새 스냅숏을 읽어야 한다. 카탈로그의 테이블 캐시를 켜 두면 한 세션이
        # 처음 읽은 스냅숏을 계속 돌려줘, 기다려도 값이 바뀌지 않는다.
        f"{prefix}.cache-enabled": "false",
        # 카탈로그는 클러스터 안의 S3 주소를 알려 준다. 호스트에서는 호스트용 주소로 읽는다.
        f"{prefix}.s3.endpoint": env["S3_ENDPOINT"],
        f"{prefix}.s3.access-key-id": env["S3_E2E_ACCESS_KEY"],
        f"{prefix}.s3.secret-access-key": env["S3_E2E_SECRET_KEY"],
        f"{prefix}.s3.path-style-access": "true",
        f"{prefix}.client.region": "us-east-1",
    }
    builder = SparkSession.builder.master("local[2]").appName("e2e-gold")
    for name, value in settings.items():
        builder = builder.config(name, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


def iceberg_rows(spark: "SparkSession", table: GoldTable) -> list[Row]:
    """Iceberg gold의 행. 삭제 파일을 반영한 키별 최신 값이다. 테이블이 아직 없으면 빈 목록이다."""
    if not spark.catalog.tableExists(f"{CATALOG}.{table.name}"):
        return []
    select = ", ".join(
        f"unix_millis({column}) AS {column}" if column in table.times else column
        for column in table.columns
    )
    # 이름은 계약에서 읽은 것이다.
    found = spark.sql(f"SELECT {select} FROM {CATALOG}.{table.name}").collect()  # noqa: S608
    return [row.asDict() for row in found]


Rows = dict[Key, Row]
# silver까지의 지연(약 25초)에 gold의 새 스냅숏 확인, 내보내기 주기, 커밋이 더해진다.
WAIT_SECONDS = 600
POLL_SECONDS = 5
# 단계마다 체크포인트 10초와 새 스냅숏 확인 주기가 있어 세 단계를 지나는 데 40초쯤 걸린다.
# 이 시간 동안 gold가 바뀌지 않으면 앞서 보낸 이벤트가 다 반영된 것으로 본다.
QUIET_SECONDS = 60


def read_both(env: Mapping[str, str], spark: "SparkSession", table: GoldTable) -> tuple[Rows, Rows]:
    """한 테이블을 Iceberg와 ClickHouse에서 읽는다."""
    return by_key(table, iceberg_rows(spark, table)), by_key(table, clickhouse_rows(env, table))


def settled_iceberg(
    env: Mapping[str, str], spark: "SparkSession", tables: tuple[GoldTable, ...]
) -> dict[str, Rows]:
    """앞선 테스트가 보낸 이벤트가 gold에 다 반영된 뒤의 Iceberg 값.

    반영되는 중에 읽은 값을 기준으로 삼으면 그 뒤에 더해진 몫이 이번 실행의 몫으로 보인다.
    """
    deadline = time.monotonic() + WAIT_SECONDS
    previous: dict[str, tuple[Rows, Rows]] | None = None
    while True:
        current = {table.name: read_both(env, spark, table) for table in tables}
        agreed = all(iceberg == clickhouse for iceberg, clickhouse in current.values())
        if agreed and current == previous:
            return {name: iceberg for name, (iceberg, _) in current.items()}
        if time.monotonic() >= deadline:
            raise TimeoutError("앞서 보낸 이벤트가 제한 시간 안에 gold에 다 반영되지 않았다")
        previous = current
        time.sleep(QUIET_SECONDS)


def wanted_rows(
    tables: tuple[GoldTable, ...], before: Mapping[str, Rows], expected_gold: Mapping[str, Any]
) -> dict[str, Rows]:
    """보내기 전의 값에 이번 실행의 기대 값을 합친, 있어야 할 값."""
    wanted: dict[str, Rows] = {}
    for table in tables:
        added = by_key(table, expected_gold[table.name.split(".")[1]])
        if not added:
            raise ValueError(f"기대 결과에 {table.name}의 행이 없다")
        wanted[table.name] = {
            key: merged(table, before[table.name].get(key), row) for key, row in added.items()
        }
    return wanted


def wait_for_rows(
    env: Mapping[str, str],
    spark: "SparkSession",
    tables: tuple[GoldTable, ...],
    wanted: Mapping[str, Rows],
) -> dict[str, tuple[Rows, Rows]]:
    """두 저장소가 wanted와 같아지거나 제한 시간이 될 때까지 기다려, wanted의 키만 돌려준다."""
    deadline = time.monotonic() + WAIT_SECONDS
    found: dict[str, tuple[Rows, Rows]] = {}
    while True:
        for table in tables:
            keys = set(wanted[table.name])
            iceberg, clickhouse = read_both(env, spark, table)
            found[table.name] = (
                {key: row for key, row in iceberg.items() if key in keys},
                {key: row for key, row in clickhouse.items() if key in keys},
            )
        settled = all(found[name] == (rows, rows) for name, rows in wanted.items())
        if settled or time.monotonic() >= deadline:
            return found
        time.sleep(POLL_SECONDS)
