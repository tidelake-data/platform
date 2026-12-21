"""gold 세 테이블을 Iceberg와 ClickHouse에서 같은 모양의 행으로 읽는 도구. 판정은 테스트가 한다.

Iceberg gold는 키로 고쳐 쓰는 테이블이라 동등 삭제 파일이 있다. PyIceberg는 그런 테이블을 읽지 못해
Spark로 읽는다(JDK 17이나 21이 필요하다. JAVA_HOME으로 알린다).
시각은 두 저장소 모두 UTC 밀리초로 바꿔 읽는다.
"""

import json
import shutil
import subprocess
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


def gold_tables(contracts: Path = CONTRACTS) -> tuple[GoldTable, ...]:
    """계약의 테이블 정의와 스키마에서 테이블 이름, 키, 컬럼, 시각 컬럼을 읽는다."""
    declared = tomllib.loads((contracts / "tables.toml").read_text(encoding="utf-8"))["tables"]
    tables = []
    for name, table in declared.items():
        schema = json.loads((contracts / table["schema"]).read_text(encoding="utf-8"))
        fields = schema["fields"]
        tables.append(
            GoldTable(
                name=name,
                key=tuple(table["key"]),
                columns=tuple(field["name"] for field in fields),
                times=frozenset(field["name"] for field in fields if _is_time(field["type"])),
            )
        )
    return tuple(tables)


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
