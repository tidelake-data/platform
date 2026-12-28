"""띄워 둔 로컬 스택에 호스트에서 붙는 도구. 판정은 테스트가 한다.

접속 정보는 infra의 scripts/up.sh가 쓴 파일을 셸에서 환경변수로 올려서 받는다.
"""

import io
import json
import os
import re
import subprocess
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import fastavro
import httpx
from confluent_kafka import Consumer, TopicPartition
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
from pyiceberg.io import load_file_io

ROOT = Path(__file__).resolve().parents[1]
BRONZE = "bronze.behavior_events"
SILVER = "silver.behavior_events"
DLQ_TOPIC = "commerce.behavior.dlq.v1"
# 변경 레코드의 격리 토픽. 스키마는 행동 이벤트의 격리와 같다(spec 015).
CDC_DLQ_TOPIC = "commerce.cdc.dlq.v1"
DLQ_SCHEMA = ROOT / "repos/contracts/schemas/avro/commerce/behavior/QuarantinedRecord.avsc"
# 레지스트리 전송 형식의 머리말: 표시 바이트 하나와 스키마 번호 4바이트.
WIRE_HEADER_BYTES = 5
# loadgen은 발생 시각의 폭이 4분을 넘는 계획을 보내지 않는다.
# 파이프라인이 도착보다 5분 넘게 미래인 이벤트를 격리하기 때문이다.
MAX_SPAN_MS = 200_000
SUBJECT = "commerce.behavior.v1-value"
# 테이블이 멈췄는지 볼 때 두 번 읽는 간격. 체크포인트 주기(10초)의 두 배를 넘긴다.
SETTLE_SECONDS = 25
SETTLED_READS = 3
REPORT = re.compile(r"^acked=(\d+) failed=(\d+)$", re.MULTILINE)


@dataclass(frozen=True, slots=True)
class LoadgenResult:
    exit_code: int
    acked: int
    failed: int
    output: str


@dataclass(frozen=True, slots=True)
class Faults:
    """loadgen이 일부러 섞을 결함의 비율과, 기대 결과를 남길 파일."""

    expect_file: Path
    duplicate: float = 0.0
    out_of_order: float = 0.0
    violation: float = 0.0
    undecodable: float = 0.0
    skew: float = 0.0
    late: float = 0.0

    def arguments(self) -> list[str]:
        return [
            "--expect-file", str(self.expect_file),
            "--duplicate-rate", str(self.duplicate),
            "--out-of-order-rate", str(self.out_of_order),
            "--violation-rate", str(self.violation),
            "--undecodable-rate", str(self.undecodable),
            "--skew-rate", str(self.skew),
            "--late-rate", str(self.late),
        ]  # fmt: skip


@dataclass(frozen=True, slots=True)
class RunningLoadgen:
    """배경에서 보내고 있는 loadgen. 보내는 도중에 장애를 넣을 때 쓴다."""

    process: "subprocess.Popen[str]"

    @property
    def sending(self) -> bool:
        return self.process.poll() is None

    def finish(self) -> LoadgenResult:
        """끝날 때까지 기다려 출력의 결과 줄을 읽는다."""
        stdout, stderr = self.process.communicate()
        found = REPORT.search(stdout)
        acked, failed = (int(found[1]), int(found[2])) if found else (-1, -1)
        return LoadgenResult(self.process.returncode, acked, failed, stdout + stderr)


@dataclass(frozen=True, slots=True)
class Quarantined:
    """격리 토픽의 메시지 하나에서 비교에 쓰는 값."""

    source: tuple[str, int, int]
    reason: str
    job: str


@dataclass(frozen=True, slots=True)
class DlqMark:
    """격리 토픽에서 여기부터 읽는다는 표시(파티션별 오프셋). 이전 실행이 남긴 메시지를 건너뛴다."""

    offsets: Mapping[int, int] = field(default_factory=dict)
    topic: str = DLQ_TOPIC


def _quarantined(record: Any) -> Quarantined:
    """격리 레코드 하나에서 비교에 쓰는 값."""
    return Quarantined(
        source=(record["source_topic"], record["source_partition"], record["source_offset"]),
        reason=record["reason"],
        job=record["job"],
    )


@dataclass(frozen=True, slots=True)
class Stack:
    env: Mapping[str, str]

    @classmethod
    def from_env(cls) -> "Stack":
        return cls(dict(os.environ))

    def loadgen(
        self,
        count: int,
        seed: int,
        ids_file: Path | None = None,
        kafka_user: str = "loadgen",
        faults: Faults | None = None,
    ) -> LoadgenResult:
        """loadgen 명령을 실행하고 출력의 결과 줄을 읽는다."""
        return self.start_loadgen(count, seed, ids_file, kafka_user, faults).finish()

    def start_loadgen(
        self,
        count: int,
        seed: int,
        ids_file: Path | None = None,
        kafka_user: str = "loadgen",
        faults: Faults | None = None,
        rate: float | None = None,
    ) -> RunningLoadgen:
        """loadgen 명령을 배경으로 띄운다. rate를 주면 초당 그 건수를 넘지 않게 보낸다."""
        arguments = ["--count", str(count), "--seed", str(seed)]
        # 건수가 커도 발생 시각의 폭이 한도 안에 들게 간격을 줄인다(기본은 10ms).
        arguments += ["--mean-interval-ms", str(min(10, MAX_SPAN_MS // (2 * count)))]
        if ids_file is not None:
            arguments += ["--ids-file", str(ids_file)]
        if faults is not None:
            arguments += faults.arguments()
        if rate is not None:
            arguments += ["--rate", str(rate)]
        return self.start_loadgen_command(arguments, kafka_user)

    def loadgen_env(self, kafka_user: str = "loadgen") -> dict[str, str]:
        """loadgen이 Kafka와 레지스트리에 붙는 환경변수. 레지스트리는 조회만 하는 계정이다."""
        env = self.env
        return {
            **env,
            "KAFKA_USER": kafka_user,
            "KAFKA_PASSWORD": env[f"KAFKA_{kafka_user.upper()}_PASSWORD"],
            "SCHEMA_REGISTRY_USER": "loadgen",
            "SCHEMA_REGISTRY_PASSWORD": env["SCHEMA_REGISTRY_LOADGEN_PASSWORD"],
            "SCHEMA_REGISTRY_CA_FILE": env["LOCAL_CA_FILE"],
        }

    def start_loadgen_command(
        self, arguments: list[str], kafka_user: str = "loadgen"
    ) -> RunningLoadgen:
        """`python -m tidelake_loadgen <arguments>`를 배경으로 띄운다. 인자는 테스트가 정한다."""
        command = ["uv", "run", "--quiet", "python", "-m", "tidelake_loadgen", *arguments]
        process = subprocess.Popen(  # noqa: S603  # 테스트가 정한 고정 명령과 숫자·경로 인자만 넘긴다
            command,
            cwd=ROOT / "repos" / "loadgen",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=self.loadgen_env(kafka_user),
        )
        return RunningLoadgen(process)

    def bronze_event_ids(self) -> list[str]:
        return self.event_ids(BRONZE)

    def silver_event_ids(self) -> list[str]:
        return self.event_ids(SILVER)

    def event_ids(self, table_name: str) -> list[str]:
        """테이블의 event_id 전부. 테이블이 아직 없으면 빈 목록이다."""
        env = self.env
        # 카탈로그와 S3가 로컬 CA의 인증서를 쓴다. HTTP 클라이언트들이 읽는 표준 환경변수로 알린다.
        os.environ["REQUESTS_CA_BUNDLE"] = env["LOCAL_CA_FILE"]
        os.environ["AWS_CA_BUNDLE"] = env["LOCAL_CA_FILE"]
        storage = {
            "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
            "s3.endpoint": env["S3_ENDPOINT"],
            "s3.access-key-id": env["S3_E2E_ACCESS_KEY"],
            "s3.secret-access-key": env["S3_E2E_SECRET_KEY"],
            "s3.region": "us-east-1",
        }
        catalog = load_catalog(
            "lakehouse",
            type="rest",
            uri=env["CATALOG_URI"],
            warehouse=env["CATALOG_WAREHOUSE"],
            credential=f"{env['CATALOG_E2E_CLIENT_ID']}:{env['CATALOG_E2E_CLIENT_SECRET']}",
            scope="PRINCIPAL_ROLE:ALL",
            # 저장소에 STS가 없어 카탈로그가 키를 내주지 못한다. pyiceberg는 기본으로 키를 요청하고
            # Polaris는 그 요청을 거절하므로, 요청 헤더를 비우고 자기 키(위의 storage)로 읽는다.
            **{"header.X-Iceberg-Access-Delegation": ""},
            **storage,
        )
        try:
            table = catalog.load_table(table_name)
        except (NoSuchTableError, NoSuchNamespaceError):
            return []
        # 카탈로그는 클러스터 안의 S3 주소를 알려 준다. 호스트에서는 호스트용 주소로 읽는다.
        table.io = load_file_io(properties=storage, location=table.metadata_location)
        ids = table.scan(selected_fields=("event_id",)).to_arrow().column("event_id").to_pylist()
        return [str(value) for value in ids]

    def settled_event_ids(self, table_name: str, timeout_seconds: float) -> list[str]:
        """앞선 테스트가 보낸 이벤트가 다 반영된 뒤의 event_id 목록.

        반영되는 중에 읽은 값을 기준으로 삼으면 그 뒤에 들어온 행이 이번 실행의 몫으로 보인다.
        두 번 이어서 값이 그대로면 다 반영된 것으로 친다. 한 번만 보면 앞 단계의 큰 스냅숏을
        처리하느라 커밋이 잠시 없는 때를 멈춘 것으로 잘못 본다.
        """
        deadline = time.monotonic() + timeout_seconds
        counts: list[int] = []
        while True:
            current = self.event_ids(table_name)
            counts.append(len(current))
            if len(counts) >= SETTLED_READS and len(set(counts[-SETTLED_READS:])) == 1:
                return current
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{table_name}이 {timeout_seconds}초 안에 멈추지 않았다")
            time.sleep(SETTLE_SECONDS)

    def wait_for_bronze(self, wanted: set[str], timeout_seconds: float) -> tuple[list[str], float]:
        return self.wait_for(BRONZE, wanted, timeout_seconds)

    def wait_for(
        self, table_name: str, wanted: set[str], timeout_seconds: float
    ) -> tuple[list[str], float]:
        """wanted가 모두 테이블에 보일 때까지 기다린다. 읽은 목록과 걸린 시간을 돌려준다."""
        started = time.monotonic()
        while True:
            ids = self.event_ids(table_name)
            elapsed = time.monotonic() - started
            if wanted <= set(ids) or elapsed >= timeout_seconds:
                return ids, elapsed
            time.sleep(3)

    def _dlq_consumer(self) -> Consumer:
        env = self.env
        return Consumer(
            {
                "bootstrap.servers": env["KAFKA_BOOTSTRAP_SERVERS"],
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": "SCRAM-SHA-512",
                "sasl.username": "e2e",
                "sasl.password": env["KAFKA_E2E_PASSWORD"],
                "ssl.ca.location": env["KAFKA_CA_FILE"],
                # 파티션을 직접 지정해 읽는다. 그룹 이름은 권한이 있는 e2e- 로 시작해야 한다.
                "group.id": "e2e-reader",
                "enable.auto.commit": False,
                # kind의 호스트 포트는 IPv4에만 열린다. IPv6로 먼저 풀면 끝 위치 조회가 실패한다.
                "broker.address.family": "v4",
            }
        )

    def watermarks(self, topic: str) -> dict[int, tuple[int, int]]:
        """토픽의 파티션마다 처음 자리와 다음에 쓸 자리. Describe 권한만으로 읽는다."""
        consumer = self._dlq_consumer()
        try:
            partitions = consumer.list_topics(topic, timeout=15).topics[topic].partitions
            return {
                number: consumer.get_watermark_offsets(TopicPartition(topic, number), timeout=15)
                for number in partitions
            }
        finally:
            consumer.close()

    def dlq_mark(self, topic: str = DLQ_TOPIC) -> DlqMark:
        """지금 격리 토픽의 끝. 이 뒤에 들어온 것만 이번 실행의 격리다."""
        ends = {number: high for number, (_, high) in self.watermarks(topic).items()}
        return DlqMark(ends, topic)

    def quarantined_since(
        self, mark: DlqMark, wanted: int, timeout_seconds: float
    ) -> list[Quarantined]:
        """표시 뒤에 격리 토픽에 들어온 메시지.

        고유한 것이 wanted건이 되거나 제한 시간이 되면 끝낸다. 격리 토픽은 적어도 한 번 전달이라
        같은 격리가 겹쳐 올 수 있다. 원본 위치와 잡 이름이 같으면 하나로 센다.
        """
        deadline = time.monotonic() + timeout_seconds
        return self._read_dlq(
            mark, lambda found, _read: len(found) >= wanted or time.monotonic() >= deadline
        )

    def quarantined_all(self, topic: str, timeout_seconds: float) -> list[Quarantined]:
        """격리 토픽에 지금 있는 메시지 전부. 파티션마다 끝 자리까지 읽으면 끝낸다.

        [BRONZE-R12] CDC 토픽의 자리를 bronze와 격리로 나눠 대조할 때 쓴다.
        """
        marks = self.watermarks(topic)
        start = DlqMark({number: low for number, (low, _) in marks.items()}, topic)
        last = {number: high - 1 for number, (low, high) in marks.items() if high > low}
        deadline = time.monotonic() + timeout_seconds

        def done(_found: set[Quarantined], read: Mapping[int, int]) -> bool:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{topic}을 {timeout_seconds}초 안에 끝까지 읽지 못했다")
            return all(read.get(number, -1) >= offset for number, offset in last.items())

        return self._read_dlq(start, done)

    def _read_dlq(
        self, mark: DlqMark, done: Callable[[set[Quarantined], Mapping[int, int]], bool]
    ) -> list[Quarantined]:
        """표시부터 읽어 done이 참이 될 때까지 모은다.

        done은 모은 것과 파티션별로 마지막에 읽은 자리를 받는다.
        """
        schema = fastavro.parse_schema(json.loads(DLQ_SCHEMA.read_text(encoding="utf-8")))
        consumer = self._dlq_consumer()
        found: set[Quarantined] = set()
        read: dict[int, int] = {}
        try:
            consumer.assign(
                [TopicPartition(mark.topic, part, offset) for part, offset in mark.offsets.items()]
            )
            while not done(found, read):
                message = consumer.poll(1.0)
                value = None if message is None or message.error() else message.value()
                if message is None or value is None:
                    continue
                partition, offset = message.partition(), message.offset()
                if partition is not None and offset is not None:
                    read[partition] = offset
                record = fastavro.schemaless_reader(io.BytesIO(value[WIRE_HEADER_BYTES:]), schema)
                found.add(_quarantined(record))
        finally:
            consumer.close()
        return sorted(found, key=lambda item: item.source)

    def registry(self) -> httpx.Client:
        env = self.env
        return httpx.Client(
            base_url=env["SCHEMA_REGISTRY_URL"],
            auth=(env["SCHEMA_REGISTRY_USER"], env["SCHEMA_REGISTRY_PASSWORD"]),
            verify=env["LOCAL_CA_FILE"],
            timeout=15,
        )

    def register_schemas(self) -> None:
        subprocess.run(  # noqa: S603  # infra 레포의 고정된 스크립트다
            [str(ROOT / "repos" / "infra" / "scripts" / "register-schemas.sh")],
            check=True,
            capture_output=True,
            env={**self.env, "CONTRACTS_DIR": str(ROOT / "repos" / "contracts")},
        )
