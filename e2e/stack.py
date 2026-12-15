"""띄워 둔 로컬 스택에 호스트에서 붙는 도구. 판정은 테스트가 한다.

접속 정보는 infra의 scripts/up.sh가 쓴 파일을 셸에서 환경변수로 올려서 받는다.
"""

import os
import re
import subprocess
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import httpx
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
from pyiceberg.io import load_file_io

ROOT = Path(__file__).resolve().parents[1]
TABLE = "bronze.behavior_events"
SUBJECT = "commerce.behavior.v1-value"
REPORT = re.compile(r"^acked=(\d+) failed=(\d+)$", re.MULTILINE)


@dataclass(frozen=True, slots=True)
class LoadgenResult:
    exit_code: int
    acked: int
    failed: int
    output: str


@dataclass(frozen=True, slots=True)
class Stack:
    env: Mapping[str, str]

    @classmethod
    def from_env(cls) -> "Stack":
        return cls(dict(os.environ))

    def loadgen(
        self, count: int, seed: int, ids_file: Path | None = None, kafka_user: str = "loadgen"
    ) -> LoadgenResult:
        """loadgen 명령을 실행하고 출력의 결과 줄을 읽는다."""
        env = self.env
        password = env[f"KAFKA_{kafka_user.upper()}_PASSWORD"]
        command = ["uv", "run", "--quiet", "python", "-m", "tidelake_loadgen"]
        command += ["--count", str(count), "--seed", str(seed)]
        if ids_file is not None:
            command += ["--ids-file", str(ids_file)]
        done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령과 숫자 인자만 넘긴다
            command,
            cwd=ROOT / "repos" / "loadgen",
            capture_output=True,
            text=True,
            check=False,
            env={
                **env,
                "KAFKA_USER": kafka_user,
                "KAFKA_PASSWORD": password,
                "SCHEMA_REGISTRY_USER": "loadgen",
                "SCHEMA_REGISTRY_PASSWORD": env["SCHEMA_REGISTRY_LOADGEN_PASSWORD"],
                "SCHEMA_REGISTRY_CA_FILE": env["LOCAL_CA_FILE"],
            },
        )
        found = REPORT.search(done.stdout)
        acked, failed = (int(found[1]), int(found[2])) if found else (-1, -1)
        return LoadgenResult(done.returncode, acked, failed, done.stdout + done.stderr)

    def bronze_event_ids(self) -> list[str]:
        """bronze 테이블의 event_id 전부. 테이블이 아직 없으면 빈 목록이다."""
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
            **storage,
        )
        try:
            table = catalog.load_table(TABLE)
        except (NoSuchTableError, NoSuchNamespaceError):
            return []
        # 카탈로그는 클러스터 안의 S3 주소를 알려 준다. 호스트에서는 호스트용 주소로 읽는다.
        table.io = load_file_io(properties=storage, location=table.metadata_location)
        ids = table.scan(selected_fields=("event_id",)).to_arrow().column("event_id").to_pylist()
        return [str(value) for value in ids]

    def wait_for_bronze(self, wanted: set[str], timeout_seconds: float) -> tuple[list[str], float]:
        """wanted가 모두 bronze에 보일 때까지 기다린다. 읽은 목록과 걸린 시간을 돌려준다."""
        started = time.monotonic()
        while True:
            ids = self.bronze_event_ids()
            elapsed = time.monotonic() - started
            if wanted <= set(ids) or elapsed >= timeout_seconds:
                return ids, elapsed
            time.sleep(3)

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
