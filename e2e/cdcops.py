"""CDC 경로의 견고성 검증(변경 015)이 상황을 만들고 상태를 읽는 도구. 판정은 테스트가 한다.

- 결함 레코드 주입과 원천 컬럼 추가·삭제는 loadgen의 명령을 부른다(옵션은 loadgen의 README).
- 커넥터의 상태는 Strimzi의 `KafkaConnector` 상태에서 읽는다(kubectl, 읽기만).
- 커넥터를 멈추고 다시 돌리는 것은 infra의 `scripts/up.sh`에 `CDC_CONNECTOR_STATE`를 주어 선언으로
  바꾼다. kubectl로 상태를 고치지 않는다(design 015 "커넥터를 멈추는 방법").
"""

import contextlib
import json
import re
import subprocess
import threading
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from e2e import chaos
from e2e.cdc import commerce_env
from e2e.stack import ROOT

CONNECTOR = "commerce"
SENT = re.compile(r"^acked=(\d+) failed=(\d+)$", re.MULTILINE)
ConnectorState = Literal["running", "stopped"]
WATCH_SECONDS = 5


@dataclass(frozen=True, slots=True)
class ConnectorStatus:
    """커넥터의 선언된 상태, Connect가 알려 준 커넥터와 태스크의 상태, 자동 재시작 횟수."""

    declared: str
    connector: str | None
    tasks: tuple[str, ...]
    auto_restarts: int

    @property
    def running(self) -> bool:
        """커넥터와 모든 태스크가 RUNNING이다. 태스크가 하나도 없으면 도는 것이 아니다."""
        return self.connector == "RUNNING" and bool(self.tasks) and set(self.tasks) == {"RUNNING"}


@dataclass(frozen=True, slots=True)
class Injected:
    exit_code: int
    acked: int
    failed: int
    output: str


def parse_connector(text: str) -> ConnectorStatus:
    """`kubectl get kafkaconnector -o json`의 출력. 상태가 아직 없으면 빈 값으로 읽는다."""
    found: Any = json.loads(text)
    spec, status = found.get("spec", {}), found.get("status", {})
    connector = status.get("connectorStatus", {})
    return ConnectorStatus(
        # spec.state를 적지 않으면 Strimzi는 running으로 다룬다.
        declared=str(spec.get("state", "running")),
        connector=connector.get("connector", {}).get("state"),
        tasks=tuple(str(task["state"]) for task in connector.get("tasks", [])),
        auto_restarts=int(status.get("autoRestart", {}).get("count", 0)),
    )


def connector_status(env: Mapping[str, str]) -> ConnectorStatus:
    listed = chaos.kubectl(
        env, "get", "kafkaconnector", CONNECTOR, "--output", "json",
        namespace=chaos.CONNECT_NAMESPACE,
    )  # fmt: skip
    return parse_connector(listed)


@dataclass(slots=True)
class ConnectorWatch:
    """배경에서 5초마다 커넥터의 상태를 적는다. 상황을 만드는 동안 태스크가 실패했는지 보려고 쓴다.

    오퍼레이터가 상태를 고치는 주기만큼 늦게 보인다. 실패 뒤 자동 재시작한 것은 재시작 횟수로 본다.
    """

    env: Mapping[str, str]
    samples: list[ConnectorStatus] = field(default_factory=list)
    _stop: threading.Event = field(default_factory=threading.Event)
    _thread: threading.Thread | None = None

    def start(self) -> "ConnectorWatch":
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def _run(self) -> None:
        while not self._stop.is_set():
            # 한 번 못 읽은 것은 건너뛴다. 판정은 읽은 표본으로 한다.
            with contextlib.suppress(RuntimeError):
                self.samples.append(connector_status(self.env))
            self._stop.wait(WATCH_SECONDS)

    def stop(self) -> list[ConnectorStatus]:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        return list(self.samples)


def parse_sent(exit_code: int, output: str) -> Injected:
    found = SENT.search(output)
    acked, failed = (int(found[1]), int(found[2])) if found else (-1, -1)
    return Injected(exit_code, acked, failed, output)


def inject_faults(env: Mapping[str, str], count: int, seed: int, expect_file: Path) -> Injected:
    """결함 주입 계정(cdc-fault)으로 CDC 토픽 셋에 결함 레코드를 넣는다."""
    command = ["uv", "run", "--quiet", "python", "-m", "tidelake_loadgen.commerce.faults"]
    command += ["--count", str(count), "--seed", str(seed), "--expect-file", str(expect_file)]
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령과 숫자·경로 인자만 넘긴다
        command,
        cwd=ROOT / "repos" / "loadgen",
        capture_output=True,
        text=True,
        check=False,
        env={
            **env,
            "SCHEMA_REGISTRY_USER": "loadgen",
            "SCHEMA_REGISTRY_PASSWORD": env["SCHEMA_REGISTRY_LOADGEN_PASSWORD"],
            "SCHEMA_REGISTRY_CA_FILE": env["LOCAL_CA_FILE"],
        },
    )
    return parse_sent(done.returncode, done.stdout + done.stderr)


def expected_reasons(expected: Mapping[str, Any]) -> dict[str, int]:
    """[CDCOPS-R5] 결함 기대 파일의 사유별 건수에서 0건인 사유를 뺀 것."""
    return {str(reason): int(count) for reason, count in expected["quarantined"].items() if count}


def change_column(
    env: Mapping[str, str], action: Literal["add", "drop"], table: str, column: str
) -> tuple[int, str]:
    """[CDCOPS-R6] migrator 계정으로 원천 테이블에 계약 밖의 text 컬럼을 더하거나 지운다."""
    command = ["uv", "run", "--quiet", "python", "-m", "tidelake_loadgen.commerce.schema"]
    command += [action, "--table", table, "--column", column]
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령과 테이블·컬럼 이름만 넘긴다
        command,
        cwd=ROOT / "repos" / "loadgen",
        capture_output=True,
        text=True,
        check=False,
        env=commerce_env(env),
    )
    return done.returncode, done.stdout + done.stderr


def start_connector_state(env: Mapping[str, str], state: ConnectorState) -> "subprocess.Popen[str]":
    """[CDCOPS-R10] infra의 up.sh를 다시 실행해 커넥터의 선언된 상태를 바꾼다(배경에서).

    up.sh는 다시 실행해도 결과가 같고(INFRA-R3), 루트 Application의 매개변수만 바뀐다.
    """
    return subprocess.Popen(  # noqa: S603  # infra 레포의 고정된 스크립트와 정해진 값만 넘긴다
        [str(ROOT / "repos" / "infra" / "scripts" / "up.sh")],
        cwd=ROOT / "repos" / "infra",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env={**env, "CDC_CONNECTOR_STATE": state},
    )
