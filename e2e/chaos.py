"""띄워 둔 로컬 클러스터에서 Pod를 지워 장애를 흉내 내는 도구. 판정은 테스트가 한다.

선언을 바꾸지 않는다. 지운 스트리밍 잡의 Pod는 Flink 오퍼레이터와 JobManager가, 변경 수집
커넥터(Connect)의 Pod는 Strimzi 오퍼레이터가 다시 만든다.
kubeconfig는 infra의 scripts/up.sh가 쓴 접속 정보의 KUBECONFIG로 받는다.
"""

import subprocess
import time
from collections.abc import Mapping
from typing import Literal

NAMESPACE = "flink"
Component = Literal["jobmanager", "taskmanager"]
# Flink 오퍼레이터가 Pod에 붙이는 라벨이다(로컬 클러스터에서 확인: app=<잡>, component=<역할>).
READY_PODS = (
    "jsonpath={range .items[*]}{.metadata.uid} "
    '{.status.conditions[?(@.type=="Ready")].status}{"\\n"}{end}'
)
# 변경 수집 커넥터가 도는 Connect의 Pod(KafkaConnect `cdc`). Strimzi가 붙이는 라벨이다(CDCOPS-R11).
CONNECT_NAMESPACE = "kafka"
CONNECT_SELECTOR = "strimzi.io/cluster=cdc,strimzi.io/kind=KafkaConnect"


def kubectl(env: Mapping[str, str], *args: str, namespace: str = NAMESPACE) -> str:
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령과 잡 이름만 넘긴다
        ["kubectl", "--namespace", namespace, *args],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
        env={**env, "KUBECONFIG": env["KUBECONFIG"]},
    )
    if done.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)} 실패: {done.stderr.strip()}")
    return done.stdout


def selector(job: str, component: Component) -> str:
    return f"app={job},component={component}"


def ready_pods_in(env: Mapping[str, str], namespace: str, labels: str) -> set[str]:
    """선택자에 맞는 준비된 Pod의 고유 번호. Pod가 다시 만들어지면 번호가 바뀐다."""
    listed = kubectl(
        env, "get", "pods", "--selector", labels, "--output", READY_PODS, namespace=namespace
    )
    pairs = [line.split() for line in listed.splitlines() if line.strip()]
    return {pair[0] for pair in pairs if pair[1:] == ["True"]}


def ready_pods(env: Mapping[str, str], job: str, component: Component) -> set[str]:
    """스트리밍 잡의 역할별 준비된 Pod의 고유 번호."""
    return ready_pods_in(env, NAMESPACE, selector(job, component))


def kill_pods(env: Mapping[str, str], namespace: str, labels: str) -> None:
    """Pod를 정상 종료를 기다리지 않고 바로 지운다."""
    kubectl(
        env, "delete", "pods", "--selector", labels,
        "--grace-period=0", "--force", "--wait=false", namespace=namespace,
    )  # fmt: skip


def kill(env: Mapping[str, str], job: str, component: Component) -> None:
    kill_pods(env, NAMESPACE, selector(job, component))


def wait_pods_replaced(
    env: Mapping[str, str], namespace: str, labels: str, old: set[str], timeout_seconds: float
) -> float:
    """옛 Pod가 모두 사라지고 새 Pod가 준비될 때까지 기다려, 걸린 시간(초)을 돌려준다."""
    started = time.monotonic()
    while True:
        now = ready_pods_in(env, namespace, labels)
        elapsed = time.monotonic() - started
        if now and not now & old:
            return elapsed
        if elapsed >= timeout_seconds:
            raise TimeoutError(f"{namespace}/{labels}가 {timeout_seconds}초 안에 다시 뜨지 않았다")
        time.sleep(2)


def wait_replaced(
    env: Mapping[str, str], job: str, component: Component, old: set[str], timeout_seconds: float
) -> float:
    return wait_pods_replaced(env, NAMESPACE, selector(job, component), old, timeout_seconds)


def job_state(env: Mapping[str, str], job: str) -> str:
    return kubectl(
        env, "get", "flinkdeployment", job, "--output", "jsonpath={.status.jobStatus.state}"
    )


def wait_running(env: Mapping[str, str], job: str, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while job_state(env, job) != "RUNNING":
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{job}이 {timeout_seconds}초 안에 실행 중이 되지 않았다")
        time.sleep(3)
