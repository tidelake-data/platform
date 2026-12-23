"""보내는 도중에 잡의 Pod를 지워도 결과가 틀리지 않는지 끝에서 끝으로 검증한다.

    uv run pytest -m "e2e and recovery" --no-cov e2e

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다(KUBECONFIG 포함).
잡마다 TaskManager를 한 번, JobManager를 한 번 지운다. 다시 뜨는 데 걸린 시간은
e2e/results/recovery.json에 남긴다.
"""

import collections
import json
import time
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from e2e import chaos
from e2e.gold import gold_tables, settled_iceberg, wait_for_rows, wanted_rows
from e2e.stack import ROOT, SILVER, Faults, LoadgenResult, RunningLoadgen, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = [pytest.mark.e2e, pytest.mark.recovery]

JOBS = ("bronze-behavior", "silver-behavior", "gold-behavior")
# 초당 250건으로 120초 동안 보낸다. 발생 시각의 폭(4분) 안에 들고, 그 사이에 Pod 둘을 지운다.
COUNT = 30_000
RATE = 250
# 체크포인트(10초)가 몇 번 지난 뒤에 지운다.
KILL_TASKMANAGER_AFTER_SECONDS = 30
# TaskManager가 다시 뜬 뒤에도 체크포인트가 한 번은 지나게 둔다.
SETTLE_SECONDS = 15
REPLACE_TIMEOUT_SECONDS = 240
WAIT_SECONDS = 600
RESULTS = ROOT / "e2e" / "results" / "recovery.json"


def record(job: str, taskmanager_seconds: float, jobmanager_seconds: float) -> None:
    RESULTS.parent.mkdir(exist_ok=True)
    known = json.loads(RESULTS.read_text(encoding="utf-8")) if RESULTS.exists() else {}
    known[job] = {
        "taskmanager_seconds": round(taskmanager_seconds, 1),
        "jobmanager_seconds": round(jobmanager_seconds, 1),
        "count": COUNT,
        "rate": RATE,
    }
    RESULTS.write_text(json.dumps(known, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def send_while_killing(stack: Stack, job: str, running: RunningLoadgen) -> LoadgenResult:
    """보내는 동안 대상 잡의 TaskManager와 JobManager를 차례로 지우고, 보내기가 끝나면 돌려준다."""
    env = stack.env
    taskmanagers = chaos.ready_pods(env, job, "taskmanager")
    jobmanagers = chaos.ready_pods(env, job, "jobmanager")
    assert taskmanagers, f"{job}의 TaskManager가 준비돼 있지 않다"
    assert jobmanagers, f"{job}의 JobManager가 준비돼 있지 않다"

    time.sleep(KILL_TASKMANAGER_AFTER_SECONDS)
    assert running.sending, "TaskManager를 지우기 전에 보내기가 끝났다"
    chaos.kill(env, job, "taskmanager")
    taskmanager_seconds = chaos.wait_replaced(
        env, job, "taskmanager", taskmanagers, REPLACE_TIMEOUT_SECONDS
    )

    time.sleep(SETTLE_SECONDS)
    assert running.sending, "JobManager를 지우기 전에 보내기가 끝났다"
    chaos.kill(env, job, "jobmanager")
    jobmanager_seconds = chaos.wait_replaced(
        env, job, "jobmanager", jobmanagers, REPLACE_TIMEOUT_SECONDS
    )

    result = running.finish()
    chaos.wait_running(env, job, REPLACE_TIMEOUT_SECONDS)
    record(job, taskmanager_seconds, jobmanager_seconds)
    return result


@pytest.fixture(autouse=True)
def every_job_is_running(stack: Stack) -> None:
    """앞선 테스트가 죽인 잡이 다 돌아온 뒤에 시작한다."""
    for job in JOBS:
        chaos.wait_running(stack.env, job, REPLACE_TIMEOUT_SECONDS)


def test_bronze_keeps_every_event_exactly_once_when_its_pods_are_killed(
    stack: Stack, seed: int, tmp_path: Path
) -> None:
    """[BRONZE-R7] 보내는 도중에 bronze 잡의 Pod가 죽어도 같은 event_id가 한 번씩 쌓인다."""
    before = stack.bronze_event_ids()
    ids_file = tmp_path / "ids.txt"

    running = stack.start_loadgen(COUNT, seed, ids_file, rate=RATE)
    result = send_while_killing(stack, "bronze-behavior", running)

    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (COUNT, 0)
    sent = ids_file.read_text(encoding="utf-8").split()
    after, _elapsed = stack.wait_for_bronze(set(sent), WAIT_SECONDS)
    counts = collections.Counter(after)
    missing = [event_id for event_id in sent if counts[event_id] == 0]
    duplicated = [event_id for event_id in sent if counts[event_id] > 1]
    assert (len(missing), len(duplicated)) == (0, 0), (
        f"보냄 {COUNT}, 빠짐 {len(missing)}, 겹침 {len(duplicated)}"
    )
    assert len(after) - len(before) == COUNT


def test_silver_matches_the_expected_result_when_its_pods_are_killed(
    stack: Stack, seed: int, tmp_path: Path
) -> None:
    """[SILVER-R10] 보내는 도중에 silver 잡의 Pod가 죽어도 silver와 격리 건수가 기대 결과와 같다."""
    expect_file = tmp_path / "expected.json"
    faults = Faults(
        expect_file, duplicate=0.05, out_of_order=0.1, violation=0.02, undecodable=0.001
    )
    silver_before = set(stack.settled_event_ids(SILVER, WAIT_SECONDS))
    mark = stack.dlq_mark()

    running = stack.start_loadgen(COUNT, seed, faults=faults, rate=RATE)
    result = send_while_killing(stack, "silver-behavior", running)

    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (expected["sent"], 0)
    wanted = set(expected["silver_event_ids"])
    silver_after, _elapsed = stack.wait_for(SILVER, wanted, WAIT_SECONDS)
    counts = collections.Counter(silver_after)
    assert wanted <= set(silver_after), f"빠짐 {len(wanted - set(silver_after))}"
    assert [event_id for event_id in wanted if counts[event_id] > 1] == []
    assert set(silver_after) - silver_before == wanted
    total = sum(expected["quarantined"].values())
    quarantined = stack.quarantined_since(mark, total, WAIT_SECONDS)
    assert collections.Counter(item.reason for item in quarantined) == expected["quarantined"]


def test_gold_matches_the_expected_result_when_its_pods_are_killed(
    stack: Stack, spark: "SparkSession", seed: int, tmp_path: Path
) -> None:
    """[GOLD-R14] 보내는 도중에 gold 잡의 Pod가 죽어도 두 저장소의 gold 값이 기대 결과와 같다."""
    expect_file = tmp_path / "expected.json"
    faults = Faults(
        expect_file,
        duplicate=0.05,
        out_of_order=0.1,
        violation=0.02,
        undecodable=0.001,
        skew=0.5,
        late=0.05,
    )
    tables = gold_tables()
    before = settled_iceberg(stack.env, spark, tables)

    running = stack.start_loadgen(COUNT, seed, faults=faults, rate=RATE)
    result = send_while_killing(stack, "gold-behavior", running)

    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (expected["sent"], 0)
    wanted = wanted_rows(tables, before, expected["gold"])
    found = wait_for_rows(stack.env, spark, tables, wanted)
    for table in tables:
        iceberg, clickhouse = found[table.name]
        assert iceberg == wanted[table.name], f"Iceberg {table.name}"
        assert clickhouse == wanted[table.name], f"ClickHouse {table.name}"
