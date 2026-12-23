"""처리 능력보다 빠르게 들어오거나 하류가 멈춰도 결과가 틀리지 않는지 끝에서 끝으로 검증한다.

    uv run pytest -m "e2e and backpressure" --no-cov e2e

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다(KUBECONFIG,
GRAFANA_URL 포함). 밀린 건수, 역압 비율, 따라잡은 시간은 e2e/results/backpressure.json에 남긴다.
"""

import collections
import json
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from e2e import chaos, metrics
from e2e.gold import Rows, gold_tables, settled_iceberg, wait_for_rows, wanted_rows
from e2e.stack import BRONZE, ROOT, SILVER, Faults, Quarantined, Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = [pytest.mark.e2e, pytest.mark.backpressure]

JOBS = ("bronze-behavior", "silver-behavior", "gold-behavior")
# 속도 제한 없이 보낸다. loadgen의 발생 시각 폭 한도 안에서 보낼 수 있는 가장 큰 건수다.
OVERLOAD_COUNT = 100_000
# 밀린 양을 다 처리할 때까지 기다리는 한도.
CATCH_UP_SECONDS = 1800
POLL_SECONDS = 5
RESULTS = ROOT / "e2e" / "results" / "backpressure.json"
# 하류 정지 검증은 복구 검증과 같은 속도로 보낸다(초당 250건으로 120초).
STALL_COUNT = 30_000
STALL_RATE = 250
STALL_AFTER_SECONDS = 30
CLICKHOUSE_NAMESPACE = "clickhouse"
CLICKHOUSE_SELECTOR = "clickhouse.altinity.com/chi=tidelake"
REPLACE_TIMEOUT_SECONDS = 300


@dataclass(frozen=True, slots=True)
class Overload:
    """과부하 한 번의 결과. 세 테스트가 같은 실행을 나눠 본다."""

    sent: int
    expected: dict[str, Any]
    max_lag: float
    final_lag: float | None
    restarts_before: dict[str, float]
    restarts_after: dict[str, float]
    pods_before: dict[str, set[str]]
    pods_after: dict[str, set[str]]
    bronze_new: collections.Counter[str]
    silver_new: collections.Counter[str]
    quarantined: list[Quarantined]
    gold_wanted: dict[str, Rows]
    gold_found: dict[str, tuple[Rows, Rows]]


def job_pods(stack: Stack) -> dict[str, set[str]]:
    """잡마다 준비된 Pod의 고유 번호. Pod가 다시 만들어지면 바뀐다."""
    return {
        job: chaos.ready_pods(stack.env, job, "jobmanager")
        | chaos.ready_pods(stack.env, job, "taskmanager")
        for job in JOBS
    }


def record(name: str, values: dict[str, Any]) -> None:
    RESULTS.parent.mkdir(exist_ok=True)
    known = json.loads(RESULTS.read_text(encoding="utf-8")) if RESULTS.exists() else {}
    known[name] = values
    RESULTS.write_text(json.dumps(known, indent=2, sort_keys=True) + "\n", encoding="utf-8")


@pytest.fixture(scope="module")
def overload(
    stack: Stack, spark: "SparkSession", tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Overload]:
    """결함을 섞은 이벤트를 속도 제한 없이 보내고, 다 따라잡은 뒤의 상태를 모은다."""
    for job in JOBS:
        chaos.wait_running(stack.env, job, REPLACE_TIMEOUT_SECONDS)
    expect_file = tmp_path_factory.mktemp("overload") / "expected.json"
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
    # gold가 멈췄으면 그 앞의 bronze와 silver도 멈춘 것이다.
    gold_before = settled_iceberg(stack.env, spark, tables)
    bronze_before = collections.Counter(stack.event_ids(BRONZE))
    silver_before = collections.Counter(stack.event_ids(SILVER))
    mark = stack.dlq_mark()
    restarts_before = metrics.by_job(stack.env, metrics.RESTARTS)
    pods_before = job_pods(stack)

    sampler = metrics.Sampler(stack.env).start()
    started = time.monotonic()
    result = stack.loadgen(OVERLOAD_COUNT, time.time_ns() % 2**31, faults=faults)
    send_seconds = time.monotonic() - started

    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (expected["sent"], 0)
    silver_wanted = set(expected["silver_event_ids"])
    silver_started = time.monotonic()
    silver_after, _ = stack.wait_for(SILVER, silver_wanted, CATCH_UP_SECONDS)
    silver_seconds = time.monotonic() - silver_started
    gold_wanted = wanted_rows(tables, gold_before, expected["gold"])
    gold_started = time.monotonic()
    gold_found = wait_for_rows(stack.env, spark, tables, gold_wanted)
    gold_seconds = time.monotonic() - gold_started
    # 밀린 건수의 지표는 수집 주기만큼 늦다. 결과가 다 나온 뒤에도 0이 보일 때까지 표본을 더 모은다.
    deadline = time.monotonic() + CATCH_UP_SECONDS
    while sampler.lag_cleared_after(send_seconds) is None and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
    samples = sampler.stop()
    final_lag = samples[-1].lag if samples else None
    total = sum(expected["quarantined"].values())
    quarantined = stack.quarantined_since(mark, total, CATCH_UP_SECONDS)

    record(
        "overload",
        {
            "count": expected["sent"],
            "send_seconds": round(send_seconds, 1),
            "max_lag": sampler.max_lag,
            "lag_cleared_seconds_after_send": sampler.lag_cleared_after(send_seconds),
            "silver_seconds_after_send": round(silver_seconds, 1),
            "gold_seconds_after_silver": round(gold_seconds, 1),
            "max_backpressure_ratio": {k: round(v, 3) for k, v in sampler.max_backpressure.items()},
            "samples": len(samples),
        },
    )
    yield Overload(
        sent=expected["sent"],
        expected=expected,
        max_lag=sampler.max_lag,
        final_lag=final_lag,
        restarts_before=restarts_before,
        restarts_after=metrics.by_job(stack.env, metrics.RESTARTS),
        pods_before=pods_before,
        pods_after=job_pods(stack),
        bronze_new=collections.Counter(stack.event_ids(BRONZE)) - bronze_before,
        silver_new=collections.Counter(silver_after) - silver_before,
        quarantined=quarantined,
        gold_wanted=gold_wanted,
        gold_found=gold_found,
    )


def assert_job_held(overload: Overload, job: str) -> None:
    """잡이 밀리는 동안 다시 시작하지 않았다. Flink의 재시작 횟수와 Pod가 모두 그대로다."""
    assert overload.max_lag > 0, "밀림이 생기지 않았다. 과부하가 아니었다"
    assert overload.restarts_after[job] == overload.restarts_before[job]
    assert overload.pods_after[job] == overload.pods_before[job]


def test_bronze_holds_and_catches_up_when_events_arrive_faster_than_it_processes(
    overload: Overload,
) -> None:
    """[BRONZE-R9] 처리 능력보다 빠르게 들어와도 bronze 잡은 재시작하지 않고 건수가 같다."""
    assert_job_held(overload, "bronze-behavior")
    assert overload.final_lag == 0
    # 풀 수 없는 메시지는 bronze에 들어가지 않고 격리된다.
    undecodable = overload.expected["quarantined"].get("UNDECODABLE", 0)
    assert sum(overload.bronze_new.values()) == overload.sent - undecodable


def test_silver_holds_and_matches_the_expected_result_after_catching_up(
    overload: Overload,
) -> None:
    """[SILVER-R12] 같은 조건에서 silver 잡은 재시작하지 않고, 결과가 기대 결과와 같다."""
    assert_job_held(overload, "silver-behavior")
    wanted = set(overload.expected["silver_event_ids"])
    assert set(overload.silver_new) == wanted
    assert [event_id for event_id, count in overload.silver_new.items() if count > 1] == []
    by_reason = collections.Counter(item.reason for item in overload.quarantined)
    assert dict(by_reason) == overload.expected["quarantined"]


def test_gold_holds_and_matches_the_expected_result_after_catching_up(
    overload: Overload,
) -> None:
    """[GOLD-R15] 같은 조건에서 gold 잡은 재시작하지 않고, 두 저장소의 값이 기대 결과와 같다."""
    assert_job_held(overload, "gold-behavior")
    for name, wanted in overload.gold_wanted.items():
        iceberg, clickhouse = overload.gold_found[name]
        assert iceberg == wanted, f"Iceberg {name}"
        assert clickhouse == wanted, f"ClickHouse {name}"


def clickhouse_pods(stack: Stack) -> set[str]:
    listed = chaos.kubectl(
        stack.env, "get", "pods", "--namespace", CLICKHOUSE_NAMESPACE,
        "--selector", CLICKHOUSE_SELECTOR, "--output", chaos.READY_PODS,
    )  # fmt: skip
    pairs = [line.split() for line in listed.splitlines() if line.strip()]
    return {pair[0] for pair in pairs if pair[1:] == ["True"]}


def test_gold_matches_the_expected_result_when_clickhouse_goes_down_and_returns(
    stack: Stack, spark: "SparkSession", seed: int, tmp_path: Path
) -> None:
    """[GOLD-R16] 보내는 도중에 ClickHouse가 내려갔다 돌아와도 gold 값이 기대 결과와 같다."""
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
    old = clickhouse_pods(stack)
    assert old, "ClickHouse가 준비돼 있지 않다"

    running = stack.start_loadgen(STALL_COUNT, seed, faults=faults, rate=STALL_RATE)
    time.sleep(STALL_AFTER_SECONDS)
    assert running.sending, "ClickHouse를 지우기 전에 보내기가 끝났다"
    chaos.kubectl(
        stack.env, "delete", "pods", "--namespace", CLICKHOUSE_NAMESPACE,
        "--selector", CLICKHOUSE_SELECTOR, "--grace-period=0", "--force", "--wait=false",
    )  # fmt: skip
    started = time.monotonic()
    while not (now := clickhouse_pods(stack)) or now & old:
        assert time.monotonic() - started < REPLACE_TIMEOUT_SECONDS, "ClickHouse가 돌아오지 않았다"
        time.sleep(POLL_SECONDS)
    down_seconds = time.monotonic() - started
    result = running.finish()

    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (expected["sent"], 0)
    wanted = wanted_rows(tables, before, expected["gold"])
    found = wait_for_rows(stack.env, spark, tables, wanted)
    record("clickhouse_stall", {"count": STALL_COUNT, "down_seconds": round(down_seconds, 1)})
    for table in tables:
        iceberg, clickhouse = found[table.name]
        assert iceberg == wanted[table.name], f"Iceberg {table.name}"
        assert clickhouse == wanted[table.name], f"ClickHouse {table.name}"
    chaos.wait_running(stack.env, "gold-behavior", REPLACE_TIMEOUT_SECONDS)
