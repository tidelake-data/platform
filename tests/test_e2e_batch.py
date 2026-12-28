"""batch e2e가 쓰는 순수 로직(e2e/batch.py)의 검증. 스택 없이 돈다."""

import datetime as dt
import json
from pathlib import Path

import pytest

from e2e.batch import (
    BATCH,
    DATA,
    EQUALITY_DELETES,
    POSITION_DELETES,
    JobRun,
    airflow_env,
    day_range,
    days_arguments,
    delete_problems,
    job_command,
    millis,
    parse_results,
    run_state,
)

UTC = dt.UTC


def test_parse_results_reads_one_line_per_table_and_skips_logs() -> None:
    stdout = (
        "INFO starting\n"
        "job=rebuild_gold mode=verify table=gold.a input=10 output=4 differing=0 "
        "previous_snapshot=None\n"
        "job=compact_table table=silver.products data_files_before=12 data_files_after=1\n"
    )

    found = parse_results(stdout)

    assert found[0]["differing"] == "0"
    assert found[0]["previous_snapshot"] == "None"
    assert found[1] == {
        "job": "compact_table",
        "table": "silver.products",
        "data_files_before": "12",
        "data_files_after": "1",
    }


def test_job_run_values_index_a_field_by_table() -> None:
    lines = "job=j table=t1 differing=0\njob=j table=t2 differing=3\n"
    run = JobRun(0, parse_results(lines), "", 1.0)

    assert run.values("differing") == {"t1": "0", "t2": "3"}


def test_job_command_runs_the_job_module() -> None:
    found = job_command("merge_cdc", ["--table", "orders", "--mode", "verify"])

    assert found == [
        "uv", "run", "--quiet", "python", "-m", "tidelake_batch.jobs.merge_cdc",
        "--table", "orders", "--mode", "verify",
    ]  # fmt: skip


def at(day: int, hour: int, minute: int) -> dt.datetime:
    return dt.datetime(2026, 12, day, hour, minute, tzinfo=UTC)


@pytest.mark.parametrize(
    ("now", "start", "end"),
    [
        (at(27, 12, 0), dt.date(2026, 12, 27), dt.date(2026, 12, 28)),
        # 자정 직후: 30분 전의 늦은 이벤트가 어제에 든다.
        (at(27, 0, 20), dt.date(2026, 12, 26), dt.date(2026, 12, 28)),
        # 자정 직전: 4분 앞의 발생 시각이 내일에 든다.
        (at(27, 23, 55), dt.date(2026, 12, 27), dt.date(2026, 12, 29)),
    ],
)
def test_batch_r8_day_range_covers_late_and_ahead_events(
    now: dt.datetime, start: dt.date, end: dt.date
) -> None:
    """[BATCH-R8] 재처리 구간은 이번 실행의 이벤트가 걸칠 수 있는 UTC 날짜를 모두 덮는다."""
    assert day_range(now) == (start, end)


def test_day_range_uses_utc_for_an_aware_local_time() -> None:
    seoul = dt.timezone(dt.timedelta(hours=9))

    assert day_range(dt.datetime(2026, 12, 28, 8, 0, tzinfo=seoul))[0] == dt.date(2026, 12, 27)


def test_days_arguments_and_millis() -> None:
    day = dt.date(2026, 12, 27)

    assert days_arguments(day, day + dt.timedelta(days=1), "verify") == [
        "--start", "2026-12-27", "--end", "2026-12-28", "--mode", "verify",
    ]  # fmt: skip
    assert millis(day) == 1_798_329_600_000


def test_batch_r12_no_problem_when_equality_deletes_are_not_newer_than_any_data_file() -> None:
    """[BATCH-R12] 동등 삭제의 순번이 어떤 데이터 파일보다 크지 않으면 적용될 삭제가 없다."""
    entries = [(DATA, 7), (DATA, 9), (EQUALITY_DELETES, 7), (EQUALITY_DELETES, 3)]

    assert delete_problems(entries) == ""


def test_batch_r12_position_deletes_and_newer_equality_deletes_are_problems() -> None:
    """[BATCH-R12] 위치 삭제가 남았거나 데이터 파일보다 새로운 동등 삭제가 있으면 문제다."""
    entries = [(DATA, 5), (DATA, 9), (POSITION_DELETES, 9), (EQUALITY_DELETES, 6)]

    found = delete_problems(entries)

    assert "위치 삭제 파일 1개" in found
    assert "적용되는 동등 삭제 1개" in found


def test_airflow_env_points_at_the_batch_dags(tmp_path: Path) -> None:
    found = airflow_env({"PATH": "/bin"}, tmp_path)

    assert found["AIRFLOW_HOME"] == str(tmp_path)
    assert found["AIRFLOW__CORE__DAGS_FOLDER"] == str(BATCH / "dags")
    assert (found["AIRFLOW__CORE__LOAD_EXAMPLES"], found["PATH"]) == ("False", "/bin")


def test_run_state_picks_the_run_of_the_logical_day() -> None:
    listed = json.dumps(
        [
            {"dag_id": "d", "state": "failed", "logical_date": "2026-12-27T00:00:00+00:00"},
            {"dag_id": "d", "state": "success", "logical_date": "2026-12-28T00:00:00+00:00"},
        ]
    )

    assert run_state(listed, dt.date(2026, 12, 28)) == "success"
    assert run_state(listed, dt.date(2026, 12, 29)) is None


def test_run_state_falls_back_to_run_after_when_there_is_no_logical_date() -> None:
    listed = json.dumps([{"state": "running", "logical_date": None, "run_after": "2026-12-28"}])

    assert run_state(listed, dt.date(2026, 12, 28)) == "running"
