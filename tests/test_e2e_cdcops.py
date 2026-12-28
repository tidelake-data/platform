"""CDC 견고성 e2e가 쓰는 순수 로직(e2e/cdcops.py)의 검증. 스택 없이 돈다."""

import json

import pytest

from e2e.cdcops import ConnectorStatus, expected_reasons, parse_connector, parse_sent


def connector(state: str | None, tasks: list[str], restarts: int | None = None) -> str:
    status: dict[str, object] = {
        "connectorStatus": {
            "connector": {"state": state},
            "tasks": [{"id": i, "state": s} for i, s in enumerate(tasks)],
        }
    }
    if restarts is not None:
        status["autoRestart"] = {"count": restarts}
    return json.dumps({"spec": {"state": "stopped"}, "status": status})


def test_parse_connector_reads_the_declared_state_tasks_and_restarts() -> None:
    found = parse_connector(connector("RUNNING", ["RUNNING", "FAILED"], restarts=2))

    assert found == ConnectorStatus(
        declared="stopped", connector="RUNNING", tasks=("RUNNING", "FAILED"), auto_restarts=2
    )


def test_parse_connector_without_status_is_declared_running_with_nothing_reported() -> None:
    found = parse_connector(json.dumps({"spec": {}}))

    assert found == ConnectorStatus(declared="running", connector=None, tasks=(), auto_restarts=0)


@pytest.mark.parametrize(
    ("state", "tasks", "running"),
    [
        ("RUNNING", ["RUNNING"], True),
        ("RUNNING", ["RUNNING", "FAILED"], False),
        ("RUNNING", [], False),
        ("STOPPED", [], False),
        (None, ["RUNNING"], False),
    ],
)
def test_a_connector_runs_only_when_it_and_every_task_run(
    state: str | None, tasks: list[str], running: bool
) -> None:
    assert parse_connector(connector(state, tasks)).running is running


def test_parse_sent_reads_the_result_line() -> None:
    found = parse_sent(0, "INFO sending\nacked=20 failed=0\n")

    assert (found.exit_code, found.acked, found.failed) == (0, 20, 0)


def test_parse_sent_without_a_result_line_is_negative() -> None:
    found = parse_sent(1, "boom")

    assert (found.acked, found.failed) == (-1, -1)


def test_expected_reasons_leave_out_reasons_with_no_record() -> None:
    """기대 파일의 사유별 건수 가운데 0건인 사유는 격리 토픽에 나타나지 않으므로 뺀다."""
    expected = {"quarantined": {"UNDECODABLE": 5, "UNKNOWN_OP": 0, "MISSING_POSITION": 5}}

    assert expected_reasons(expected) == {"UNDECODABLE": 5, "MISSING_POSITION": 5}
