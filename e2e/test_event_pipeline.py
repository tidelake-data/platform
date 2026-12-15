"""이벤트가 생성기에서 bronze까지 끝에서 끝으로 흐르는지 검증한다.

    uv run pytest -m e2e --no-cov e2e

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다.
"""

import collections
import json
import os
import time
from pathlib import Path

import pytest

from e2e.stack import ROOT, SUBJECT, Stack

pytestmark = pytest.mark.e2e

COUNT = 10_000
WAIT_SECONDS = 300


def read_ids(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8").split()


def test_events_sent_from_loadgen_arrive_in_bronze_exactly_once(
    stack: Stack, seed: int, tmp_path: Path
) -> None:
    """[INGEST-R9] [BRONZE-R4] 보낸 N건이 모두 확인되고, bronze에 같은 event_id가 한 번씩 쌓인다."""
    before = stack.bronze_event_ids()
    ids_file = tmp_path / "ids.txt"

    result = stack.loadgen(COUNT, seed, ids_file)

    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (COUNT, 0)
    sent = read_ids(ids_file)
    assert len(set(sent)) == COUNT
    after, _elapsed = stack.wait_for_bronze(set(sent), WAIT_SECONDS)
    counts = collections.Counter(after)
    missing = [event_id for event_id in sent if counts[event_id] == 0]
    duplicated = [event_id for event_id in sent if counts[event_id] > 1]
    assert (len(missing), len(duplicated)) == (0, 0), (
        f"보냄 {COUNT}, 빠짐 {len(missing)}, 겹침 {len(duplicated)}"
    )
    assert len(after) - len(before) == COUNT


def test_loadgen_fails_when_any_delivery_is_refused(stack: Stack, seed: int) -> None:
    """[INGEST-R10] 쓸 권한이 없는 사용자로 실행하면 실패 건수를 내고 실패로 끝난다."""
    result = stack.loadgen(20, seed, kafka_user="streaming")

    assert result.exit_code != 0, result.output
    assert result.acked == 0
    assert result.failed == 20


def test_loadgen_sends_nothing_when_the_schema_is_not_registered(
    stack: Stack, seed: int, tmp_path: Path
) -> None:
    """[INGEST-R8] 등록된 스키마가 없으면 보내지 않고 실패하며, 스키마를 등록하지도 않는다."""
    ids_file = tmp_path / "ids.txt"
    with stack.registry() as registry:
        # 주제만 숨긴다(영구 삭제가 아니다). 이미 쌓인 메시지는 스키마 번호로 계속 읽힌다.
        assert registry.delete(f"/subjects/{SUBJECT}").status_code == 200
        try:
            result = stack.loadgen(10, seed, ids_file)
            still_missing = registry.get(f"/subjects/{SUBJECT}/versions/latest").status_code
        finally:
            stack.register_schemas()
        restored = registry.get(f"/subjects/{SUBJECT}/versions/latest").status_code

    assert result.exit_code != 0, result.output
    assert (result.acked, result.failed) == (0, 0)
    assert read_ids(ids_file) == []
    assert still_missing == 404
    assert restored == 200


def test_throughput_baseline_is_measured_and_recorded(
    stack: Stack, seed: int, tmp_path: Path
) -> None:
    """[BRONZE-R5] N건을 보내 bronze에 모두 쌓일 때까지의 시간과 초당 건수를 재서 남긴다."""
    count = int(os.environ.get("E2E_THROUGHPUT_COUNT", "100000"))
    ids_file = tmp_path / "ids.txt"
    started = time.monotonic()

    result = stack.loadgen(count, seed + 1, ids_file)
    sent_seconds = time.monotonic() - started
    assert (result.exit_code, result.acked) == (0, count), result.output
    after, _waited = stack.wait_for_bronze(set(read_ids(ids_file)), WAIT_SECONDS * 2)
    total_seconds = time.monotonic() - started

    assert set(read_ids(ids_file)) <= set(after), "제한 시간 안에 다 쌓이지 않았다"
    record = {
        "events": count,
        "send_seconds": round(sent_seconds, 2),
        "end_to_end_seconds": round(total_seconds, 2),
        "events_per_second": round(count / total_seconds, 1),
    }
    results = ROOT / "e2e" / "results"
    results.mkdir(exist_ok=True)
    (results / "throughput.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    print(f"\n[e2e] 처리량 기준선: {json.dumps(record)}")
    # 목표 수치는 없다(첫 기준선). 값이 재졌는지만 본다.
    assert record["events_per_second"] > 0
