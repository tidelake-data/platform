"""결함을 섞어 보낸 이벤트가 silver와 격리 토픽에 기대한 대로 나뉘는지 끝에서 끝으로 검증한다.

    uv run pytest -m e2e --no-cov e2e

infra의 scripts/up.sh로 스택을 띄우고 접속 정보를 환경변수로 올린 뒤 실행한다.
"""

import collections
import json
from pathlib import Path

import pytest

from e2e.stack import SILVER, Faults, Stack

pytestmark = pytest.mark.e2e

COUNT = 10_000
# bronze의 커밋, 새 스냅숏 확인, silver의 커밋을 모두 거친다.
WAIT_SECONDS = 420


def test_faulty_events_split_into_silver_and_quarantine_as_expected(
    stack: Stack, seed: int, tmp_path: Path
) -> None:
    """[SILVER-R8] 결함을 섞은 N건의 silver event_id와 사유별 격리 건수가 기대 결과와 같다."""
    expect_file = tmp_path / "expected.json"
    faults = Faults(
        expect_file, duplicate=0.05, out_of_order=0.1, violation=0.02, undecodable=0.001
    )
    # 앞선 테스트의 이벤트를 silver 잡이 아직 처리하는 중일 수 있다. 멈춘 뒤의 값을 기준으로 삼는다.
    silver_before = set(stack.settled_event_ids(SILVER, WAIT_SECONDS))
    mark = stack.dlq_mark()

    result = stack.loadgen(COUNT, seed, faults=faults)

    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert result.exit_code == 0, result.output
    assert (result.acked, result.failed) == (expected["sent"], 0)
    wanted = set(expected["silver_event_ids"])
    silver_after, _elapsed = stack.wait_for(SILVER, wanted, WAIT_SECONDS)
    counts = collections.Counter(silver_after)
    missing = [event_id for event_id in wanted if counts[event_id] == 0]
    repeated = [event_id for event_id in wanted if counts[event_id] > 1]
    assert (len(missing), len(repeated)) == (0, 0), (
        f"silver에 있어야 할 {len(wanted)}건 중 빠짐 {len(missing)}, 겹침 {len(repeated)}"
    )
    # 이번 실행에서 silver에 새로 생긴 것은 기대한 것뿐이다(격리될 이벤트가 새지 않았다).
    assert set(silver_after) - silver_before == wanted

    quarantined = stack.quarantined_since(mark, sum(expected["quarantined"].values()), WAIT_SECONDS)
    by_reason = collections.Counter(item.reason for item in quarantined)
    assert dict(by_reason) == expected["quarantined"]
    jobs = {item.reason: item.job for item in quarantined}
    assert jobs.pop("UNDECODABLE") == "bronze-behavior"
    assert set(jobs.values()) == {"silver-behavior"}
