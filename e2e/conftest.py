"""끝에서 끝 검증의 공통 준비."""

import os
import time

import pytest

from e2e.stack import Stack


@pytest.fixture(scope="session")
def stack() -> Stack:
    return Stack.from_env()


@pytest.fixture
def seed() -> int:
    """실행마다 다른 이벤트가 나오게 하는 시드. 재현하려면 E2E_SEED로 고정한다.

    같은 시드를 다시 쓰면 같은 event_id가 또 들어가 건수 비교가 어긋난다.
    """
    fixed = os.environ.get("E2E_SEED")
    return int(fixed) if fixed else time.time_ns() % 2**31
