"""끝에서 끝 검증의 공통 준비."""

import os
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING

import pytest

from e2e.gold import spark_session
from e2e.stack import Stack

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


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


@pytest.fixture(scope="session")
def spark(stack: Stack, tmp_path_factory: pytest.TempPathFactory) -> Iterator["SparkSession"]:
    """Iceberg gold를 읽는 Spark. 띄우는 데 오래 걸려 한 번만 만든다."""
    session = spark_session(stack.env, tmp_path_factory.mktemp("spark"))
    yield session
    session.stop()
