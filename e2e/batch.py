"""batch 레포의 잡과 DAG를 호스트에서 부르고 결과를 읽는 도구. 판정은 테스트가 한다.

잡은 `repos/batch`에서 `uv run python -m tidelake_batch.jobs.<잡>`으로 부른다. 계정은 batch이고 접속
정보(CATALOG_BATCH_*, S3_BATCH_*)는 infra의 scripts/up.sh가 쓴 환경변수로 받는다(ADR-0011).
DAG는 `airflow dags test`로만 돈다. 메타데이터 DB는 테스트의 임시 폴더에 둔다(SQLite).
결과 줄의 형식은 batch의 README가 원본이다.
"""

import datetime as dt
import json
import subprocess
import time
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from e2e.gold import CATALOG
from e2e.stack import ROOT

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

BATCH = ROOT / "repos" / "batch"
# 잡 하나의 목표는 600초 이내다(design 016 "성능 목표"). 넘으면 멈춘 것으로 보고 끝낸다.
JOB_TIMEOUT_SECONDS = 900
# maintain_tables는 테이블 열하나를 차례로 컴팩션하고 만료한다(태스크 22개).
DAG_TIMEOUT_SECONDS = 3600
# 매니페스트 항목의 상태(Iceberg 명세): 0 EXISTING, 1 ADDED, 2 DELETED.
DELETED = 2
# 데이터 파일의 내용(Iceberg 명세): 0 데이터, 1 위치 삭제, 2 동등 삭제.
DATA, POSITION_DELETES, EQUALITY_DELETES = 0, 1, 2
# 늦은 이벤트는 10~30분 과거로, 발생 시각은 지금부터 4분 앞까지 간다(loadgen).
LATE_MARGIN = dt.timedelta(hours=1)
AHEAD_MARGIN = dt.timedelta(minutes=10)


@dataclass(frozen=True, slots=True)
class JobRun:
    exit_code: int
    results: tuple[dict[str, str], ...]
    output: str
    seconds: float

    def values(self, field: str) -> dict[str, str]:
        """테이블별 결과 값 하나."""
        return {result["table"]: result[field] for result in self.results}


def parse_results(stdout: str) -> tuple[dict[str, str], ...]:
    """잡이 테이블마다 내는 결과 줄(`job=.. table=.. 이름=값 ...`)."""
    return tuple(
        dict(token.split("=", 1) for token in line.split())
        for line in stdout.splitlines()
        if line.startswith("job=")
    )


def job_command(job: str, arguments: Sequence[str]) -> list[str]:
    return ["uv", "run", "--quiet", "python", "-m", f"tidelake_batch.jobs.{job}", *arguments]


def run_job(env: Mapping[str, str], job: str, arguments: Sequence[str]) -> JobRun:
    """batch 잡 하나를 실행해 결과 줄을 읽는다."""
    started = time.monotonic()
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 잡 이름과 날짜·테이블·모드 인자만 넘긴다
        job_command(job, arguments),
        cwd=BATCH,
        capture_output=True,
        text=True,
        check=False,
        env=dict(env),
        timeout=JOB_TIMEOUT_SECONDS,
    )
    seconds = time.monotonic() - started
    return JobRun(done.returncode, parse_results(done.stdout), done.stdout + done.stderr, seconds)


def day_range(now: dt.datetime) -> tuple[dt.date, dt.date]:
    """이번 실행의 이벤트가 걸칠 수 있는 UTC 날짜 구간 [시작, 끝). 잡은 날짜 단위만 받는다."""
    utc = now.astimezone(dt.UTC)
    return (utc - LATE_MARGIN).date(), (utc + AHEAD_MARGIN).date() + dt.timedelta(days=1)


def days_arguments(start: dt.date, end: dt.date, mode: str) -> list[str]:
    return ["--start", start.isoformat(), "--end", end.isoformat(), "--mode", mode]


def millis(day: dt.date) -> int:
    """UTC 자정의 밀리초. gold의 window_start와 비교한다."""
    return int(dt.datetime.combine(day, dt.time(), dt.UTC).timestamp() * 1000)


def delete_problems(entries: Iterable[tuple[int, int]]) -> str:
    """[BATCH-R12] 살아 있는 파일 (내용, 순번)에서 읽을 때 적용될 삭제 파일. 없으면 빈 문자열이다.

    위치 삭제는 하나도 없어야 한다. 동등 삭제는 순번이 자기보다 작은 데이터 파일에 적용되므로,
    가장 큰 동등 삭제의 순번이 가장 작은 데이터 파일의 순번보다 크지 않으면 적용될 것이 없다.
    """
    found = list(entries)
    positions = sum(content == POSITION_DELETES for content, _ in found)
    equality = [seq for content, seq in found if content == EQUALITY_DELETES]
    data = [seq for content, seq in found if content == DATA]
    problems = []
    if positions:
        problems.append(f"위치 삭제 파일 {positions}개")
    if equality and data and max(equality) > min(data):
        applied = sum(seq > min(data) for seq in equality)
        problems.append(f"데이터 파일(최소 순번 {min(data)})에 적용되는 동등 삭제 {applied}개")
    return ", ".join(problems)


def live_entries(spark: "SparkSession", table: str) -> list[tuple[int, int]]:
    """지금 스냅숏의 살아 있는 파일마다 (내용, 데이터 순번). e2e 계정으로 메타데이터만 읽는다."""
    # 이름은 batch와 계약이 정한 테이블 목록에서 온다.
    found = spark.sql(
        "SELECT data_file.content AS content, sequence_number "  # noqa: S608
        f"FROM {CATALOG}.{table}.entries WHERE status < {DELETED}"
    ).collect()
    return [(int(row["content"]), int(row["sequence_number"])) for row in found]


def contract_rows(
    spark: "SparkSession", table: str, time_column: str, start: dt.date, end: dt.date
) -> Counter[tuple[Any, ...]]:
    """[BATCH-R8] 날짜 구간의 행에서 Kafka 위치 컬럼을 뺀 값. 같은 이벤트도 위치는 다를 수 있다."""
    name = f"{CATALOG}.{table}"
    if not spark.catalog.tableExists(name):
        return Counter()
    columns = [c for c in spark.table(name).columns if not c.startswith("kafka_")]
    # 이름은 테이블의 실제 컬럼이고 날짜는 date 값이다.
    found = spark.sql(
        f"SELECT {', '.join(columns)} FROM {name} "  # noqa: S608
        f"WHERE {time_column} >= TIMESTAMP '{start.isoformat()}' "
        f"AND {time_column} < TIMESTAMP '{end.isoformat()}'"
    ).collect()
    return Counter(tuple(row) for row in found)


def airflow_env(env: Mapping[str, str], home: Path) -> dict[str, str]:
    """Airflow를 프로세스 하나로 돌리는 환경변수. 메타데이터와 로그는 home에 둔다."""
    return {
        **env,
        "AIRFLOW_HOME": str(home),
        "AIRFLOW__CORE__DAGS_FOLDER": str(BATCH / "dags"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    }


def airflow(
    env: Mapping[str, str], home: Path, *arguments: str
) -> "subprocess.CompletedProcess[str]":
    command = ["uv", "run", "--quiet", "airflow", *arguments]
    return subprocess.run(  # noqa: S603  # 테스트가 정한 Airflow 하위 명령과 DAG 이름·날짜만 넘긴다
        command,
        cwd=BATCH,
        capture_output=True,
        text=True,
        check=False,
        env=airflow_env(env, home),
        timeout=DAG_TIMEOUT_SECONDS,
    )


def run_state(listed: str, logical_day: dt.date) -> str | None:
    """`airflow dags list-runs -o json`의 출력에서 그 날짜에 실행한 것의 상태. 없으면 None이다."""
    runs: Any = json.loads(listed)
    day = logical_day.isoformat()
    for run in runs:
        moment = str(run.get("logical_date") or run.get("run_after") or "")
        if moment.startswith(day):
            return str(run["state"])
    return None
