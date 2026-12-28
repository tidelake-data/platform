"""띄워 둔 로컬 클러스터의 지표를 조회하는 도구. 판정은 테스트가 한다.

수집기(Prometheus)는 호스트에 열려 있지 않다. 조회 화면(Grafana)의 데이터 소스 대리 API를
Grafana 로그인으로 부른다. 접속 정보는 infra의 scripts/up.sh가 쓴 GRAFANA_URL,
GRAFANA_ADMIN_PASSWORD로 받는다.
"""

import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

import httpx

QUERY_PATH = "/api/datasources/proxy/uid/prometheus/api/v1/query"
# bronze 잡의 컨슈머 그룹만 본다(silver와 gold는 Iceberg를 읽는다). 그룹을 고르지 않으면 infra의
# 클러스터 테스트가 남긴 streaming-test-* 그룹의 밀린 건수가 더해져 0으로 돌아오지 않는다.
LAG = 'sum(kafka_consumergroup_lag{consumergroup="streaming-bronze-behavior"})'
RESTARTS = "sum by (app) (flink_jobmanager_job_numRestarts)"
BACKPRESSURE = "max by (app) (flink_taskmanager_job_task_backPressuredTimeMsPerSecond) / 1000"
SAMPLE_SECONDS = 5


def query(env: Mapping[str, str], expression: str) -> list[tuple[dict[str, str], float]]:
    """PromQL 한 줄의 결과. 시계열마다 (라벨, 지금 값)이다."""
    response = httpx.get(
        env["GRAFANA_URL"] + QUERY_PATH,
        params={"query": expression},
        auth=("admin", env["GRAFANA_ADMIN_PASSWORD"]),
        verify=env["LOCAL_CA_FILE"],
        timeout=15,
    )
    response.raise_for_status()
    return [(item["metric"], float(item["value"][1])) for item in response.json()["data"]["result"]]


def lag(env: Mapping[str, str]) -> float | None:
    """bronze 잡 컨슈머 그룹의 밀린 건수. 지표가 아직 없으면 None이다."""
    found = query(env, LAG)
    return found[0][1] if found else None


def by_job(env: Mapping[str, str], expression: str) -> dict[str, float]:
    """잡 이름(app)별 값."""
    return {labels["app"]: value for labels, value in query(env, expression)}


@dataclass(frozen=True, slots=True)
class Sample:
    elapsed_seconds: float
    lag: float | None
    backpressure: Mapping[str, float]


@dataclass(slots=True)
class Sampler:
    """배경에서 5초마다 밀린 건수와 잡별 역압 비율을 적는다. 보내는 동안의 최댓값을 보려고 쓴다."""

    env: Mapping[str, str]
    samples: list[Sample] = field(default_factory=list)
    _stop: threading.Event = field(default_factory=threading.Event)
    _thread: threading.Thread | None = None

    def start(self) -> "Sampler":
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def _run(self) -> None:
        started = time.monotonic()
        while not self._stop.is_set():
            try:
                sample = Sample(
                    round(time.monotonic() - started, 1),
                    lag(self.env),
                    by_job(self.env, BACKPRESSURE),
                )
            except httpx.HTTPError:
                # 한 번 못 읽은 것은 건너뛴다. 판정은 읽은 표본으로 한다.
                sample = None
            if sample is not None:
                self.samples.append(sample)
            self._stop.wait(SAMPLE_SECONDS)

    def stop(self) -> list[Sample]:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        return self.samples

    @property
    def max_lag(self) -> float:
        return max((s.lag for s in self.samples if s.lag is not None), default=0.0)

    def lag_cleared_after(self, seconds: float) -> float | None:
        """밀림이 보인 뒤 밀린 건수가 0으로 돌아온 때까지, 주어진 시점부터 걸린 시간(초).

        지표는 수집 주기만큼 늦다. 밀림이 한 번 보인 뒤의 0만 따라잡은 것으로 친다. 밀림을
        보지 못했거나 아직 0이 아니면 None이다.
        """
        behind = [i for i, s in enumerate(self.samples) if s.lag]
        if not behind:
            return None
        cleared = [s for s in self.samples[behind[-1] + 1 :] if s.lag == 0]
        return round(max(cleared[0].elapsed_seconds - seconds, 0.0), 1) if cleared else None

    @property
    def max_backpressure(self) -> dict[str, float]:
        peaks: dict[str, float] = {}
        for sample in self.samples:
            for job, value in sample.backpressure.items():
                peaks[job] = max(peaks.get(job, 0.0), value)
        return peaks
