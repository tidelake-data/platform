---
spec: 008
status: 승인   # 초안 → 승인
---

# 008 설계

## 데이터 흐름

```
Flink 잡(JobManager, TaskManager) :9249 ─┐
Kafka Exporter(Strimzi) :9404 ───────────┼→ Prometheus(15초, 2일, PVC) → Grafana → 호스트 :8446
kubelet(cAdvisor), kube-state-metrics ───┘        ↑ 경보 규칙 셋            (HTTPS, 로그인)
```

- 잡의 지표는 Flink 배포판에 들어 있는 Prometheus 리포터로 낸다. 이미지를 바꾸지 않는다.
- 밀린 건수는 Strimzi가 띄우는 Kafka Exporter가 낸다. 잡은 체크포인트(10초)마다 오프셋을 커밋하므로 값은 그 주기로 바뀐다.
- 컨테이너별 CPU, 쓰로틀링, 메모리는 kubelet의 cAdvisor가, 재시작 횟수는 kube-state-metrics가 낸다.
- 수집 대상, 규칙, 대시보드는 `infra`의 `platform/monitoring/`에 둔다.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `infra` | Application `monitoring`(kube-prometheus-stack 96.9.4, 3번째 순서), `monitoring-config`(4번째). Kafka 선언에 Exporter. 잡 차트에 지표 리포터와 포트. kind에 호스트 포트 8446. Grafana 인증서와 관리자 Secret. 정적 검사와 클러스터 검사(`tests/cluster/test_monitoring.py`). |
| 메인 | `e2e/`에 역압 검증과 ClickHouse 정지 검증, 지표 조회 도구. 기존 검증의 안정 대기. `docs/capabilities/OBS.md`. |
| `streaming` | 없다(spec의 `repos`에서 뺀다). |

## spec의 추천안에서 달라진 점

- **호스트 포트는 8446 하나다(확인 필요 3).** Prometheus Operator는 Prometheus 자체의 로그인을 선언으로 걸 수 없다. Prometheus는 호스트에 열지 않고, e2e는 Grafana의 데이터 소스 대리 API(`/api/datasources/proxy/uid/prometheus/api/v1/...`)를 Grafana 로그인으로 부른다. OBS-R5의 대상이 한 곳으로 준다.
- **호스트 포트가 늘어 클러스터를 다시 만들어야 한다.** kind는 만든 뒤에 포트를 더하지 못한다.
- **메모리 예산(확인 필요 2)**: 수집기 구성의 상한 합은 1.31GiB다(Prometheus 512Mi, Grafana 512Mi, 오퍼레이터 192Mi, kube-state-metrics 128Mi, Kafka Exporter 128Mi, 설정 리로더 64Mi). Grafana는 256Mi에서 뜨는 도중에 메모리 부족으로 죽어 512Mi로 올렸고, 120Mi를 쓰는 Prometheus를 그만큼 낮췄다. 2026-12-23에 잰 최대 사용량을 근거로 아래 상한을 낮춰 합을 21.0GiB에 맞췄다. CPU 상한 합은 12.0코어다. 둘 다 한도에 꼭 맞는다.

| 컨테이너 | 최대 사용량 | 상한 |
| --- | --- | --- |
| Kafka | 554Mi(힙 1g) | 1536 → 1280Mi |
| Harbor registry | 38Mi | 512 → 256Mi |
| 카탈로그 PostgreSQL | 145Mi | 512 → 256Mi |
| Harbor core, nginx, portal | 111, 27, 12Mi | 256 → 192, 128 → 64, 128 → 64Mi |

## 경보 규칙

| 규칙 | 식의 뜻 | 기준값의 근거 |
| --- | --- | --- |
| `StreamingJobNotRunning` | 잡의 JobManager 지표가 없거나 도는 잡 수가 0인 상태가 2분 | 복구 검증에서 JobManager가 다시 뜨는 데 24~41초가 걸렸다. 그 3배를 넘으면 스스로 돌아오지 못한 것이다 |
| `CheckpointsFailing` | 2분 동안 실패 3회 이상, 완료 0회 | 체크포인트 주기가 10초다 |
| `ConsumerLagNotShrinking` | 밀린 건수가 있고 10분 전보다 줄지 않은 상태가 10분 | 역압 검증의 따라잡는 시간을 잰 뒤 고친다 |

## 역압 검증(메인 `e2e/`)

- **과부하(BRONZE-R9, SILVER-R12, GOLD-R15)**: 결함을 섞은 30만 건을 속도 제한 없이 보낸다. 보내는 동안과 그 뒤에 5초마다 lag, 잡별 재시작 횟수, 역압 비율을 조회해 `e2e/results/backpressure.json`에 남긴다. 판정은 최대 lag > 0, 재시작 횟수 불변, 마지막 lag 0, 세 계층과 ClickHouse의 값 일치다.
- **ClickHouse 정지(GOLD-R16)**: 3만 건을 초당 250건으로 보내는 도중 ClickHouse Pod를 지운다. 돌아온 뒤 두 저장소의 값을 기대 결과와 비교한다.
- **기존 검증의 안정 대기**: 기준 측정에서 `test_silver_pipeline`이 실패했다. 바로 앞의 처리량 측정(10만 건)을 silver 잡이 아직 처리하는 중에 "보내기 전" 값을 읽어, 뒤늦게 들어온 행이 이번 실행의 몫으로 잡혔다. TaskManager가 0.5코어가 된 뒤 드러난 순서 의존이다. silver도 gold처럼 값이 멈춘 뒤에 기준을 읽는다.

## 교착(INFRA-R28)

2026-12-23의 상황은 선언이 바뀌어 잡을 다시 띄우는 도중에 S3가 내려가 제출이 실패한 것이다. 오퍼레이터는 `last-state` 방식이라 마지막 체크포인트 정보를 찾지 못하면 기다리기만 한다.

- **선언이 그대로일 때는 교착이 없다.** S3 관문을 120초 동안 계속 지우면서 bronze 잡의 JobManager를 다시 띄웠더니, S3가 돌아온 뒤 잡이 스스로 `RUNNING`이 됐다(`infra`의 `tests/cluster/test_job_resubmit.py`). INFRA-R28은 이 검사로 본다. 고치기 전에 실패하는 단계는 없었다. 이미 되는 동작이었다.
- **선언이 바뀌는 도중의 교착은 검사로 만들지 못한다.** 선언은 git으로만 바꾸므로 테스트가 그 순간에 맞춰 S3를 내릴 수 없다. spec의 확인 필요 5대로 경보 `StreamingJobNotRunning`(JobManager는 떠 있고 도는 잡이 0인 상태도 잡는다)과 런북(`docs/runbooks/streaming-job-not-running.md`)으로 다룬다. 런북의 복구 절차는 잡 차트의 `redeploy` 값(오퍼레이터의 `savepointRedeployNonce`)을 쓰며, 교착 상태에서 실제로 풀리는지는 확인하지 못했다.

## 검토한 대안

| 대안 | 장점 | 단점 | 선택 |
| --- | --- | --- | --- |
| VictoriaMetrics 단일 노드 | 메모리를 덜 쓴다 | Strimzi·Flink 문서의 수집 선언과 8단계의 구성이 달라진다 | 아니오 |
| Prometheus를 호스트에 열고 앞에 인증 프록시 | 조회 API를 직접 부른다 | 컨테이너와 포트가 하나씩 늘고 예산이 없다 | 아니오 |
| Grafana 사이드카로 대시보드 읽기 | 차트 기본 방식이다 | 사이드카 컨테이너 둘의 메모리가 든다 | 아니오 |

## 구현 중에 발견한 것

- kube-prometheus-stack의 기본값은 `container_cpu_cfs_throttled_seconds_total`을 버린다. OBS-R4에 필요해 버리는 목록을 따로 정했다.
- `absent()`에 비교식을 넣으면 라벨이 옮겨지지 않는다. 잡 경보에 `app` 라벨을 따로 붙였다.
- Argo CD가 `ServiceMonitor`의 `metricRelabelings`만 바뀐 커밋을 차이 없음으로 판정했다(2026-12-23). 같은 Application의 다른 값이 바뀌어 동기화가 돌자 함께 반영됐다. 원인은 확인하지 못했다. `STATUS.md`에 적는다.

## 장애 시 동작

- 수집기가 내려가면 그동안의 지표만 비고 파이프라인은 영향이 없다. 다시 뜨면 PVC의 지표를 이어 쓴다.
- Grafana가 내려가면 조회와 e2e의 판정만 못 한다.
- 지표 포트(9249, 9404)는 클러스터 안에서 평문이다. 호스트로 열지 않는다(`OBS.md`의 "아직 없는 것"에 적는다).

## CPU가 주기적으로 튀는 원인(2026-12-23 측정)

이벤트가 없는 상태에서 4분 동안 잰 합은 평균 1.31코어, 최소 0.45, 최대 4.2코어였다. 잡 셋의 여섯 컨테이너가 체크포인트 주기(10초)로 0.1코어와 1.7코어 사이를 오가고, 여기에 ClickHouse(평균 0.24, 최대 0.6코어)와 Argo CD의 30초 주기 확인(최대 0.47코어)이 겹친다. 고장이 아니라 주기 작업이 겹친 것이다. 체크포인트 주기는 결과가 보이기까지의 지연과 묶여 있어 바꾸지 않는다.
