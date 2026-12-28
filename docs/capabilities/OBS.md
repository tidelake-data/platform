# OBS: 관측성

플랫폼과 스트리밍 잡의 지표를 모아 한곳에서 조회하고, 정해 둔 조건에서 경보를 올린다.
끝에서 끝 검증이 밀린 건수와 재시작 횟수를 이 지표로 판정한다.

- 관련 레포: `infra`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/OBS.md`](../trace/OBS.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| OBS-R1 | 지표 수집기는 Argo CD가 반영하고, 수집 대상과 수집 주기(15초)는 선언으로 관리한다. |
| OBS-R2 | 스트리밍 잡마다 초당 입력·출력 레코드 수, 역압 시간 비율, 체크포인트 소요 시간과 실패 횟수, 재시작 횟수를 조회할 수 있다. |
| OBS-R3 | Kafka 컨슈머 그룹 `streaming-*`의 파티션별 밀린 건수(lag)와 토픽의 초당 유입 건수를 조회할 수 있다. |
| OBS-R4 | 컨테이너마다 CPU 사용량, CPU 상한에 걸려 멈춘 시간(쓰로틀링), 메모리 사용량, 재시작 횟수를 조회할 수 있다. |
| OBS-R5 | 지표 조회 API와 조회 화면은 TLS와 인증된 접속만 받는다. |
| OBS-R6 | 조회 화면의 대시보드는 git의 선언에서 만들어진다. 파이프라인(잡별 처리량, lag, 역압, 체크포인트, 커넥터 상태, 슬롯이 붙잡은 WAL)과 자원(컨테이너별 CPU, 쓰로틀링, 메모리) 두 장을 둔다. |
| OBS-R7 | 경보 규칙은 선언으로 관리하고 발화 여부를 조회할 수 있다. 규칙은 잡이 2분 넘게 실행 중이 아님, 체크포인트 3회 연속 실패, lag이 10분 동안 줄지 않음이다. |
| OBS-R8 | 지표는 2일 동안 보존하고, 수집기 Pod가 다시 만들어져도 남는다. |
| OBS-R9 | 변경 수집 커넥터와 그 태스크의 상태를 조회할 수 있다. |
| OBS-R10 | 원천 DB의 복제 슬롯마다 붙잡은 WAL의 바이트 수와 활성 여부를 조회할 수 있다. |
| OBS-R11 | 커넥터에 실행 중인 태스크가 없는 상태가 2분이면 `CdcConnectorNotRunning`이, 슬롯이 붙잡은 WAL이 64MiB를 넘는 상태가 1분이면 `ReplicationSlotWalRetained`가 발화한다. |

## 현재 동작

- **구성**: `infra`의 Application `monitoring`(kube-prometheus-stack: Prometheus Operator, Prometheus, Grafana, kube-state-metrics)과 `monitoring-config`(수집 대상, 규칙, 대시보드)다. 네임스페이스는 `monitoring`이다. Alertmanager와 노드 지표는 띄우지 않는다.

| 지표 | 내는 곳 | 수집 선언 |
| --- | --- | --- |
| 잡의 처리량, 역압, 체크포인트, 재시작 | Flink의 Prometheus 리포터(JobManager, TaskManager의 9249) | `PodMonitor` `streaming-jobs`. 잡 이름이 라벨 `app`으로 붙는다 |
| 밀린 건수, 토픽 오프셋 | Strimzi의 Kafka Exporter | `PodMonitor` `kafka-exporter` |
| 컨테이너별 CPU, 쓰로틀링, 메모리 | kubelet의 cAdvisor | 차트가 만든다 |
| 컨테이너 재시작 횟수 | kube-state-metrics | 차트가 만든다 |
| 커넥터와 태스크의 상태(`kafka_connect_connector_status`, `kafka_connect_connector_task_status`) | Kafka Connect 컨테이너 안의 JMX exporter(9404) | `PodMonitor` `cdc-connect` |
| 슬롯이 붙잡은 WAL과 활성 여부(`cnpg_pg_replication_slots_pg_wal_lsn_diff`, `cnpg_pg_replication_slots_active`) | CloudNativePG의 인스턴스 관리자(9187, TLS) | `PodMonitor` `commerce-db`. CA는 `monitoring` 네임스페이스의 `grafana-tls`의 `ca.crt`이고 이름은 `commerce-db-rw.commerce.svc`로 확인한다 |

- **밀린 건수는 bronze 잡의 것만 있다.** silver와 gold는 Kafka가 아니라 Iceberg를 읽는다. 잡이 체크포인트(10초)마다 오프셋을 커밋하므로 값은 그 주기로 바뀐다.
- **조회 화면**: Grafana, `https://localhost:8446`, 계정 `admin`(비밀번호는 `infra`의 `.env.local`의 `GRAFANA_ADMIN_PASSWORD`). 대시보드는 폴더 `tidelake`의 "파이프라인"과 "자원"이다. 화면에서 고친 내용은 저장되지 않는다. 고치려면 `infra`의 `platform/monitoring/dashboards.yaml`을 고친다.
- **조회 API**: Prometheus는 호스트에 열지 않는다. 밖에서는 Grafana의 데이터 소스 대리 경로(`/api/datasources/proxy/uid/prometheus/api/v1/query`)를 Grafana 로그인으로 부른다. 메인의 `e2e/metrics.py`가 이 경로를 쓴다.
- **경보 규칙**(`platform/monitoring/rules.yaml`). 전달하지 않는다. 화면의 Alerting이나 조회 API의 `ALERTS`로 본다.

| 규칙 | 조건 |
| --- | --- |
| `StreamingJobNotRunning` | 잡의 JobManager 지표가 없거나 도는 잡 수가 0인 상태가 2분 |
| `CheckpointsFailing` | 2분 동안 체크포인트 실패 3회 이상, 완료 0회 |
| `ConsumerLagNotShrinking` | 밀린 건수가 있고 10분 전보다 줄지 않은 상태가 10분 |
| `CdcConnectorNotRunning` | 커넥터 `commerce`에 `running`인 태스크의 계열이 없는 상태가 2분. Connect의 지표가 없어도 발화한다 |
| `ReplicationSlotWalRetained` | 슬롯 `debezium_commerce`가 붙잡은 WAL이 64MiB를 넘는 상태가 1분. DB의 지표가 없으면 발화하지 않는다 |

- **CDC 경보의 대응**: 런북 [`cdc-connector-down.md`](../runbooks/cdc-connector-down.md). 커넥터가 다시 돈 뒤 읽는 테이블에 변경이 한 건 있어야 붙잡은 WAL이 준다([`CDCOPS.md`](CDCOPS.md)).

- **보존**: 2일, 영구 볼륨 5Gi.
- **검사 시점**: 선언은 매 PR의 `checks`(`infra`의 `tests/static/test_monitoring.py`), 실제 수집과 접속 조건은 `cluster` 워크플로(야간, 수동)가 본다. 잡 지표(R2, R3)는 잡 셋이 떠 있는 이 Mac에서 본다. Pod를 지우는 검사(R7의 발화, R8)는 `uv run pytest -m disrupt`로 손으로 돌린다. 커넥터와 슬롯의 계열(R9, R10)은 `tests/cluster/test_monitoring.py`가, 커넥터를 멈춰 두 경보의 발화와 해제를 보는 R11은 `tests/cluster/test_cdc_outage.py`(`-m outage`, 손으로 실행)가 본다.

## 아직 없는 것

- 경보 전달(메신저, 메일): 9단계.
- 조회 전용 계정: 지금은 관리자 계정 하나뿐이다.
- 지표 포트(9249, 9404)와 Prometheus의 TLS: 클러스터 안에서 평문이고 호스트로 열지 않는다.
- 로그 수집, 분산 추적, 데이터 품질 경보, Debezium의 지연 지표.
