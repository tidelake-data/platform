<!-- scripts/harness.py trace가 생성한다. 직접 고치지 않는다. -->
# OBS 추적 색인

| ID | 요구사항 | 테스트 | 구현 |
| --- | --- | --- | --- |
| OBS-R1 | 지표 수집기는 Argo CD가 반영하고, 수집 대상과 수집 주기(15초)는 선언으로 관리한다. | `repos/infra/tests/cluster/test_monitoring.py`<br>`repos/infra/tests/static/test_monitoring.py` | `repos/infra/environments/local/monitoring.values.yaml`<br>`repos/infra/platform/monitoring/podmonitors.yaml` |
| OBS-R2 | 스트리밍 잡마다 초당 입력·출력 레코드 수, 역압 시간 비율, 체크포인트 소요 시간과 실패 횟수, 재시작 횟수를 조회할 수 있다. | `repos/infra/tests/cluster/test_monitoring.py`<br>`repos/infra/tests/static/test_monitoring.py` | `repos/infra/charts/streaming-job/templates/flinkdeployment.yaml`<br>`repos/infra/platform/monitoring/podmonitors.yaml` |
| OBS-R3 | Kafka 컨슈머 그룹 `streaming-*`의 파티션별 밀린 건수(lag)와 토픽의 초당 유입 건수를 조회할 수 있다. | `repos/infra/tests/cluster/test_monitoring.py`<br>`repos/infra/tests/static/test_monitoring.py` | `repos/infra/platform/kafka/kafka.yaml`<br>`repos/infra/platform/monitoring/podmonitors.yaml` |
| OBS-R4 | 컨테이너마다 CPU 사용량, CPU 상한에 걸려 멈춘 시간(쓰로틀링), 메모리 사용량, 재시작 횟수를 조회할 수 있다. | `repos/infra/tests/cluster/test_monitoring.py`<br>`repos/infra/tests/static/test_monitoring.py` | `repos/infra/environments/local/monitoring.values.yaml` |
| OBS-R5 | 지표 조회 API와 조회 화면은 TLS와 인증된 접속만 받는다. | `repos/infra/tests/cluster/test_monitoring.py`<br>`repos/infra/tests/static/test_monitoring.py` | `repos/infra/environments/local/monitoring.values.yaml`<br>`repos/infra/platform/pki/certificates.yaml` |
| OBS-R6 | 조회 화면의 대시보드는 git의 선언에서 만들어진다. 파이프라인(잡별 처리량, lag, 역압, 체크포인트)과 자원(컨테이너별 CPU, 쓰로틀링, 메모리) 두 장을 둔다. | `repos/infra/tests/cluster/test_monitoring.py`<br>`repos/infra/tests/static/test_monitoring.py` | `repos/infra/environments/local/monitoring.values.yaml`<br>`repos/infra/platform/monitoring/dashboards.yaml` |
| OBS-R7 | 경보 규칙은 선언으로 관리하고 발화 여부를 조회할 수 있다. 규칙은 잡이 2분 넘게 실행 중이 아님, 체크포인트 3회 연속 실패, lag이 10분 동안 줄지 않음이다. | `repos/infra/tests/cluster/test_monitoring.py`<br>`repos/infra/tests/cluster/test_monitoring_disrupt.py`<br>`repos/infra/tests/static/test_monitoring.py` | `repos/infra/environments/local/monitoring.values.yaml`<br>`repos/infra/platform/monitoring/rules.yaml` |
| OBS-R8 | 지표는 2일 동안 보존하고, 수집기 Pod가 다시 만들어져도 남는다. | `repos/infra/tests/cluster/test_monitoring_disrupt.py`<br>`repos/infra/tests/static/test_monitoring.py` | `repos/infra/environments/local/monitoring.values.yaml` |
