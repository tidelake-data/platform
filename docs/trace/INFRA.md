<!-- scripts/harness.py trace가 생성한다. 직접 고치지 않는다. -->
# INFRA 추적 색인

| ID | 요구사항 | 테스트 | 구현 |
| --- | --- | --- | --- |
| INFRA-R1 | 명령 하나로 로컬 클러스터와 모든 구성 요소를 띄우고, 명령 하나로 모두 지운다. | `repos/infra/tests/cluster/test_lifecycle.py` | `repos/infra/scripts/down.sh`<br>`repos/infra/scripts/up.sh` |
| INFRA-R2 | 띄우는 명령은 모든 구성 요소가 준비되면 성공으로, 제한 시간 안에 준비되지 않으면 실패로 끝난다. | `repos/infra/tests/cluster/test_lifecycle.py` | `repos/infra/scripts/status.sh` |
| INFRA-R3 | 띄우는 명령을 다시 실행해도 결과가 같다. | `repos/infra/tests/cluster/test_lifecycle.py` | `repos/infra/scripts/secrets.sh`<br>`repos/infra/scripts/up.sh` |
| INFRA-R4 | Kafka 토픽은 선언으로 관리하고, 그 이름은 고정한 `contracts` 버전의 토픽 정의와 일치한다. | `repos/infra/tests/static/test_declarations.py` | `repos/infra/platform/kafka/kafka.yaml`<br>`repos/infra/platform/kafka/topics.yaml` |
| INFRA-R5 | 띄운 뒤 클러스터 밖에서 토픽에 메시지를 보내고 읽을 수 있다. | `repos/infra/tests/cluster/test_kafka.py` | 없음 |
| INFRA-R6 | 스키마 레지스트리의 기본 호환성 수준은 `FULL`이고, `contracts`의 스키마를 등록하고 조회할 수 있다. | `repos/infra/tests/cluster/test_schema_registry.py` | 없음 |
| INFRA-R7 | 오브젝트 스토리지에 S3 API로 버킷을 만들고 객체를 쓰고 읽을 수 있다. | `repos/infra/tests/cluster/test_object_storage.py` | 없음 |
| INFRA-R8 | 모든 컨테이너에 자원 요청과 상한이 있고, 로컬 환경의 메모리 상한 합은 20GiB 이하다. | `repos/infra/tests/static/test_declarations.py` | `repos/infra/environments/local/argocd.values.yaml` |
| INFRA-R9 | 차트와 이미지는 버전(또는 다이제스트)으로 고정한다. | `repos/infra/tests/static/test_declarations.py` | `repos/infra/argocd/local/templates/polaris.yaml`<br>`repos/infra/kind/cluster.yaml` |
| INFRA-R10 | 구성 요소는 Argo CD가 git의 선언에서 반영한다. 스크립트가 직접 적용하는 것은 클러스터 생성, Argo CD 설치, 루트 Application, 로컬 Secret 생성뿐이다. | `repos/infra/tests/cluster/test_gitops.py`<br>`repos/infra/tests/static/test_declarations.py` | `repos/infra/argocd/local/templates/_helpers.tpl`<br>`repos/infra/platform/argocd/chart.toml`<br>`repos/infra/scripts/up.sh` |
| INFRA-R11 | Kafka, 스키마 레지스트리, S3 API는 TLS 접속만 받는다. | `repos/infra/tests/cluster/test_kafka.py`<br>`repos/infra/tests/cluster/test_object_storage.py`<br>`repos/infra/tests/cluster/test_schema_registry.py` | `repos/infra/charts/schema-registry/templates/deployment.yaml`<br>`repos/infra/environments/local/polaris.values.yaml`<br>`repos/infra/environments/local/seaweedfs.values.yaml`<br>`repos/infra/platform/catalog/postgres.yaml`<br>`repos/infra/platform/kafka/kafka.yaml`<br>`repos/infra/platform/pki/certificates.yaml` |
| INFRA-R12 | Kafka, 스키마 레지스트리, S3 API는 인증된 접속만 받는다. | `repos/infra/tests/cluster/test_kafka.py`<br>`repos/infra/tests/cluster/test_object_storage.py`<br>`repos/infra/tests/cluster/test_schema_registry.py` | `repos/infra/charts/schema-registry/templates/deployment.yaml`<br>`repos/infra/environments/local/seaweedfs.values.yaml` |
| INFRA-R13 | Kafka 사용자는 선언으로 관리하고, 자기에게 허용된 토픽과 동작만 할 수 있다. | `repos/infra/tests/cluster/test_kafka.py`<br>`repos/infra/tests/static/test_declarations.py` | `repos/infra/platform/kafka/kafka.yaml`<br>`repos/infra/platform/kafka/users.yaml` |
| INFRA-R14 | 비밀값(비밀번호, 접근 키, 개인 키)은 git에 없다. 선언에는 Secret의 이름과 키만 적는다. | `repos/infra/tests/static/test_declarations.py` | `repos/infra/environments/local/clickhouse-operator.values.yaml`<br>`repos/infra/environments/local/flink-operator.values.yaml`<br>`repos/infra/platform/catalog/bootstrap.yaml`<br>`repos/infra/platform/clickhouse/installation.yaml`<br>`repos/infra/scripts/secrets.sh` |
| INFRA-R15 | Flink 오퍼레이터와 Iceberg REST 카탈로그는 Argo CD가 반영하고, 카탈로그는 TLS와 인증된 접속만 받는다. | `repos/infra/tests/cluster/test_catalog.py`<br>`repos/infra/tests/static/test_catalog_setup.py` | `repos/infra/environments/local/polaris.values.yaml` |
| INFRA-R17 | S3 접근 키는 서비스마다 따로 두고, 자기에게 허용된 버킷과 동작만 할 수 있다. | `repos/infra/tests/cluster/test_object_storage.py`<br>`repos/infra/tests/static/test_s3_identities.py` | `repos/infra/environments/local/polaris.values.yaml`<br>`repos/infra/environments/local/seaweedfs.values.yaml`<br>`repos/infra/scripts/s3_config.py`<br>`repos/infra/scripts/secrets.sh` |
| INFRA-R18 | `commerce.behavior.v1`의 Kafka 기록 시각은 브로커가 받은 시각이다(생산자가 정하지 못한다). | `repos/infra/tests/cluster/test_kafka.py`<br>`repos/infra/tests/static/test_declarations.py` | `repos/infra/platform/kafka/topics.yaml` |
| INFRA-R19 | ClickHouse는 Argo CD가 반영하고, TLS와 인증된 접속만 받는다. | `repos/infra/tests/cluster/test_clickhouse.py`<br>`repos/infra/tests/static/test_declarations.py` | `repos/infra/environments/local/clickhouse-operator.values.yaml`<br>`repos/infra/platform/clickhouse/installation.yaml` |
| INFRA-R20 | ClickHouse 계정은 서비스마다 따로 두고, 자기에게 허용된 데이터베이스와 동작만 할 수 있다. | `repos/infra/tests/cluster/test_clickhouse.py`<br>`repos/infra/tests/static/test_declarations.py` | `repos/infra/platform/clickhouse/installation.yaml` |
