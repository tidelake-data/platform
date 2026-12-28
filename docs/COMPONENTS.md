# 구성 요소 안내

[전체 아키텍처](ARCHITECTURE.md)의 각 구성 요소가 맡은 역할을 데이터가 흐르는 순서로 설명한다. 기술을 선택한 이유는 [ADR-0002](adr/0002-stack.md)와 [ADR-0006](adr/0006-local-platform-choices.md)에 있다.

공식 문서 주소는 2026-12-27에 열어서 확인했다. `latest`, `stable` 주소는 최신 버전의 문서를 보여 주므로 이 프로젝트가 고정한 버전과 다를 수 있다(확인 시점에 Flink 문서는 2.4.0, Spark 문서는 4.3.0이고 프로젝트는 Flink 2.3.1, PySpark 4.1.4를 쓴다).

## ① 데이터 만들기

### loadgen (부하 생성기)

- 실제 쇼핑몰 대신 손님 역할을 하는 프로그램이다.
- 클릭·장바구니 담기 같은 행동 이벤트를 Kafka로 보내고, 원천 DB의 주문·회원·상품을 추가·수정·삭제한다.
- 무엇을 몇 건 보냈는지 기대값 파일로 남긴다. e2e가 저장된 결과를 이 파일과 대조한다.
- 프로젝트 문서: `repos/loadgen/README.md`

## ② 받아 두기

### Kafka (메시지 보관함)

- 들어온 데이터를 도착한 순서대로 디스크에 쌓아 둔다. 뒤 단계가 느려지거나 멈춰도 데이터를 잃지 않고, 다시 뜨면 읽던 자리부터 이어 읽는다.
- 종류별 칸을 토픽이라고 부른다. 행동 이벤트 토픽, 변경(CDC) 토픽 셋, 격리 토픽이 있다.
- 클러스터에는 Strimzi 오퍼레이터로 띄우고 토픽과 사용자도 선언으로 관리한다.
- 프로젝트 문서: [`INGEST`](capabilities/INGEST.md)
- 공식 문서: [Kafka](https://kafka.apache.org/documentation/), [Strimzi](https://strimzi.io/documentation/)

### 스키마 레지스트리

- 데이터의 형식(어떤 항목이 어떤 타입인지)을 등록해 두는 곳이다. 보내는 쪽과 받는 쪽이 같은 형식으로 읽고 쓰게 하고, 호환되지 않는 형식 변경을 거절한다.
- Confluent Schema Registry를 쓴다.
- 프로젝트 문서: [`INGEST`](capabilities/INGEST.md)
- 공식 문서: [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html)

### 원천 DB (PostgreSQL)

- 쇼핑몰의 운영 DB 역할이다. 주문·회원·상품의 현재 상태가 들어 있다.
- 클러스터에는 CloudNativePG 오퍼레이터로 띄운다.
- 프로젝트 문서: [`CDC`](capabilities/CDC.md)
- 공식 문서: [PostgreSQL](https://www.postgresql.org/docs/), [CloudNativePG](https://cloudnative-pg.io/)

### Debezium (변경 수집기)

- DB는 모든 변경을 WAL이라는 기록 파일에 먼저 적는다. Debezium은 이 기록을 읽어 어느 행이 어떻게 바뀌었는지를 Kafka로 옮긴다. 이 방식을 CDC(변경 데이터 수집)라고 부른다.
- DB를 주기적으로 조회하지 않으므로 원천 DB의 부하가 작고, 삭제된 행도 잡는다.
- Kafka Connect 위에서 커넥터로 돈다.
- 프로젝트 문서: [`CDC`](capabilities/CDC.md)
- 공식 문서: [Debezium](https://debezium.io/documentation/)

## ③ 다듬기

### Flink (실시간 처리 엔진)

- 데이터가 들어오는 즉시 처리하는 프로그램(잡)을 계속 돌린다. 진행 상황을 주기적으로 저장(체크포인트)해, 죽었다가 다시 떠도 중복과 누락 없이 이어 간다.
- 클러스터에는 Flink Kubernetes 오퍼레이터가 잡마다 `FlinkDeployment`로 띄운다.
- bronze → silver → gold로 단계를 나누는 구조를 메달리온 구조라고 부른다.

| 잡 | 역할 |
| --- | --- |
| `bronze-behavior` | Kafka의 행동 이벤트를 받은 그대로 저장한다. 원본이 남아 있으면 뒤 단계의 규칙이 바뀌어도 다시 계산할 수 있다. |
| `silver-behavior` | bronze를 읽어 규칙 검사(필수값, 시각 범위 등)와 중복 제거를 한다. 규칙을 어긴 이벤트는 격리 토픽으로 보낸다. |
| `gold-behavior` | silver를 읽어 1분 단위 지표(이벤트 수, 상품별 활동, 세션 퍼널)로 집계한다. |
| `cdc-tables` | 변경 토픽을 읽어 변경 이력은 bronze에, 행별 최신 상태는 silver에 저장한다. |

- 프로젝트 문서: [`BRONZE`](capabilities/BRONZE.md), [`SILVER`](capabilities/SILVER.md), [`GOLD`](capabilities/GOLD.md), [ADR-0008](adr/0008-stream-processing-and-catalog.md)
- 공식 문서: [Flink](https://nightlies.apache.org/flink/flink-docs-stable/), [Flink Kubernetes 오퍼레이터](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-stable/)

## ④ 저장하기

### Iceberg (테이블 형식)

- 파일 묶음을 DB 테이블처럼 다루게 하는 형식이다. 쓰는 도중에 읽어도 반쯤 쓰인 결과가 보이지 않고, 과거 시점의 스냅숏으로 되돌릴 수 있다.
- Flink와 Spark가 같은 테이블을 읽고 쓴다.
- 공식 문서: [Iceberg](https://iceberg.apache.org/docs/latest/)

### Polaris (카탈로그)

- 어떤 테이블이 있고 그 테이블의 최신 파일 목록이 어디 있는지를 관리하는 서버다. 계정별 권한도 여기서 정한다.
- 프로젝트 문서: [ADR-0008](adr/0008-stream-processing-and-catalog.md)
- 공식 문서: [Polaris](https://polaris.apache.org/docs/)

### SeaweedFS (오브젝트 스토리지)

- 실제 데이터 파일이 놓이는 저장소다. AWS S3와 같은 방식으로 접근한다. 로컬과 테스트에서만 쓰고 운영(클라우드)은 S3로 정했다.
- 프로젝트 문서: [ADR-0006](adr/0006-local-platform-choices.md)
- 공식 문서: [SeaweedFS 위키](https://github.com/seaweedfs/seaweedfs/wiki)

### ClickHouse (분석용 DB)

- 집계 조회에 특화된 DB다. gold 지표를 여기에도 넣어 화면이 초 단위로 조회하게 한다.
- Iceberg는 보관과 재처리에, ClickHouse는 화면 조회에 쓴다.
- 프로젝트 문서: [`GOLD`](capabilities/GOLD.md), [ADR-0009](adr/0009-clickhouse-and-gold-updates.md)
- 공식 문서: [ClickHouse](https://clickhouse.com/docs)

## ⑤ 쓰기

### e2e 검증

- `loadgen`이 보낸 것과 저장소에 쌓인 것을 끝에서 끝까지 대조하는 테스트다. 누락·중복·값 차이가 0건인지 본다.
- 프로젝트 문서: 메인 레포 `e2e/`

### batch (Spark, Airflow)

- Spark는 쌓여 있는 대량 데이터를 한꺼번에 처리하는 엔진이다. 실시간 결과를 원본에서 다시 계산해 대조하고, 작은 파일을 합치고, 오래된 스냅숏을 정리한다.
- Airflow는 이런 작업을 정해진 순서와 일정으로 실행한다.
- 구현 중이다(변경 016).
- 프로젝트 문서: `repos/batch/README.md`, [ADR-0011](adr/0011-batch-spark-airflow-on-host.md)
- 공식 문서: [Spark](https://spark.apache.org/docs/latest/), [Airflow](https://airflow.apache.org/docs/)

### 운영 API와 화면

- gold 지표를 보여 주는 서비스다. 9단계에 만든다.
- 프로젝트 문서: [ADR-0005](adr/0005-backend-msa-with-gateway.md)

## 운영 기반

| 구성 요소 | 역할 | 프로젝트 문서 | 공식 문서 |
| --- | --- | --- | --- |
| Kubernetes | 여러 프로그램을 컨테이너로 띄우고, 죽으면 다시 띄운다. | [`INFRA`](capabilities/INFRA.md) | [쿠버네티스 문서](https://kubernetes.io/ko/docs/) |
| kind | 개발 장비 안에 Kubernetes 클러스터를 Docker 컨테이너로 띄운다. | [ADR-0006](adr/0006-local-platform-choices.md) | [kind](https://kind.sigs.k8s.io/) |
| `infra` 레포 | 무엇을 어떤 버전과 설정으로 띄울지 적은 선언 파일을 둔다. | `repos/infra/CLAUDE.md` | — |
| Argo CD | `infra` 레포를 지켜보다가 선언과 클러스터 상태가 다르면 맞춘다. 사람이 클러스터에 직접 명령하지 않는 방식(GitOps)이다. | [ADR-0007](adr/0007-security-and-gitops-from-local.md) | [Argo CD](https://argo-cd.readthedocs.io/) |
| Harbor | Flink 잡의 컨테이너 이미지를 보관한다. | [ADR-0010](adr/0010-in-cluster-harbor-and-self-hosted-runner.md) | [Harbor](https://goharbor.io/docs/) |
| Prometheus | 각 구성 요소의 수치(처리량, 지연, 메모리)를 모으고 조건을 넘으면 경보를 낸다. | [`OBS`](capabilities/OBS.md) | [Prometheus](https://prometheus.io/docs/) |
| Grafana | Prometheus가 모은 수치를 대시보드로 보여 준다. | [`OBS`](capabilities/OBS.md) | [Grafana](https://grafana.com/docs/grafana/latest/) |
| `contracts` 레포 | 스키마·토픽·테이블 정의를 한곳에 둔다. 다른 레포는 이 레포의 버전만 참조한다. | [ADR-0001](adr/0001-polyrepo-with-main-repo.md) | — |

## 읽는 순서

1. [`ARCHITECTURE.md`](ARCHITECTURE.md): 전체 그림
2. [`ROADMAP.md`](ROADMAP.md): 목표와 단계
3. [ADR-0002](adr/0002-stack.md), [ADR-0006](adr/0006-local-platform-choices.md): 기술을 선택한 이유
4. 궁금한 영역의 [`capabilities/`](capabilities/) 문서: 현재 동작
