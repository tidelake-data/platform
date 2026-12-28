# INFRA: 플랫폼 기반

플랫폼 구성 요소와 스트리밍 잡을 띄우고 지우는 방법과 접속 조건이다. 로컬(kind)만 있다. 이유는 ADR-0006~0010에 있다.

- 관련 레포: `infra`
- 추적 색인: [`docs/trace/INFRA.md`](../trace/INFRA.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| INFRA-R1 | 명령 하나로 로컬 클러스터와 모든 구성 요소를 띄우고, 명령 하나로 모두 지운다. |
| INFRA-R2 | 띄우는 명령은 모든 구성 요소가 따라가는 대상의 최신 커밋으로 준비되면 성공으로, 제한 시간 안에 준비되지 않으면 실패로 끝난다. |
| INFRA-R3 | 띄우는 명령을 다시 실행해도 결과가 같다. |
| INFRA-R4 | Kafka 토픽은 선언으로 관리하고, 그 이름은 고정한 `contracts` 버전의 토픽 정의와 일치한다. |
| INFRA-R5 | 띄운 뒤 클러스터 밖에서 토픽에 메시지를 보내고 읽을 수 있다. |
| INFRA-R6 | 스키마 레지스트리의 기본 호환성 수준은 `FULL`이고, `contracts`의 스키마를 등록하고 조회할 수 있다. |
| INFRA-R7 | 오브젝트 스토리지에 S3 API로 버킷을 만들고 객체를 쓰고 읽을 수 있다. |
| INFRA-R8 | 모든 컨테이너에 자원 요청과 상한(CPU, 메모리)이 있고, 로컬 환경에서 계속 떠 있는 컨테이너의 메모리 상한 합은 22.5GiB 이하, CPU 상한 합은 12코어 이하다. |
| INFRA-R9 | 차트와 이미지는 버전(또는 다이제스트)으로 고정한다. |
| INFRA-R10 | 구성 요소는 Argo CD가 git의 선언에서 반영한다. 스크립트가 직접 적용하는 것은 클러스터 생성, Argo CD 설치, 루트 Application, 로컬 Secret 생성뿐이다. |
| INFRA-R11 | Kafka, 스키마 레지스트리, S3 API는 TLS 접속만 받는다. |
| INFRA-R12 | Kafka, 스키마 레지스트리, S3 API는 인증된 접속만 받는다. |
| INFRA-R13 | Kafka 사용자는 선언으로 관리하고, 자기에게 허용된 토픽과 동작만 할 수 있다. |
| INFRA-R14 | 비밀값(비밀번호, 접근 키, 개인 키)은 git에 없다. 선언에는 Secret의 이름과 키만 적는다. |
| INFRA-R15 | Flink 오퍼레이터와 Iceberg REST 카탈로그는 Argo CD가 반영하고, 카탈로그는 TLS와 인증된 접속만 받는다. |
| INFRA-R16 | 스트리밍 잡 셋(bronze, silver, gold)은 선언으로 배포하고, 이미지는 `streaming`의 커밋으로 고정해 클러스터의 이미지 저장소에서 받는다. |
| INFRA-R17 | S3 접근 키는 서비스마다 따로 두고, 자기에게 허용된 버킷과 동작만 할 수 있다. |
| INFRA-R18 | `commerce.behavior.v1`의 Kafka 기록 시각은 브로커가 받은 시각이다(생산자가 정하지 못한다). |
| INFRA-R19 | ClickHouse는 Argo CD가 반영하고, TLS와 인증된 접속만 받는다. |
| INFRA-R20 | ClickHouse 계정은 서비스마다 따로 두고, 자기에게 허용된 데이터베이스와 동작만 할 수 있다. |
| INFRA-R21 | 이미지 저장소는 Argo CD가 반영하고, TLS와 인증된 접속만 받는다. |
| INFRA-R22 | 이미지 저장소의 계정은 용도마다 따로 두고, 올리는 계정은 올리기만, 받는 계정은 받기만 할 수 있다. |
| INFRA-R23 | 저장소가 비어 있는 새 클러스터에서도 `up.sh` 하나로 스트리밍 잡 셋이 실행 중 상태가 된다. |
| INFRA-R24 | `up.sh`는 기본으로 Application 전체가 `infra`의 `main` 브랜치를 따라가게 띄운다. `REVISION`을 주면 그 커밋이나 브랜치에 고정한다. |
| INFRA-R25 | Argo CD는 git을 30초마다 확인한다. 값은 선언에 적는다. |
| INFRA-R26 | 전부 떠 있는 로컬 클러스터의 노드를 재시작해도 15분 안에 모든 Pod가 준비 상태로 돌아온다. |
| INFRA-R27 | 오브젝트 스토리지의 데이터는 Pod가 다시 만들어져도 남는다. |
| INFRA-R28 | 오브젝트 스토리지가 내려가 있는 동안 스트리밍 잡이 떠서 제출에 실패해도, 스토리지가 돌아온 뒤 10분 안에 사람 손 없이 실행 중 상태가 된다. |

## 현재 동작

- **띄우기와 지우기**: `repos/infra`의 `./scripts/up.sh`, `./scripts/down.sh`. 제한 시간은 1500초다.
- **반영 방식**: `up.sh`가 kind 클러스터, Argo CD, 루트 Application을 만들고, 나머지는 Argo CD가 `main`에서 순서대로 반영한다.

| 순서 | 구성 요소 |
| --- | --- |
| 직접 설치 | Argo CD |
| 1 | cert-manager |
| 2 | 로컬 CA, 인증서, 네임스페이스 |
| 3 | Strimzi, CloudNativePG, Flink 오퍼레이터, ClickHouse 오퍼레이터(Altinity), 지표 수집기([`OBS.md`](OBS.md)) |
| 4 | Kafka(브로커 1대, KRaft), 토픽, 사용자. 카탈로그와 저장소의 PostgreSQL. ClickHouse(1대)와 계정 |
| 5 | 스키마 레지스트리, SeaweedFS, Polaris(Iceberg REST 카탈로그), Harbor |
| 6 | 카탈로그와 이미지 저장소의 초기 설정(계정, 권한, 프로젝트) |
| 7~9 | 스트리밍 잡 bronze, silver, gold(앞의 잡이 실행 중이어야 넘어간다) |

`up.sh`는 따라가는 커밋의 `contracts.lock`으로 스키마를 등록하고(INGEST-R7), `images.yaml`의 잡 이미지가 저장소에 없으면 옆 폴더의 `streaming`에서 빌드한다.

- **접속점**(호스트 기준, 모두 TLS와 인증 필수. CA는 Kafka만 Strimzi의 것, 나머지는 로컬 CA다)

| 접속점 | 주소 | 인증 |
| --- | --- | --- |
| Kafka | `localhost:9094` | SCRAM-SHA-512 |
| 스키마 레지스트리 | `https://localhost:8081` | HTTP Basic(`admin`, `contracts`, `loadgen`, `streaming`) |
| S3 API | `https://localhost:8333` | 접근 키와 비밀 키 |
| Iceberg 카탈로그 | `https://localhost:8181/api/catalog` | OAuth2 클라이언트 자격 증명 |
| ClickHouse | `https://localhost:8443` | 계정과 비밀번호(HTTP Basic) |
| 이미지 저장소 | `https://localhost:8444` | 계정과 비밀번호 |
| Argo CD 화면 | `https://localhost:8445` | `admin`과 비밀번호 |
| Grafana | `https://localhost:8446` | `admin`과 비밀번호 |

- **Kafka 사용자**: `loadgen`은 `commerce.behavior.v1`에 쓰기만, `streaming`은 읽기(그룹 `streaming-*`)와 격리 토픽 쓰기, `e2e`는 격리 토픽 읽기(그룹 `e2e-*`), `schema-registry`는 `_schemas`만.
- **S3 접근 키와 버킷**: 버킷은 `lakehouse`(테이블), `flink-state`(체크포인트). `polaris`는 `lakehouse`만, `streaming`은 둘 다, `e2e`는 `lakehouse` 읽기만, `admin`은 전부.
- **카탈로그 계정**: `streaming`은 `lakehouse`의 내용 관리, `e2e`는 읽기만.
- **이미지 저장소**: 호스트와 노드에서 같은 `localhost:8444`다(노드는 `registry-node`가 넘김). 프로젝트 `tidelake`는 비공개이고, 계정은 `robot$tidelake+push`(올리기)와 `robot$tidelake+pull`(받기)이다.
- **스트리밍 잡**: 차트 `charts/streaming-job`. 상태는 `s3://flink-state/<잡>/`에 두고, 실패한 잡은 오퍼레이터가 다시 띄운다. 돌아오지 않으면 `docs/runbooks/`의 런북을 본다.
- **ClickHouse**: 클러스터 안에서는 `https://clickhouse.clickhouse.svc:8443`. 계정 `streaming`은 `gold`에 테이블 만들기·쓰기·읽기, `e2e`는 읽기만.
- **토픽**: `commerce.behavior.v1`(파티션 6개, 보존 1일, `LogAppendTime`), 격리 토픽 `commerce.behavior.dlq.v1`(3개, 7일).
- **비밀값**: Kafka 비밀번호는 Strimzi가, 나머지는 `scripts/secrets.sh`가 만든다. 접속 정보는 `up.sh`가 `.env.local`과 `.local/`에 쓴다.
- **검사 시점**: 선언은 매 PR의 `checks`, 나머지는 `cluster` 워크플로(야간, 수동)가 본다. 야간은 잡 셋을 빼서 R16·R23·R28은 수동이다.

## 아직 없는 것

- 스키마 레지스트리의 역할별 권한.
- Polaris 관리 포트의 TLS, Harbor 내장 Redis의 인증(밖으로 열지 않는다).
- SeaweedFS 내부의 TLS, 외부 비밀 저장소, 스테이징 환경.
- Kafka 다중 브로커: 8단계를 건너뛰어 없다.
