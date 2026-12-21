# INFRA: 플랫폼 기반

Kafka, 스키마 레지스트리, 오브젝트 스토리지, Iceberg 카탈로그, Flink 오퍼레이터, ClickHouse, 이미지 저장소를 클러스터에 띄우고 지우는 방법과 그 접속 조건이다.
지금은 로컬(kind) 환경만 있다. 결정의 이유는 ADR-0006~0010에 있다.

- 관련 레포: `infra`
- 추적 색인: [`docs/trace/INFRA.md`](../trace/INFRA.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| INFRA-R1 | 명령 하나로 로컬 클러스터와 모든 구성 요소를 띄우고, 명령 하나로 모두 지운다. |
| INFRA-R2 | 띄우는 명령은 모든 구성 요소가 준비되면 성공으로, 제한 시간 안에 준비되지 않으면 실패로 끝난다. |
| INFRA-R3 | 띄우는 명령을 다시 실행해도 결과가 같다. |
| INFRA-R4 | Kafka 토픽은 선언으로 관리하고, 그 이름은 고정한 `contracts` 버전의 토픽 정의와 일치한다. |
| INFRA-R5 | 띄운 뒤 클러스터 밖에서 토픽에 메시지를 보내고 읽을 수 있다. |
| INFRA-R6 | 스키마 레지스트리의 기본 호환성 수준은 `FULL`이고, `contracts`의 스키마를 등록하고 조회할 수 있다. |
| INFRA-R7 | 오브젝트 스토리지에 S3 API로 버킷을 만들고 객체를 쓰고 읽을 수 있다. |
| INFRA-R8 | 모든 컨테이너에 자원 요청과 상한이 있고, 로컬 환경의 메모리 상한 합은 한도(임시 24GiB) 이하다. |
| INFRA-R9 | 차트와 이미지는 버전(또는 다이제스트)으로 고정한다. |
| INFRA-R10 | 구성 요소는 Argo CD가 git의 선언에서 반영한다. 스크립트가 직접 적용하는 것은 클러스터 생성, Argo CD 설치, 루트 Application, 로컬 Secret 생성뿐이다. |
| INFRA-R11 | Kafka, 스키마 레지스트리, S3 API는 TLS 접속만 받는다. |
| INFRA-R12 | Kafka, 스키마 레지스트리, S3 API는 인증된 접속만 받는다. |
| INFRA-R13 | Kafka 사용자는 선언으로 관리하고, 자기에게 허용된 토픽과 동작만 할 수 있다. |
| INFRA-R14 | 비밀값(비밀번호, 접근 키, 개인 키)은 git에 없다. 선언에는 Secret의 이름과 키만 적는다. |
| INFRA-R15 | Flink 오퍼레이터와 Iceberg REST 카탈로그는 Argo CD가 반영하고, 카탈로그는 TLS와 인증된 접속만 받는다. |
| INFRA-R17 | S3 접근 키는 서비스마다 따로 두고, 자기에게 허용된 버킷과 동작만 할 수 있다. |
| INFRA-R18 | `commerce.behavior.v1`의 Kafka 기록 시각은 브로커가 받은 시각이다(생산자가 정하지 못한다). |
| INFRA-R19 | ClickHouse는 Argo CD가 반영하고, TLS와 인증된 접속만 받는다. |
| INFRA-R20 | ClickHouse 계정은 서비스마다 따로 두고, 자기에게 허용된 데이터베이스와 동작만 할 수 있다. |
| INFRA-R21 | 이미지 저장소는 Argo CD가 반영하고, TLS와 인증된 접속만 받는다. |

## 현재 동작

- **띄우기와 지우기**: `repos/infra`에서 `./scripts/up.sh`, `./scripts/down.sh`. `up.sh`는 현재 커밋이 push되어 있어야 하고, 기본 1500초 안에 준비되지 않으면 실패한다.
- **반영 방식**: `up.sh`가 kind 클러스터와 Argo CD를 만들고 루트 Application을 적용한다. 나머지는 Argo CD가 GitHub의 그 커밋에서 순서대로 반영하고, 손으로 고친 값은 되돌린다.

| 순서 | 구성 요소 | 버전 |
| --- | --- | --- |
| 직접 설치 | Argo CD | 차트 10.20.12 (v3.6.6) |
| 1 | cert-manager | v1.21.3 |
| 2 | 로컬 CA, 인증서, 네임스페이스 | |
| 3 | Strimzi, CloudNativePG, Flink 오퍼레이터, ClickHouse 오퍼레이터(Altinity) | 1.4.0, 1.31.0(차트 0.30.0), 1.16.1, 0.28.0 |
| 4 | Kafka(브로커 1대, KRaft), 토픽, 사용자. 카탈로그와 이미지 저장소의 PostgreSQL. ClickHouse(1대)와 계정 | Kafka 4.4.0, PostgreSQL 18.7, ClickHouse 26.8.67.13 |
| 5 | 스키마 레지스트리, SeaweedFS, Polaris(Iceberg REST 카탈로그), Harbor | 8.4.1, 차트 4.57.0, 1.9.1, 차트 1.20.0(2.16.0) |
| 6 | 카탈로그 초기 설정(카탈로그 `lakehouse`, 계정, 권한) | |

`up.sh`는 모두 준비된 뒤 `contracts.lock`의 스키마를 레지스트리에 등록한다(INGEST-R7).

- **접속점**(호스트 기준, 모두 TLS와 인증 필수)

| 접속점 | 주소 | 인증 | 신뢰할 CA |
| --- | --- | --- | --- |
| Kafka | `localhost:9094` | SCRAM-SHA-512 | Strimzi 클러스터 CA |
| 스키마 레지스트리 | `https://localhost:8081` | HTTP Basic | 로컬 CA(cert-manager) |
| S3 API | `https://localhost:8333` | 접근 키와 비밀 키 | 로컬 CA(cert-manager) |
| Iceberg 카탈로그 | `https://localhost:8181/api/catalog` | OAuth2 클라이언트 자격 증명(Polaris 발급 토큰) | 로컬 CA(cert-manager) |
| ClickHouse | `https://localhost:8443` | 계정과 비밀번호(HTTP Basic) | 로컬 CA(cert-manager) |
| 이미지 저장소 | `https://localhost:8444` | 계정과 비밀번호 | 로컬 CA(cert-manager) |

클러스터 안의 접속점(Kafka 내부 리스너 포함)은 모두 로컬 CA가 발급한 인증서를 쓴다.

- **Kafka 사용자**: `loadgen`은 `commerce.behavior.v1`에 쓰기만, `streaming`은 읽기만(컨슈머 그룹 `streaming-*`)에 격리 토픽 쓰기, `e2e`는 격리 토픽 읽기만(그룹 `e2e-*`), `schema-registry`는 내부 토픽 `_schemas`만. 토픽 자동 생성은 꺼져 있다.
- **스키마 레지스트리 계정**: `admin`, `contracts`(등록), `loadgen`, `streaming`. 권한은 모두 같다.
- **S3 접근 키와 버킷**: 버킷은 `lakehouse`(테이블), `flink-state`(체크포인트). `polaris`는 `lakehouse`만, `streaming`은 두 버킷, `e2e`는 `lakehouse` 읽기만, `admin`은 전부. 선언은 `platform/seaweedfs/identities.json`이다.
- **카탈로그 계정**: `streaming`은 카탈로그 `lakehouse`의 내용 관리, `e2e`는 읽기만. 카탈로그의 저장소는 TLS 접속만 받는 PostgreSQL이다.
- **ClickHouse**: 클러스터 안에서는 `https://clickhouse.clickhouse.svc:8443`이다. 평문 포트는 서버 설정에서 지웠다. 오퍼레이터도 HTTPS로 붙어 로컬 CA로 검증한다.
- **이미지 저장소**: Harbor다. 주소는 호스트와 노드에서 같은 `localhost:8444`다. 노드의 8444는 DaemonSet `registry-node`가 Harbor로 넘기고 노드의 신뢰 설정도 쓴다. DB는 TLS 접속만 받는다.
- **ClickHouse 계정**: `streaming`은 데이터베이스 `gold`에 테이블 만들기·쓰기·읽기, `e2e`는 `gold` 읽기만. `gold`는 서버가 시작할 때 만들고 테이블은 gold 잡이 만든다.
- **토픽**: `commerce.behavior.v1`(파티션 6개, 보존 1일, 기록 시각은 브로커가 찍는 `LogAppendTime`)과 격리 토픽 `commerce.behavior.dlq.v1`(파티션 3개, 보존 7일).
- **비밀값**: Kafka 비밀번호는 Strimzi가, 나머지(레지스트리 계정, S3 키, 카탈로그 자격 증명과 토큰 서명 키, ClickHouse 계정, Harbor의 비밀값)는 `scripts/secrets.sh`가 클러스터 안에 임의 값으로 만든다. `up.sh`가 호스트용 접속 정보를 `.env.local`과 `.local/`에 쓴다(git 제외). 이름 목록은 `.env.example`에 있다.
- **검사 시점**: 선언만으로 판정하는 것(R4, R8, R9, R14, R10·R17·R19~R21의 일부)은 매 PR의 `checks`, 나머지는 실제 클러스터를 띄우는 `cluster` 워크플로(야간, 수동, 약 6분)가 본다.

## 아직 없는 것

- 스키마 레지스트리의 역할별 권한: 커뮤니티 판은 인증만 가린다.
- Polaris 관리 포트(8182)의 TLS, Harbor 내장 Redis의 인증: 차트가 정한 것이다. 클러스터 밖으로 내보내지 않는다.
- 스트리밍 잡의 배포(INFRA-R16)와 저장소의 용도별 계정: 변경 007에서 넣는다.
- SeaweedFS 내부 구성 요소 사이의 TLS, 외부 비밀 저장소, 스테이징·운영 환경: 스테이징을 만들 때 넣는다.
- Kafka 다중 브로커, 관측성: 4단계에서 넣는다.
