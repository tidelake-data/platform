---
spec: 003
status: 초안
---

# 003 설계

## 데이터 흐름

```
contracts(고정한 커밋) ──등록 명령──▶ 스키마 레지스트리  commerce.behavior.v1-value
                                          ▲ 최신 스키마 조회(등록 안 함)        ▲ 스키마 조회
loadgen(호스트, Python) ──Avro, 키 user_id──▶ Kafka commerce.behavior.v1 ──▶ Flink 잡 bronze-behavior
                                                                              │ 체크포인트마다 커밋
                                              Polaris(REST 카탈로그) ◀────────┤ 테이블 메타데이터
                                              SeaweedFS S3  lakehouse/ ◀──────┘ 데이터 파일, flink-state/ 체크포인트
e2e(메인, Python) ── loadgen 실행 → 카탈로그로 bronze.behavior_events 읽기 → 건수와 event_id 비교
```

- 모든 구간은 2단계와 같이 TLS와 인증을 쓴다(ADR-0007).
- 잡은 Kafka에서 읽은 값을 바꾸지 않는다. 필드를 그대로 옮기고 파티션, 오프셋, 기록 시각만 붙인다.

## 제품과 버전 (ADR-0008)

| 제품 | 버전 | 좌표 |
| --- | --- | --- |
| Flink | 2.3.1, Java 17 | 이미지 `flink:2.3.1-java17` |
| Flink Kubernetes Operator | 1.16.1 | 차트 `flink-kubernetes-operator` 1.16.1, `FlinkDeployment`(`flink.apache.org/v1beta1`) |
| Kafka 커넥터 | 5.1.0-2.3 | `org.apache.flink:flink-connector-kafka` |
| Avro와 레지스트리 | 2.3.1 | `org.apache.flink:flink-avro-confluent-registry` |
| Iceberg | 1.12.0 | `iceberg-flink-runtime-2.3`, `iceberg-aws-bundle` |
| REST 카탈로그 | Apache Polaris 1.9.1 | 차트 `polaris` 1.9.1. 저장소는 PostgreSQL |
| PostgreSQL(카탈로그 저장소) | 구현할 때 고정 | CloudNativePG 오퍼레이터. 5단계의 원천 DB도 같은 오퍼레이터로 띄운다 |
| Python Kafka 클라이언트 | 2.16.2 | `confluent-kafka[avro]` |

## 주요 결정

- **Iceberg 싱크**: `FlinkSink`를 쓴다. 1.12.0 문서가 기본으로 두는 구현이고 `IcebergSink`는 실험 단계다. 커밋은 체크포인트가 끝난 뒤 일어나므로 체크포인트 간격(로컬 10초)이 bronze에 보이기까지의 지연이다.
- **테이블 생성**: 잡이 시작할 때 테이블이 없으면 만든다(스키마는 고정한 `contracts` 스키마에서 생성, 파티션은 `days(occurred_at)`). 스키마 변경 대응은 4단계에서 다룬다.
- **Avro 타입**: `loadgen`과 `streaming`은 `contracts.lock`의 커밋에서 스키마를 받아 빌드 때 타입을 생성한다. 손으로 다시 정의하지 않는다.
- **스키마 등록**: `contracts`에 등록 도구(`tools/register_schemas.py`)를 두고, `infra`의 `scripts/register-schemas.sh`가 고정한 커밋의 도구를 로컬 레지스트리에 실행한다. 같은 스키마를 다시 등록해도 레지스트리가 기존 버전을 돌려주므로 멱등이다.
- **`loadgen`의 구조**: 이벤트 생성(시드, 건수, 기준 시각을 받는 순수 함수)과 전송(Kafka 어댑터)을 나눈다. 시계와 난수는 주입한다. 호스트에서 실행하고 접속 정보는 환경변수로 받는다.
- **잡의 구조**: `jobs/bronze-behavior/`. 레코드를 행으로 바꾸는 변환은 `rule/`의 순수 클래스, 토폴로지는 source와 sink를 인자로 받는다(`flink.md`).
- **이미지**: `streaming`의 CI가 `main` 커밋마다 `ghcr.io/tidelake-data/streaming:<커밋>`을 만든다(공개). `infra`의 `environments/local/images.yaml`이 그 커밋을 고정하고 Argo CD가 `FlinkDeployment`를 반영한다.
- **계정**: 서비스마다 따로 둔다.

| 대상 | 계정 | 권한 |
| --- | --- | --- |
| Kafka | `loadgen`, `streaming`(2단계에 있음) | 쓰기, 읽기 |
| 스키마 레지스트리 | `contracts`, `loadgen`, `streaming` | 인증만(역할별 권한 없음) |
| Polaris | `streaming`, `e2e` | bronze 쓰기, 읽기 전용 |
| S3 | `polaris`, `streaming`, `e2e` | `lakehouse` 읽기·쓰기, `lakehouse`와 `flink-state` 읽기·쓰기, `lakehouse` 읽기 |

- **Polaris 초기 설정**(카탈로그, 계정, 역할)은 관리 API를 부르는 멱등한 Job으로 하고 Argo CD가 반영한다. 계정의 비밀값은 `scripts/secrets.sh`가 만든다.
- **자격 증명 전달**: SeaweedFS에는 STS가 없어 Polaris가 임시 자격 증명을 내려 주지 않는다(`stsUnavailable`). 잡과 e2e는 자기 S3 키를 직접 쓴다.
- **호스트 포트**: 카탈로그용 8181을 추가한다. kind의 포트 매핑이 바뀌므로 기존 로컬 클러스터는 지우고 다시 띄워야 한다.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `contracts` | 스키마 등록 도구와 테스트(INGEST-R7). `VERSION`은 올리지 않는다(스키마 변경 없음) |
| `infra` | CloudNativePG, Polaris, Flink 오퍼레이터, `FlinkDeployment`, 버킷과 S3 신원, 레지스트리 계정, 인증서, 포트 8181, 등록 스크립트, 메모리 예산 13GiB(INFRA-R8, R15~R17) |
| `loadgen` | 새 레포. 생성기와 전송, CLI(INGEST-R8~R11) |
| `streaming` | 새 레포. `bronze-behavior` 잡, 이미지 빌드(BRONZE-R1~R3) |
| `platform` | 두 레포의 하네스 설정과 CI 원본(Python, Java·Flink), hook의 Java 지원, `e2e/`의 건수 비교와 처리량 측정(BRONZE-R4, R5), 현재 동작 문서 `BRONZE.md` |

순서: `contracts` → `infra`(기반) → `loadgen`, `streaming`(병행) → `infra`(잡 배포) → `platform`(e2e, 문서).

## 자원 예산 (INFRA-R8)

| 구성 요소 | 메모리 상한 |
| --- | --- |
| 2단계 구성 | 약 6.2Gi |
| CloudNativePG 오퍼레이터, PostgreSQL 1대 | 256Mi, 512Mi |
| Polaris | 1Gi |
| Flink 오퍼레이터 | 512Mi |
| Flink JobManager, TaskManager 1대 | 1.5Gi, 2Gi |
| 합계 | 약 12Gi (상한 13GiB) |

32GB 장비 기준이다. 메모리 16GB 장비에서는 전체가 뜨지 않을 수 있다.

## 구현 전에 실측으로 확인할 것

조사에서 문서로 확인하지 못했다. `infra` 작업의 첫 순서로 확인하고, 안 되면 구현을 멈추고 이 설계를 먼저 고친다.

| 항목 | 안 될 때의 대안 |
| --- | --- |
| Polaris가 파드에서 직접 HTTPS를 여는지 | TLS를 종단하는 프록시 컨테이너를 같은 파드에 둔다 |
| Polaris가 메모리 1Gi 안에서 도는지 | 상한을 올리고 예산을 다시 계산한다 |
| Flink S3 플러그인과 Iceberg의 AWS 클라이언트가 로컬 CA를 신뢰하게 하는 방법 | 초기화 컨테이너가 CA로 JVM 트러스트스토어를 만들어 넘긴다(가장 유력) |
| SeaweedFS 4.57이 AWS SDK 2.54의 기본 체크섬 업로드를 받는지 | SeaweedFS를 올리거나 클라이언트의 체크섬 설정을 조정한다 |
| 레지스트리 클라이언트 7.5.3과 서버 8.4.1, 오퍼레이터 1.16.1과 Kubernetes 1.37의 호환 | 버전을 조정한다 |

## 검토한 대안

| 대안 | 버린 이유 |
| --- | --- |
| Lakekeeper | 자체 계정 발급이 없어 외부 인증 서버나 쿠버네티스 토큰이 필요하고, 호스트의 e2e가 붙기 어렵다 |
| Nessie, Gravitino | 외부 인증 서버가 필요하다. Gravitino는 기본 힙만 1GiB다 |
| Polaris를 메모리 저장소로 | 재시작하면 테이블 목록이 사라지고 운영과 방식이 다르다 |
| 생산자의 스키마 자동 등록 | 계약 검사를 거치지 않은 스키마가 들어올 수 있다 |
| `loadgen`을 클러스터 안 Job으로 | 3단계에는 호스트 실행으로 충분하다. 부하를 키우는 8단계에서 옮긴다 |
| 실험 단계의 `IcebergSink` | 새 기능은 이쪽에 들어가지만 아직 실험 표기다. 4단계 설계에서 다시 본다 |

## 장애 시 동작

정상 경로만 검증하지만, 실패가 조용히 넘어가지 않게 한다.

- 등록된 스키마가 없음: `loadgen`은 보내지 않고 실패한다. 잡은 역직렬화에 실패해 재시작을 반복하고 오퍼레이터의 상태에 드러난다.
- 읽을 수 없는 메시지: 잡이 실패한다(격리는 4단계). bronze에 잘못된 행이 들어가지 않는다.
- 카탈로그나 S3에 닿지 않음: 체크포인트가 실패하고 커밋되지 않는다. 복구되면 마지막 체크포인트부터 다시 읽는다.
- e2e가 제한 시간 안에 건수가 맞지 않음: 보낸 건수, 쌓인 건수, 빠지거나 겹친 `event_id`의 수를 출력하고 실패한다.

## 성능 목표와 측정 방법

목표 수치는 없다. e2e의 측정 명령이 N건(기본 100,000)을 보내고, 첫 전송부터 bronze의 건수가 N이 될 때까지의 시간과 초당 건수를 출력해 결과 파일로 남긴다. 이 값이 4단계 이후 회귀 비교의 기준선이다.
