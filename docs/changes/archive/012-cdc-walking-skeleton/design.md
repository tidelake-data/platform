---
spec: 012
status: 승인   # 초안 → 승인
---

# 012 설계

## 데이터 흐름

```
loadgen ──SQL──▶ PostgreSQL commerce-db (public.products)
                    │ 논리 복제(pgoutput, publication products_cdc)
                    ▼
          Kafka Connect(Debezium 3.8.0.Final) ──Avro──▶ commerce.cdc.products.v1 (키 product_id)
                                                          │
                                           Flink 잡 silver-products
                                                          ▼
                                            Iceberg silver.products (product_id마다 한 행)
```

- **원천 DB**: 네임스페이스 `commerce`의 CloudNativePG `Cluster` `commerce-db`(PostgreSQL 18.7, 1대). DB를 처음 만들 때의 SQL이 역할(`loadgen`, `debezium`, `e2e`), 테이블, 권한, publication, 초기 상품 100건(CDC-R5의 검증용)을 만든다. 테이블은 `REPLICA IDENTITY FULL`로 둬 삭제 레코드가 지워지기 전의 행 전체를 가진다. 호스트에는 `localhost:5433`으로 연다(NodePort 32432).
- **커넥터**: Strimzi의 `KafkaConnect`(1대)와 `KafkaConnector`. 변환은 차례로 `ExtractNewRecordState`(봉투를 펼치고 `__op`, `__lsn`, `__source_ts_ms`를 더한다. 삭제는 `rewrite`로 값이 있는 레코드가 된다), `ReplaceField`(이름을 `op`, `source_lsn`, `source_ts_ms`로 바꾸고 `__deleted`를 뺀다), `SetSchemaMetadata`(레코드 이름을 계약의 이름으로), `RegexRouter`(토픽 이름), 키는 `ExtractField`로 `product_id` 문자열만 남긴다.
- **스키마**: 값은 Confluent Avro 컨버터로 쓴다. `auto.register.schemas=false`, `use.latest.version=true`라서 레지스트리의 최신 스키마(계약)로만 쓴다. 커넥터가 만드는 필드의 순서와 타입이 계약과 같아야 한다.
- **잡**: Kafka source(그룹 `streaming-silver-products`, 처음에는 맨 앞부터) → `product_id`별로 가장 큰 `source_lsn`을 상태에 두고 그보다 작은 레코드를 버린다 → `op`가 `d`면 삭제, 아니면 고쳐 쓰기(upsert)로 `FlinkSink`에 보낸다. 체크포인트마다 커밋한다.

## 계약 변경

| 스키마·토픽·API | 변경 | 수준 |
| --- | --- | --- |
| `schemas/avro/commerce/cdc/ProductChange.avsc` | 추가. 필드는 `product_id`, `name`, `category`, `price`(long), `status`, `updated_at`(문자열, ISO-8601 UTC), `op`, `source_lsn`, `source_ts_ms` | minor(0.4.0) |
| `topics.toml`의 `commerce.cdc.products.v1` | 추가. 키 `product_id` | minor |
| `sources.toml`의 `commerce.public.products` | 추가. 컬럼 이름·SQL 타입·null 허용, 기본 키, 싣는 토픽 | minor |

`updated_at`이 문자열인 것은 Debezium이 `timestamptz`를 ISO 문자열로 내보내기 때문이다. silver 테이블에서는 시각 타입으로 바꾼다.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `contracts` | 위 표. `contract_check.py`에 원천 테이블 검사(컬럼과 스키마 필드의 이름·순서 대응, 기본 키가 토픽의 키) |
| `infra` | `platform/commerce/`(DB), `platform/cdc/`(KafkaConnect, KafkaConnector), 토픽과 Kafka 사용자 `connect`, `streaming`의 읽기 권한, `connectors/connect-image/`와 `images.sh`의 빌드, `secrets.sh`의 DB 계정, 잡 `silver-products`의 값 파일, kind의 포트 5433, 자원 조정, 한도 22GiB, 테스트의 `psycopg` |
| `streaming` | `jobs/silver-products`(모델, 순서 판정, 행 변환, 토폴로지), Dockerfile에 jar 추가 |
| `loadgen` | `products` 묶음(변경 생성, PostgreSQL 어댑터 `psycopg`), 명령 `products` |
| `platform` | `e2e/test_cdc_pipeline.py`, 현재 동작 문서 `CDC.md`, `INFRA.md` |

**Connect 이미지**: `quay.io/strimzi/kafka:1.4.0-kafka-4.4.0`에 Debezium PostgreSQL 플러그인(Maven Central, sha512 확인)과 Confluent Avro 컨버터 8.4.1(의존성 포함)을 넣는다. 잡 이미지처럼 `images.sh`가 빌드해 Harbor의 `tidelake/connect`에 올리고, 태그는 `images.yaml`에 고정한다.

**자원**(계속 떠 있는 컨테이너 50개, 메모리 22GiB, CPU 12코어 이하). 근거는 2026-12-23 지표의 10시간 최대값이다.

| 더하는 것 | 메모리 상한 | CPU 상한 |
| --- | --- | --- |
| `commerce-db` | 192Mi | 150m |
| Kafka Connect(힙 384m) | 640Mi | 400m |
| `silver-products` JobManager | 896Mi | 400m |
| `silver-products` TaskManager | 1024Mi | 400m |

| 낮추는 것 | 메모리(최대 사용량) | CPU(최대 사용량) |
| --- | --- | --- |
| bronze JobManager | 1536 → 1024Mi(1096Mi, 힙은 설정이 정한다) | |
| bronze TaskManager | 1536 → 1280Mi(989Mi) | |
| gold TaskManager | 2048 → 1792Mi(1543Mi) | |
| Flink 오퍼레이터, 웹훅 | 1024 → 896Mi(810Mi), 512 → 416Mi(356Mi) | |
| Prometheus | 512 → 384Mi(284Mi) | 400 → 200m(0.08) |
| Harbor registry, core, jobservice | 256 → 128Mi(39Mi) | 200 → 100m, 200 → 100m, 150 → 100m |
| 카탈로그·저장소의 PostgreSQL | 256 → 192Mi(81Mi, 78Mi) | |
| Polaris | 768 → 640Mi(511Mi) | |
| Kafka, ClickHouse | | 700 → 500m(0.35), 650 → 500m(0.37) |
| Strimzi 오퍼레이터, Flink 웹훅 | | 500 → 300m(0.16), 150 → 100m |
| Argo CD server·redis, 스키마 레지스트리, ClickHouse 오퍼레이터 | | 200 → 100m, 100 → 50m, 350 → 250m, 150 → 100m |

## 검토한 대안

| 대안 | 장점 | 단점 | 선택 |
| --- | --- | --- | --- |
| Strimzi의 `build`로 Connect 이미지 만들기 | 선언만으로 끝난다 | 사설 CA 저장소에 올리는 절차가 문서에 없다(Buildah). 빌드 Pod가 클러스터 자원을 쓴다 | 버림 |
| Debezium 기본 봉투 그대로 | 변환이 없다 | 계약이 Debezium 내부 구조(`source` 묶음)에 묶인다 | 버림 |
| Apicurio 컨버터 | Debezium이 함께 배포한다 | 레지스트리가 Confluent라 호환 모드 설정이 더 든다 | 버림 |
| `REPLICA IDENTITY DEFAULT` | WAL이 작다 | 삭제 레코드의 나머지 컬럼이 비어, null을 허용하지 않는 필드를 채우는 방식이 문서에 없다 | 버림 |
| Connect 내부 토픽을 `KafkaTopic`으로 선언 | 토픽이 모두 선언에 있다 | INFRA-R4의 검사는 선언과 계약의 토픽이 같아야 한다. `_schemas`처럼 구성 요소가 스스로 만들게 한다 | 버림 |

## 장애 시 동작

- **커넥터가 죽는다**: Connect가 오프셋을 Kafka에 두고, PostgreSQL의 복제 슬롯이 읽지 않은 WAL을 붙잡는다. 다시 뜨면 이어 읽는다. 같은 변경이 다시 올 수 있고, 잡이 `source_lsn`으로 걸러 결과는 같다. 오래 죽어 있으면 WAL이 쌓인다(감시는 6단계).
- **계약과 다른 레코드**: 컨버터가 직렬화에 실패해 커넥터 태스크가 실패한다. 잡이 해독하지 못한 레코드는 잡을 실패시킨다(격리는 6단계).
- **잡이 죽는다**: 체크포인트에서 다시 시작한다. 다시 읽은 레코드는 같은 키의 같은 값으로 고쳐 쓰므로 결과가 같다.
- **삭제된 키의 상태**: `product_id`마다 숫자 하나가 남는다. 지우지 않는다(지운 뒤에 옛 레코드가 다시 오면 되살아난다).

## 실측 결과

2026-12-24에 새 클러스터에서 확인했다(`infra`의 `tests/cluster/test_cdc.py` 11건, 메인의 CDC e2e 통과).

- 변환을 거친 레코드의 필드 순서·타입·null 허용이 계약과 같고 `latest.compatibility.strict`가 통과한다.
- 컨버터의 PEM 신뢰 저장소와 Debezium의 `verify-full`이 로컬 CA로 동작한다.
- Confluent 컨버터 8.4.1이 Connect 4.4.0에서 뜨고, Connect 이미지가 빌드된다.
- CloudNativePG가 초기 SQL로 만든 역할에 `managed.roles`의 비밀번호를 붙인다.
- 새 클러스터에서 드러난 것: 대시보드 ConfigMap의 반영 순서(변경 008), `streaming`의 `.dockerignore`, 이미지를 올릴 때 Harbor nginx의 메모리 부족(64 → 128Mi, `registryctl` 128 → 96Mi). 모두 고쳤다.

## 성능 목표와 측정 방법

목표 수치는 두지 않는다. CDC-R10의 검증이 마지막 커밋부터 silver가 일치할 때까지의 시간을 `e2e/results/cdc.json`에 남긴다. 실측은 변경 10,000건에 9.8초, 잡을 다시 배포한 직후에는 44.1초다.
