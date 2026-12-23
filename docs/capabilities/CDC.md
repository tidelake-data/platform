# CDC: 변경 데이터 수집

원천 DB 테이블의 삽입, 수정, 삭제를 Kafka를 거쳐 Iceberg silver에 반영한다. silver의 테이블은 원천 테이블과 같은 행을 가진다.
지금은 테이블 하나(`products`)만 다룬다. 원천 DB와 커넥터의 선언도 이 영역에 둔다(`INFRA.md`가 문서 상한에 닿아 있다).

- 관련 레포: `contracts`, `infra`, `loadgen`, `streaming`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/CDC.md`](../trace/CDC.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| CDC-R1 | 원천 PostgreSQL은 Argo CD가 반영하고, TLS와 인증된 접속만 받는다. |
| CDC-R2 | 원천 DB의 계정은 용도마다 따로 두고, 자기에게 허용된 동작만 할 수 있다. `loadgen`은 `products`의 읽기와 쓰기, 커넥터는 읽기와 복제, `e2e`는 읽기만이다. |
| CDC-R3 | `contracts`는 원천 테이블 `products`의 정의, 변경 레코드의 Avro 스키마, 토픽 `commerce.cdc.products.v1`(메시지 키 `product_id`)을 정의한다. |
| CDC-R4 | 변경 수집 커넥터는 선언으로 배포한다. 커넥터는 스키마를 등록하지 않고 `contracts`가 등록한 스키마로만 쓴다. |
| CDC-R5 | 커넥터가 뜨기 전에 `products`에 있던 행은 한 행에 한 건씩 토픽에 들어온다. |
| CDC-R6 | 커넥터가 뜬 뒤 `products`에 커밋된 삽입, 수정, 삭제는 한 건마다 변경 레코드 하나로 토픽에 들어온다. 레코드는 동작 종류, 바뀐 뒤의 값(삭제는 지워지기 전의 값), 원천의 커밋 순서를 가리는 위치 값을 가진다. |
| CDC-R7 | 잡 `silver-products`는 토픽을 이어 읽어 Iceberg 테이블 `silver.products`에 `product_id`마다 최신 값 하나를 둔다. 원천에서 삭제된 `product_id`의 행은 없다. |
| CDC-R8 | `silver-products` 잡은 선언으로 배포하고, 이미지는 `streaming`의 커밋으로 고정해 클러스터의 이미지 저장소에서 받는다. |
| CDC-R9 | `loadgen`은 시드와 건수를 받아 `products`에 삽입, 수정, 삭제를 만든다. 같은 시드는 같은 변경 순서를 만든다. |
| CDC-R10 | 실제 클러스터에서 `loadgen`이 변경을 만든 뒤, `silver.products`의 행 집합(모든 컬럼의 값)이 그 시점의 원천 테이블과 같다. |

## 현재 동작

- **흐름**: `loadgen` → PostgreSQL `commerce-db`(`public.products`) → Debezium 커넥터 → 토픽 `commerce.cdc.products.v1` → Flink 잡 `silver-products` → Iceberg `silver.products`.
- **계약**: 원천 테이블의 컬럼(이름, PostgreSQL 타입, null 허용)과 기본 키는 `repos/contracts/sources.toml`, 변경 레코드는 `ProductChange.avsc`에 있다. 레코드는 테이블의 컬럼 여섯(`product_id`, `name`, `category`, `price`, `status`, `updated_at`)에 `op`(동작 종류), `source_lsn`(위치 값), `source_ts_ms`(커밋 시각)를 더한 한 겹이다. `updated_at`은 ISO-8601 UTC 문자열이다. 컬럼과 필드의 이름·순서가 어긋나면 `contract_check.py`가 실패한다.
- **원천 DB**: `repos/infra/platform/commerce/postgres.yaml`. CloudNativePG의 PostgreSQL 18.7 한 대이고 네임스페이스는 `commerce`다. DB를 처음 만들 때의 SQL이 계정 셋, 테이블, 권한, publication `products_cdc`, 초기 상품 100건(`seed-000001`~`seed-000100`)을 만든다. 초기 상품은 커넥터가 뜨기 전에 있던 행이라 새 클러스터마다 초기 스냅숏(R5)이 검증된다. 테이블은 `REPLICA IDENTITY FULL`이라 삭제 레코드가 지워지기 전의 행 전체를 가진다.

| 계정 | 할 수 있는 것 | 쓰는 곳 |
| --- | --- | --- |
| `loadgen` | `products`의 조회, 삽입, 수정, 삭제 | 부하 생성기 |
| `debezium` | `products`의 조회, 복제 | 커넥터 |
| `e2e` | `products`의 조회 | 검증 |

- **접속점**: 호스트에서는 `localhost:5433`이다. TLS(`verify-full`, 로컬 CA)와 비밀번호가 필요하다. 접속 정보는 `up.sh`가 `repos/infra/.env.local`에 쓴다(`COMMERCE_DB_*`).
- **커넥터**: `repos/infra/platform/cdc/connect.yaml`. Strimzi의 `KafkaConnect` `cdc`(한 대)와 `KafkaConnector` `products`다. 이미지는 `connectors/connect-image/`에서 빌드한 것으로 Debezium 3.8.0.Final과 Confluent Avro 컨버터 8.4.1이 들어 있고, `up.sh`가 클러스터의 이미지 저장소에 올린다.
  - Debezium의 봉투를 펼쳐 한 겹 레코드로 바꾸고, 삭제도 값이 있는 레코드로 보낸다. 키는 `product_id` 문자열이다.
  - 스키마 자동 등록을 끄고 레지스트리의 최신 스키마로만 쓴다(R4). 계약과 다른 레코드는 직렬화에 실패해 커넥터 태스크가 실패한다.
  - 처음 뜨면 테이블 전체를 읽고(초기 스냅숏) 그 뒤로는 복제 슬롯 `debezium_products`로 변경을 이어 읽는다. 커넥터가 멈춰 있는 동안 PostgreSQL은 읽지 않은 변경 기록(WAL)을 지우지 않는다.
- **잡**: `repos/streaming/jobs/silver-products`. 토픽을 맨 앞부터 읽는다. `product_id`마다 반영한 가장 큰 `source_lsn`을 상태에 두고, 그보다 작은 레코드는 버린다. `op`가 삭제면 행을 지우고 아니면 고쳐 쓴다(upsert, 쓰는 병렬도 1). 체크포인트(10초)마다 커밋한다. 해독하지 못한 레코드는 잡을 실패시킨다.
- **테이블**: `silver.products`. 식별자는 `product_id`이고 나누지 않는다. 컬럼은 원천의 여섯 컬럼과 `source_lsn`이다. `updated_at`은 시각 타입이다. 테이블이 없으면 잡이 계약의 스키마로 만든다.
- **변경 생성**: `uv run python -m tidelake_loadgen.products --count N --seed S --id-prefix P`. 기본 비율은 삽입 0.3, 수정 0.6, 삭제 0.1이다. 변경 하나가 트랜잭션 하나다. 이 실행이 넣은 상품만 수정하고 삭제하며, 같은 접두사로 두 번 실행하면 기본 키 오류로 멈춘다.
- **배포**: 잡은 `repos/infra`의 `streaming-job` 차트로 네 번째로 뜬다. 원천 DB, Connect, 잡 넷이 더해져 계속 떠 있는 컨테이너는 50개다([`INFRA.md`](INFRA.md)의 R8).
- **검사 시점**: 계약은 `contracts`, 변경 생성은 `loadgen`, 순서 판정과 잡 전체(재시작 포함)는 `streaming`의 미니 클러스터로 매 PR에서 본다(R3, R7, R9). 선언은 `infra`의 정적 검사가, 실제 클러스터의 R1, R2, R4~R6, R8은 `infra`의 `tests/cluster/test_cdc.py`가 본다. R10은 메인의 `e2e/test_cdc_pipeline.py`가 변경 10,000건을 만든 뒤 테이블 전체를 행 단위로 비교하고, 일치까지 걸린 시간을 `e2e/results/cdc.json`에 남긴다(손으로 실행한다).
- **실측**(2026-12-24, 로컬): 변경 10,000건(삽입 2,984, 수정 6,048, 삭제 968) 뒤 `silver.products` 2,116행이 원천과 일치했다. 마지막 커밋부터 일치까지 9.8초였다(잡을 다시 배포한 직후에는 44.1초).

## 아직 없는 것

- 주문·회원 테이블, 이벤트와의 결합, CDC의 bronze(변경 이력): 6단계.
- 해독하지 못한 레코드의 격리, 커넥터 중단과 WAL 누적의 감시·경보, 원천 스키마 변경, Pod 장애 복구의 실제 클러스터 검증: 6단계.
