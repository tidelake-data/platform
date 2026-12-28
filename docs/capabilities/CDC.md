# CDC: 변경 데이터 수집

원천 DB 테이블 셋(`products`, `customers`, `orders`)의 삽입, 수정, 삭제를 Kafka를 거쳐 Iceberg에 반영한다. silver의 테이블은 원천 테이블과 같은 행을 가진다.
변경 이력을 쌓는 bronze의 요구사항은 [`BRONZE.md`](BRONZE.md)(R10~R13), 격리와 장애 대응은 [`CDCOPS.md`](CDCOPS.md), 이벤트와의 결합은 [`ENRICH.md`](ENRICH.md)에 있다. 원천 DB와 커넥터의 선언도 이 영역에 둔다.

- 관련 레포: `contracts`, `infra`, `loadgen`, `streaming`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/CDC.md`](../trace/CDC.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| CDC-R1 | 원천 PostgreSQL은 Argo CD가 반영하고, TLS와 인증된 접속만 받는다. |
| CDC-R2 | 원천 DB의 계정은 용도마다 따로 두고, 자기에게 허용된 동작만 할 수 있다. `loadgen`은 테이블 셋의 읽기와 쓰기, 커넥터는 읽기와 복제, `e2e`는 읽기만, `migrator`는 테이블 정의의 변경이다. |
| CDC-R3 | `contracts`는 원천 테이블 셋(`products`, `orders`, `customers`)의 정의와, 테이블마다 변경 레코드의 Avro 스키마와 토픽 `commerce.cdc.<테이블>.v1`(메시지 키는 기본 키)을 정의한다. |
| CDC-R4 | 변경 수집 커넥터는 선언으로 배포한다. 커넥터는 스키마를 등록하지 않고 `contracts`가 등록한 스키마로만 쓴다. |
| CDC-R5 | 커넥터가 뜨기 전에 테이블 셋에 있던 행은 한 행에 한 건씩 그 테이블의 토픽에 들어온다. |
| CDC-R6 | 커넥터가 뜬 뒤 테이블 셋에 커밋된 삽입, 수정, 삭제는 한 건마다 변경 레코드 하나로 그 테이블의 토픽에 들어온다. 레코드는 동작 종류, 바뀐 뒤의 값(삭제는 지워지기 전의 값), 원천의 커밋 순서를 가리는 위치 값을 가진다. |
| CDC-R7 | 스트리밍 잡은 토픽마다 이어 읽어 Iceberg 테이블 `silver.<테이블>`에 기본 키마다 최신 값 하나를 둔다. 원천에서 삭제된 키의 행은 없다. |
| CDC-R8 | CDC 토픽을 읽는 잡은 선언으로 배포하고, 이미지는 `streaming`의 커밋으로 고정해 클러스터의 이미지 저장소에서 받는다. |
| CDC-R9 | `loadgen`은 시드와 건수를 받아 테이블 셋에 삽입, 수정, 삭제를 만든다. 같은 시드는 같은 변경 순서를 만든다. |
| CDC-R10 | 실제 클러스터에서 `loadgen`이 변경을 만든 뒤, 테이블 셋 각각에 대해 `silver.<테이블>`의 행 집합(모든 컬럼의 값)이 그 시점의 원천 테이블과 같다. |
| CDC-R11 | `loadgen`이 넣는 주문의 `customer_id`와 `product_id`는 넣는 시점에 원천 테이블에 있는 값이다. |

## 현재 동작

- **흐름**: `loadgen` → PostgreSQL `commerce-db` → Debezium 커넥터 `commerce` → 토픽 `commerce.cdc.<테이블>.v1` → Flink 잡 `cdc-tables` → Iceberg `bronze.cdc_<테이블>`과 `silver.<테이블>`.
- **계약**: 원천 테이블의 컬럼과 기본 키는 `repos/contracts/sources.toml`, 변경 레코드는 `ProductChange.avsc`, `CustomerChange.avsc`, `OrderChange.avsc`에 있다. 레코드는 테이블의 컬럼에 `op`(동작 종류), `source_lsn`(위치 값), `source_ts_ms`(커밋 시각)를 더한 한 겹이다. 시각 컬럼은 ISO-8601 UTC 문자열, 숫자 컬럼은 모두 `long`이다. 컬럼과 필드의 이름·순서가 어긋나면 `contract_check.py`가 실패한다.
- **원천 테이블**: 회원에는 개인 정보 컬럼을 두지 않는다. 주문 하나는 상품 하나를 가리킨다. 테이블 사이에 외래 키가 없어 주문이 가리키는 회원과 상품을 지울 수 있다.
- **원천 DB**: `repos/infra/platform/commerce/postgres.yaml`. CloudNativePG의 PostgreSQL 18.7 한 대다. DB를 처음 만들 때의 SQL이 계정 셋(`loadgen`, `debezium`, `e2e`), 테이블 셋, 권한, publication `commerce_cdc`, 테이블마다 초기 행 100건을 만든다. 이 SQL은 다시 실행되지 않으므로 테이블을 더하려면 클러스터를 새로 만든다. 계정 `migrator`는 `managed.roles`로 선언해 떠 있는 클러스터에도 생긴다. 테이블은 `REPLICA IDENTITY FULL`이라 삭제 레코드가 지워지기 전의 행 전체를 가진다.
- **접속점**: 호스트에서는 `localhost:5433`이다. TLS(`verify-full`, 로컬 CA)와 비밀번호가 필요하다. 접속 정보는 `up.sh`가 `repos/infra/.env.local`에 쓴다(`COMMERCE_DB_*`).
- **커넥터**: `repos/infra/platform/cdc/templates/connect.yaml`. Strimzi의 `KafkaConnect` `cdc`(한 대)와 `KafkaConnector` `commerce` 하나가 테이블 셋을 읽는다. 복제 슬롯도 하나(`debezium_commerce`)다. 테이블마다 슬롯을 두면 변경이 없는 테이블의 슬롯 때문에 변경 기록(WAL)이 쌓인다.
  - Debezium의 봉투를 펼쳐 한 겹 레코드로 바꾸고, 삭제도 값이 있는 레코드로 보낸다. 스키마 이름과 메시지 키는 토픽 이름 조건(predicate)으로 테이블마다 정한다.
  - 스키마 자동 등록을 끄고 레지스트리의 최신 스키마로만 쓴다(R4). 계약과 다른 레코드는 커넥터 태스크를 실패시킨다.
  - 처음 뜨면 테이블 전체를 읽고(초기 스냅숏) 그 뒤로는 복제 슬롯으로 이어 읽는다. 커넥터가 멈춰 있는 동안 PostgreSQL은 WAL을 1GB까지 지우지 않는다(CDCOPS-R9).
- **잡**: `repos/streaming/jobs/cdc-tables`. 다룰 원천은 환경변수 `CDC_SOURCES`로 받고, 테이블의 이름, 토픽, 기본 키, 타입은 빌드 때 실은 계약에서 읽는다. 테이블마다 같은 가지를 만든다. 레코드를 bronze에 추가하고, 기본 키마다 반영한 가장 큰 `source_lsn`보다 작은 레코드는 버린 뒤 silver에서 `op`가 삭제면 행을 지우고 아니면 고쳐 쓴다. 체크포인트(10초)마다 커밋한다. 해독하지 못하거나 규칙을 어긴 레코드는 격리한다([`CDCOPS.md`](CDCOPS.md)).
- **테이블**: `silver.<테이블>`의 식별자는 기본 키이고 나누지 않는다. 컬럼은 원천의 컬럼과 `source_lsn`이며 원천 타입이 `timestamptz`인 컬럼은 시각 타입이다. 없으면 잡이 계약으로 만든다.
- **변경 생성**: `uv run python -m tidelake_loadgen.commerce --count N --seed S --id-prefix P`. `--count`는 테이블마다의 건수다. 변경 하나가 트랜잭션 하나다. 이 실행이 넣은 행만 수정하고 삭제하며, 주문은 그 시점에 있는 회원과 상품을 고른다(R11).
- **배포**: 잡은 `repos/infra`의 `streaming-job` 차트로 세 번째로 뜬다(gold 잡이 `bronze.cdc_<테이블>`을 읽는다). 컨테이너 수와 자원 상한 합은 변경 012와 같다([`INFRA.md`](INFRA.md)의 R8).
- **검사 시점**: 계약은 `contracts`, 변경 생성은 `loadgen`, 순서 판정과 잡 전체(재시작 포함)는 `streaming`의 미니 클러스터로 매 PR에서 본다(R3, R7, R9, R11). 선언은 `infra`의 정적 검사가, 실제 클러스터의 R1, R2, R4~R6, R8은 `infra`의 `tests/cluster/test_cdc.py`가 본다. R10은 메인의 `e2e/test_cdc_pipeline.py`가 테이블마다 변경 10,000건을 만든 뒤 행 단위로 비교하고, 걸린 시간을 `e2e/results/cdc.json`에 남긴다(손으로 실행한다).
- **실측**(2026-12-26, 로컬): 테이블마다 변경 10,000건 뒤 silver 셋이 원천과 일치했다. 마지막 커밋부터 일치까지 64.5~67.0초였다. 잡이 뜬 직후의 첫 실행은 173~304초로 기준(300초)에 가깝다(2026-12-26, 12-27). 그동안 TaskManager가 CPU 상한(0.4코어)에 닿아 주기의 70~100%가 제한에 걸리고 체크포인트 하나가 3분 넘게 걸린다.

## 아직 없는 것

- 이 경로에 남은 것은 [`CDCOPS.md`](CDCOPS.md)의 같은 절에 있다.
