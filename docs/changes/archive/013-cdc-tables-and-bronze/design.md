---
spec: 013
status: 승인
---

# 013 설계

## 데이터 흐름

```
loadgen(commerce) → PostgreSQL commerce-db: products, customers, orders
  → Debezium 커넥터 commerce(복제 슬롯 하나, publication commerce_cdc)
  → 토픽 commerce.cdc.{products,customers,orders}.v1
  → Flink 잡 cdc-tables(테이블마다 같은 가지 하나)
      ├─ bronze.cdc_<테이블>  : 레코드마다 한 행, 추가만
      └─ silver.<테이블>      : 기본 키마다 최신 값 하나, 삭제는 행을 지운다
```

- 잡 하나가 테이블 셋을 모두 다룬다. 테이블마다 source → 해독 → (bronze 추가) + (키별 최신 판정 → silver 고쳐 쓰기)의 가지를 만든다. 가지의 연산자 uid는 `cdc-<테이블>-…`이다.
- 잡은 테이블의 이름, 토픽, 기본 키, 컬럼 타입을 코드에 적지 않는다. 빌드 때 실은 계약(`sources.toml`, `topics.toml`, 스키마)에서 읽고, 어느 원천을 다룰지는 환경변수 `CDC_SOURCES`(쉼표로 나눈 원천 이름)로 받는다. 테이블을 더할 때 `streaming`의 코드는 바뀌지 않는다.
- bronze의 행은 계약의 필드 전부(값 그대로, 시각도 문자열 그대로), 커밋 시각 컬럼 `source_committed_at`(`source_ts_ms`를 시각 타입으로 옮긴 것, 파티션의 기준), Kafka의 `kafka_partition`, `kafka_offset`, `kafka_timestamp`다. Iceberg는 정수 컬럼을 날짜로 나누지 못해 시각 컬럼을 하나 더 둔다.
- silver의 행은 지금과 같다. 원천의 컬럼과 `source_lsn`이고, 원천 타입이 `timestamptz`인 컬럼은 시각 타입이다(지금은 `updated_at`이라는 이름으로 판정한다. 계약의 타입으로 판정하게 바꾼다).

## 계약 변경

| 스키마·토픽·API | 변경 | 수준 |
| --- | --- | --- |
| `CustomerChange.avsc`, `OrderChange.avsc` | 새 스키마 | minor |
| 토픽 `commerce.cdc.customers.v1`(키 `customer_id`), `commerce.cdc.orders.v1`(키 `order_id`) | 추가 | minor |
| `sources.toml`의 `commerce.public.customers`, `commerce.public.orders` | 추가 | minor |

`VERSION`은 0.5.0이 된다. 숫자 컬럼은 모두 `bigint`(Avro `long`)다. 타입을 하나로 두어 커넥터와 잡의 타입 대응을 늘리지 않는다.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `contracts` | 스키마 둘, 토픽 둘, 원천 둘, 예시, `VERSION` 0.5.0. 원천 검사는 그대로 쓴다. |
| `loadgen` | 패키지 `products`를 `commerce`로 바꾼다. 한 실행이 테이블 셋에 차례로 변경을 만든다(`--count`는 테이블마다의 건수). 주문은 그 시점에 살아 있는 회원과 상품을 고른다. 마지막 남은 회원과 상품은 지우지 않는다. |
| `streaming` | 모듈 `jobs/silver-products`를 `jobs/cdc-tables`로 바꾸고 테이블을 계약에서 읽게 한다. `libs/serialization`에 `ContractSources`(계약의 원천 읽기)를 더한다. |
| `infra` | 원천 DB에 테이블 둘, 권한, 초기 행 100건씩, publication `commerce_cdc`. 커넥터 `products`를 `commerce`로 바꾸고 테이블 셋을 읽는다. 토픽 둘과 권한. 잡 `silver-products`를 `cdc-tables`로 바꾼다. |
| 메인 | `e2e/`가 테이블 셋과 bronze를 대조한다(CDC-R10, BRONZE-R12, R13). |

## 커넥터

- 커넥터는 하나이고 복제 슬롯도 하나(`debezium_commerce`)다. 테이블마다 커넥터를 두면 변경이 없는 테이블의 슬롯이 앞으로 가지 못해, 다른 테이블의 변경 기록(WAL)이 지워지지 않고 쌓인다.
- 테이블마다 달라야 하는 것은 스키마 이름과 메시지 키 둘이다. Kafka Connect의 조건(predicate, `TopicNameMatches`)으로 테이블마다 `SetSchemaMetadata`와 `ExtractField$Key`를 건다. 토픽 이름을 바꾸는 `route`는 조건 판정 뒤에 둔다.
- 이름표(`topic.prefix: commerce`)는 그대로다.

## 자원

잡 수와 컨테이너 수가 그대로라 상한 합(22GiB, 12코어)이 바뀌지 않는다. `cdc-tables`의 JobManager 896Mi와 TaskManager 1Gi는 `silver-products`의 값을 그대로 쓴다. 한 TaskManager에 Iceberg 쓰기가 여섯 개 생기므로 메모리가 모자라는지는 클러스터 검증에서 본다. 모자라면 다른 컨테이너를 낮춰 옮긴다.

## 이미 떠 있는 클러스터

- 원천 DB의 SQL(`postInitApplicationSQL`)은 DB를 처음 만들 때만 실행된다. 이 변경을 반영하려면 로컬 클러스터를 새로 만든다(`down.sh` 뒤 `up.sh`). 떠 있는 DB에 테이블을 더하는 절차는 셋째 변경(원천 스키마 변경)에서 다룬다.
- 잡 이름이 바뀌어 `silver-products`의 상태는 버린다. `cdc-tables`는 토픽을 처음부터 읽는다. 위치 값으로 최신을 가리므로 처음부터 다시 읽어도 silver의 결과는 같다.

## 검토한 대안

| 대안 | 장점 | 단점 | 선택 |
| --- | --- | --- | --- |
| 테이블마다 잡 하나 | 테이블끼리 장애가 격리된다 | 잡 둘에 2GiB쯤이 더 필요한데 한도에 여유가 없다 | 아니오 |
| bronze 잡과 silver 잡을 나눔 | 계층끼리 격리된다. silver가 bronze를 읽게 바꿀 수 있다 | 잡 하나만큼의 메모리가 더 든다 | 아니오(8단계 클라우드에서 다시 본다) |
| 잡 하나에 가지 여섯(선택) | 자원이 그대로다 | 한 테이블의 읽지 못한 레코드가 셋을 모두 멈춘다(셋째 변경의 격리로 줄인다) | 예 |
| 테이블마다 커넥터 | 설정이 단순하다 | 슬롯 셋, 변경 없는 테이블 때문에 WAL이 쌓인다 | 아니오 |
| 토픽 하나에 테이블 셋 | 테이블 사이의 순서가 남는다 | 토픽 하나에 스키마가 셋이라 "토픽마다 스키마 하나"인 계약 검사와 맞지 않는다 | 아니오 |

## 장애 시 동작

- **읽지 못한 레코드**: 잡이 실패하고 다시 시작한다(지금과 같다). 격리는 셋째 변경이다.
- **잡 재시작**: 읽은 위치, 키별 위치 상태, bronze와 silver의 커밋이 같은 체크포인트에 묶인다. bronze는 체크포인트마다 한 번 커밋해 중복이 없고, silver는 같은 키를 같은 값으로 고쳐 쓴다.
- **커넥터 재시작**: 같은 변경이 토픽에 다시 들어올 수 있다. silver는 위치 값으로 걸러 낸다. bronze에는 다시 온 레코드도 한 행으로 남는다(토픽과 같다). BRONZE-R13의 대조는 키마다 위치가 가장 큰 행을 고르므로 영향이 없다.
- **주문이 가리키는 회원·상품의 삭제**: 외래 키가 없어 주문은 남는다. silver에서도 같다.

## 성능 목표와 측정 방법

테이블마다 변경 10,000건(합계 30,000건)을 만든 뒤 300초 안에 silver 셋이 원천과 일치한다. 일치까지 걸린 시간을 테이블별로 `e2e/results/cdc.json`에 남긴다. 5단계의 측정값은 상품 10,000건에 9.8초다.

## 구현 전에 문서로 확정하지 못한 것

클러스터 검증에서 확인한다.

- 조건(predicate)을 건 `SetSchemaMetadata`와 `ExtractField$Key`가 초기 스냅숏의 레코드에도 같게 적용되는지.
- TaskManager 1Gi에서 Iceberg 쓰기 여섯 개가 도는지.

## 클러스터 검증 결과(2026-12-26)

- 조건을 건 변환은 초기 스냅숏의 레코드에도 적용됐다. 새 클러스터에서 테이블마다 초기 행 100건이 계약의 스키마와 키로 토픽에 들어왔다(`infra`의 클러스터 테스트 105건 통과).
- TaskManager 1Gi로 Iceberg 쓰기 여섯 개가 재시작 없이 돌았다. 자원 배분은 바꾸지 않았다.
- 테이블마다 10,000건 뒤 일치까지 64.5~67.0초였다. 5단계(테이블 하나, 9.8초)보다 길다. TaskManager 하나(0.5코어)가 세 배의 레코드와 쓰기 여섯 개를 맡기 때문이다.
- 잡이 뜬 직후의 첫 실행은 298초였다. 상태가 처음으로 파일 크기를 넘어 오브젝트 스토리지에 쓰이는 체크포인트 하나가 282초 걸렸고, 그 뒤 체크포인트는 2초대로 돌아왔다. 기준 300초에 가까워 새 클러스터의 첫 실행은 실패할 수 있다. 원인(첫 쓰기 때의 초기화가 0.5코어에서 밀린 레코드 처리와 겹치는 것으로 추정)은 확인하지 못했고 `STATUS.md`에 남겼다.
