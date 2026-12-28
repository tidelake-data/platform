---
spec: 014
status: 초안
---

# 014 설계

## 정확성 기준

"그 시점의 상품 정보"는 **이벤트 시각 기준**이다. 처리 시각은 쓰지 않는다.

| 항목 | 정의 |
| --- | --- |
| 이벤트의 시각 | `occurred_at`(밀리초). 구간도 이 값으로 정한다(GOLD와 같다) |
| 주문의 시각 | `ordered_at`. 원천 DB가 삽입 때 `now()`로 정하고 그 뒤 바뀌지 않는다 |
| 상품 판 | `bronze.cdc_products`의 삭제가 아닌 레코드 하나(`op`가 삽입, 수정, 초기 스냅숏). 판의 시작 시각은 `updated_at`이다 |
| 시각 T의 판 | `updated_at` ≤ T인 판 가운데 `source_lsn`이 가장 큰 것(ENRICH-R2). 비교는 마이크로초로 한다(`updated_at`은 마이크로초, `occurred_at`은 밀리초 × 1000) |
| 상품이 아직 없을 때 | T 이전의 판이 없으면 `category`는 `UNKNOWN`, 가격은 0이다. 원천에 없는 `product_id`도 같다 |
| 삭제된 상품 | 삭제 레코드는 판을 만들지도 지우지도 않는다. 삭제 뒤의 이벤트에는 마지막 판이 붙는다(ENRICH-R3) |
| 상품 변경이 이벤트보다 늦게 도착할 때 | 이벤트는 그때 알려진 판으로 먼저 집계되고, 판이 도착하면 고쳐진다. 보정 기간(기본 10분) 안에서만 고친다(ENRICH-R6, R7) |

`updated_at`을 기준으로 정한 이유는 셋이다. 원천 DB가 정한 값이라 원천 테이블에서 읽어 대조할 수 있다. `loadgen`이 `RETURNING`으로 그 값을 받아 기대 값을 계산할 수 있다. 커밋 시각(`source_ts_ms`)은 `loadgen`이 알 방법이 없어 경계의 이벤트를 판정하지 못한다. 삭제에 시각을 두지 않은 것도 같은 이유다(삭제에는 `updated_at`이 없다).

`source_lsn`으로 순서를 정한 이유: 한 행을 고치는 두 트랜잭션이 잠금을 기다리면 `updated_at`(트랜잭션 시작 시각)의 순서와 커밋 순서가 뒤바뀔 수 있다. 원천의 현재 값은 커밋 순서를 따른다.

## 데이터 흐름

```text
silver.behavior_events ──(기존 source)──┬─ 기존 세 갈래(건수, 상품, 세션): 바뀌지 않는다
                                        └─ product_id가 있는 이벤트 → Fact(+)
bronze.cdc_orders ──(새 Iceberg source)── 주문 레코드 ─────────────────┐
                                                                        ├─ union → keyBy(product_id, 분산 번호)
bronze.cdc_products ──(새 Iceberg source)── 판 → 분산 번호마다 복제 ───┤        ProductJoinFunction
                                                                        ┘              │ Attribution(구간, category, ±합)
                              keyBy(구간, category, 분산 번호) 부분 합 → keyBy(구간, category) 합 → emitted_at 찍기
                                                                                       ├─ Iceberg gold.category_activity_1m (upsert)
                                                                                       └─ ClickHouse gold.category_activity_1m
```

전부 잡 `gold-behavior` 안이다(ENRICH-R13). 새 잡, 새 컨테이너, 새 토픽이 없다.

### 입력

- **이벤트**: 기존 source(`gold-behavior-source`)의 스트림에서 가지를 하나 더 낸다. `product_id`가 null인 이벤트는 뺀다.
- **상품 판, 주문**: `IcebergSource`로 `bronze.cdc_products`, `bronze.cdc_orders`를 처음부터 읽고 새 스냅숏을 이어 읽는다(`TABLE_SCAN_THEN_INCREMENTAL`, 확인 주기는 silver와 같은 `MONITOR_INTERVAL_SECONDS`). uid는 `gold-behavior-products-source`, `gold-behavior-orders-source`다.
- bronze의 `updated_at`, `ordered_at`은 ISO-8601 문자열이다. `function/CdcRows`가 마이크로초 정수로 바꾼다.
- Iceberg source는 한 스냅숏 안의 파일을 정해진 순서 없이 읽는다. 그래서 결합은 도착 순서에 기대지 않고 `source_lsn`과 `updated_at`만으로 판정한다.

### 결합 연산자 `ProductJoinFunction`

`KeyedCoProcessFunction`이고 키는 (`product_id`, 분산 번호)다. 입력 1은 Fact(이벤트와 주문 레코드), 입력 2는 상품 판이다.

| 상태(키마다) | 내용 | 지우는 때 |
| --- | --- | --- |
| `versions` | 판의 목록(`source_lsn`, 시작 시각, `category`, 가격). `source_lsn`이 같은 판은 한 번만 넣는다 | 워터마크 − 허용 기간 − 순서 어긋남 허용보다 앞선 판은 그 가운데 가장 늦은 하나만 남긴다 |
| `buffer` | 시각(마이크로초) → 그 시각의 Fact 합(종류별 건수, 수량, 주문 수, 주문 금액). 부호가 있는 더하기다 | 워터마크가 시각 + 보정 기간 + 순서 어긋남 허용을 지나면(ENRICH-R9) |
| `orders` | `order_id` → 반영한 `source_lsn`, `ordered_at`, 집계에 든 금액(안 들었으면 없음) | 워터마크가 `ordered_at` 구간의 기한을 지나면(ENRICH-R9) |

- **이벤트가 오면**: 그 시각의 판을 골라 `Attribution(구간, category, +합)`을 내고 `buffer`에 더한다. 시각이 이미 버퍼 기한 밖이면 버퍼에 넣지 않는다.
- **주문 레코드가 오면**: 구간의 기한이 지났으면 `late_order_changes`를 올리고 끝낸다(ENRICH-R8). `source_lsn`이 반영한 값 이하면 버린다. 앞서 집계에 든 몫이 있으면 `−`로, 새 레코드가 삭제가 아니고 `status`가 `CANCELLED`가 아니면 `+`로 낸다. 둘 다 `ordered_at` 시각의 판으로 `category`를 정하고 `buffer`에 더한다.
- **판이 오면**: 목록에 넣는다. 새 판 v가 그 시각의 판이 되는 버퍼 항목(시각 ≥ `v.updated_at`이고, 그 시각에 고르던 판의 `source_lsn`이 v보다 작은 것)마다 옛 판의 몫을 `−`, 새 판의 몫을 `+`로 낸다. `category`와 가격이 같으면 내지 않는다. 워터마크가 `v.updated_at` + 보정 기간 + 순서 어긋남 허용을 지났으면 `late_versions`를 올린다(ENRICH-R7).
- 판정과 몫 계산은 `rule/`에 두고 연산자는 상태와 타이머만 다룬다. 타이머는 분 단위로 묶어 건다.

주문을 결합 연산자 안에서 줄이는 이유: 주문 상태를 지우는 데 워터마크가 필요한데, 주문 스트림만의 워터마크는 주문이 올 때만 움직인다. 결합 연산자는 이벤트 스트림의 워터마크를 받는다. 대가로 주문의 `product_id`가 바뀌면 옛 키의 몫을 빼지 못한다(spec의 범위 밖).

### 워터마크

기존과 같이 도착 시각(`kafka_timestamp`)에서 만들고 상태를 지우는 데만 쓴다. 값을 내는 때와 무관하다.
CDC 두 입력은 워터마크를 내지 않고 언제나 유휴로 표시한다(`WatermarkOutput.markIdle()`). 입력이 여럿인 연산자의 워터마크는 입력들의 최솟값이라, 변경이 드문 CDC 입력이 워터마크를 내면 결합 연산자와 그 뒤 집계의 상태가 지워지지 않는다. 유휴로 표시한 입력은 최솟값 계산에서 빠진다.

### 쏠림(ENRICH-R11)

상품 하나에 이벤트가 몰리면 `product_id`만으로 묶은 결합의 한 작업에 몰린다. 이벤트는 기존 분산 번호(`Skew.bucketOf(event_id)`), 주문은 `order_id`의 분산 번호를 키에 붙이고, 판은 분산 번호 수만큼 복제해 모든 번호에 보낸다. 판은 이벤트보다 훨씬 적다(CDC e2e에서 테이블마다 1만 건, 이벤트 e2e는 10만 건). 그 뒤 집계는 기존 두 단계(`PartialSumFunction` → `ExportFunction`)를 입력 타입만 일반화해 다시 쓴다.

### 값이 줄어드는 행과 버전 컬럼(ENRICH-R10)

카테고리가 바뀌거나 주문이 취소되면 한 행의 건수가 준다. 기존 gold 테이블의 ClickHouse 버전 컬럼 `event_count`(ADR-0009)는 "많이 반영한 행이 남는다"는 규칙이라 줄어든 값이 옛 값에 진다.
이 테이블은 `emitted_at`(행을 내보낸 처리 시각, 밀리초)을 버전 컬럼으로 쓴다. `ExportFunction` 뒤의 한 연산자가 찍고, 같은 행이 Iceberg와 ClickHouse로 간다. 다시 시작한 뒤 다시 내보낸 행은 시각이 더 커서 죽기 전에 나간 행을 이긴다. Iceberg는 키로 고쳐 쓰므로 버전이 필요 없다.
`tables.toml`에 `version`(없으면 `event_count`)을 두어 잡과 e2e가 같은 값을 읽는다. 모든 건수가 0이 된 행은 지우지 않고 0으로 남긴다(삭제를 보내려면 두 저장소에 삭제 경로가 따로 필요하다).
이 결정은 ADR-0009의 "버전 컬럼은 `event_count`"를 테이블 하나에서 벗어난다. 구현 전에 ADR-0009에 보완 절을 더한다.

### 상태 크기와 체크포인트

상태 백엔드는 기본값(힙)이고 체크포인트는 10초마다 전체를 오브젝트 스토리지에 올린다. 직렬화 크기의 추정이다.

| 상태 | 식 | e2e 한 번(이벤트 1만, 테이블마다 변경 3,000건) |
| --- | --- | --- |
| `versions` | (지금까지 있었던 상품 수 + 최근 1시간의 수정 수) × 분산 번호 4 × 약 48바이트 | (100 + 900 + 1,800) × 4 × 48 ≈ 0.5MB |
| `buffer` | 보정 기간 10분 안의 Fact 수 × 약 40바이트 | 13,000 × 40 ≈ 0.5MB |
| `orders` | 기한(1시간) 안의 주문 수 × 약 64바이트 | 900 × 64 ≈ 0.06MB |

- 역압 e2e(10만 건)에서는 `buffer`가 약 4MB다. 지금 gold TaskManager의 최대 사용량은 상한 1792Mi 가운데 1543Mi다(2026-12-23). 여유 249Mi 안에 드는지는 구현 뒤에 잰다.
- `versions`는 삭제된 상품의 마지막 판을 지우지 않아 상품이 생길 때마다 는다(ENRICH-R3의 대가). CDC e2e 한 번(삽입 약 3,000건)에 약 0.6MB다. 지우는 일은 이번 범위 밖이고, 체크포인트 크기가 50MB를 넘으면 다룬다.
- 초당 6,000건이 10분 이어지면 `buffer`는 360만 항목(약 144MB)이다. 로컬 TaskManager에는 들어가지 않는다. 그 규모에서는 RocksDB 상태 백엔드와 병렬도가 필요하고, 로컬에서는 증명하지 않는다(8단계를 건너뛰었다).

## 자원 한도

로컬의 상한 합(메모리 22.0GiB, CPU 12.0코어)은 꽉 차 있다(INFRA-R8). **컨테이너를 더하지 않고 상한도 바꾸지 않는다.**

새 잡을 만들면 JobManager 1Gi·0.4코어와 TaskManager 1Gi·0.4코어 이상이 든다(가장 작은 `cdc-tables`의 값). 덜어 낼 수 있는 곳의 여유는 bronze TaskManager 291Mi(상한 1280Mi, 최대 989Mi), silver TaskManager 203Mi(1152Mi, 949Mi), gold TaskManager 249Mi(1792Mi, 1543Mi)로 합이 743Mi다. 2Gi에 못 미친다. CPU는 `cdc-tables`의 TaskManager가 이미 0.4코어 상한에 닿아 있다(`docs/STATUS.md`의 2026-12-27 측정).

구현 뒤 측정에서 아래 기준을 넘을 때만 상한을 옮긴다. 합은 그대로다.

| 기준(e2e 동안의 최대 사용량) | 조치 |
| --- | --- |
| gold TaskManager > 1700Mi(상한의 95%) | bronze TaskManager 1280Mi → 1152Mi, gold TaskManager 1792Mi → 1920Mi |
| gold JobManager > 970Mi(상한의 95%. source 둘의 스냅숏 확인이 더해진다) | silver TaskManager 1152Mi → 1088Mi, gold JobManager 1024Mi → 1088Mi |

## 계약 변경

| 스키마·토픽·API | 변경 | 수준 |
| --- | --- | --- |
| `schemas/avro/commerce/enrich/CategoryActivity1m.avsc` | 새 스키마. `window_start`, `category`, `view_count`, `click_count`, `add_to_cart_count`, `add_amount`, `event_count`, `order_count`, `order_amount`, `emitted_at`. 시각은 `timestamp-millis`, 나머지 숫자는 `long` | minor |
| `tables.toml` | `gold.category_activity_1m`(키 `window_start`, `category`, `version = "emitted_at"`). `version`은 새 선택 항목이고 없으면 `event_count`다 | minor |
| `examples/gold.category_activity_1m/` | valid·invalid 예시 | - |
| `VERSION` | 0.5.0 → 0.6.0. 변경 015가 먼저 올리면 그 위에 올린다 | minor |

토픽과 원천 테이블 정의는 바뀌지 않는다. `loadgen`의 이력 파일과 이벤트 파일은 `loadgen`과 메인 e2e만 쓰는 형식이라 계약에 두지 않는다.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `contracts` | 위 표. `tools/contract_check.py`가 `version`이 스키마에 있는 null 아닌 `long` 필드인지 본다. `tests/test_gold_tables.py`에 새 테이블과 `version` |
| `loadgen` | ① `commerce/generate.py`: 상품 수정에 `category` 변경을 더한다(지금은 `status`와 가격만 바뀐다). ② `commerce/apply.py`, `io.py`, `__main__.py`: `Store.apply`가 DB가 정한 시각을 돌려주고(`RETURNING`), `--history-file`에 JSON 한 줄씩 쓴다(`table`, `kind`, `key`, `values`, `updated_at`, `ordered_at`). `--rate`(초당 변경 수 상한)를 더한다. ③ `behavior`: `--products-file`(한 줄에 `product_id` 하나)에서 상품을 고르고 `--events-file`에 silver에 있어야 할 이벤트를 쓴다. ④ 새 패키지 `enrich/`: `expect.py`(입출력 없음, 기대 행 계산), `__main__.py`(`--events-file`, `--history-file`을 여러 번 받고 `--expect-file`에 쓴다). 타입 생성과 의존 방향 계약에 더한다 |
| `streaming` | `libs/serialization/ContractTables`: `version` 읽기. `jobs/gold-behavior`: `model/`(`Fact`, `ProductVersion`, `CategoryKey`, `CategorySum`), `rule/`(`ProductVersions`: 판 고르기·넣기·줄이기, `CategoryActivity`: 몫과 합치기, `OrderFacts`: 주문 레코드의 ± 몫), `function/`(`CdcRows`, `ProductJoinFunction`, `ReplicateVersions`, `EmittedAt`), `PartialSumFunction`·`SaltedKey`의 입력 타입 일반화, `GoldBehaviorTopology`에 source 둘과 넷째 갈래, `GoldBehaviorConfig`에 `CORRECTION_SECONDS`(기본 600), `GoldBehaviorMain`이 `version`을 계약에서 읽어 `ensureTable`에 넘긴다. 테스트 픽스처 `CdcBronzeTableFixture`. 기존 연산자의 uid는 바꾸지 않는다 |
| `infra` | `contracts.lock`, `images.yaml`의 커밋. 잡이 뜨는 순서를 bronze, silver, `cdc-tables`, gold로 바꾼다(gold가 `bronze.cdc_*`를 읽는다. 없으면 실패하고 다시 뜨지만 잡 파일을 한 번 더 올린다). `tests/static`에 ENRICH-R13. 자원 값은 위 기준을 넘을 때만 바꾼다 |
| 메인 | `e2e/enrich.py`, `e2e/test_enrich_pipeline.py`, `tests/test_e2e_enrich.py`. `e2e/gold.py`의 `gold_tables()`는 `version`이 `event_count`인 테이블만 돌려준다(기존 검증의 합치기 규칙이 더하기다). 마무리 때 `docs/capabilities/ENRICH.md`를 만들고 `GOLD.md`, `CDC.md`, `STATUS.md`를 고친다 |

ClickHouse 계정(`streaming`의 `gold.*` 쓰기, `e2e`의 읽기)은 지금 선언으로 충분하다(`platform/clickhouse/installation.yaml`). 카탈로그는 `cdc-tables`와 같은 계정으로 `bronze`를 읽는다.

## e2e 검증(ENRICH-R17)

1. 보내기 전의 `gold.category_activity_1m`을 읽는다(앞선 실행의 값).
2. 원천 변경을 `--rate`로 늦춰 약 150초 동안 적용한다(테이블마다 3,000건, `--history-file`).
3. 시작 10초 뒤, 그때까지 이력에 있는 상품을 목록으로 이벤트 1만 건을 보낸다. `--base-time-ms`는 2의 시작 시각이고 발생 시각은 약 100초에 걸친다(쏠림 0.5, 늦은 이벤트 0.05 포함). 이벤트는 몇 초 안에 다 도착한다. 이벤트를 보내기 전에 적용된 상품 변경은 이벤트보다 먼저, 그 뒤에 적용된 변경은 나중에 닿는다. 삽입 전의 시각에 발생한 이벤트와 쏠림 상품(`product-hot`)은 `UNKNOWN`이 된다.
4. 변경이 끝나면 이력의 마지막 상태가 원천 `products`, `orders`와 같은지 본다(기대 값의 입력을 원천과 대조한다).
5. `python -m tidelake_loadgen.enrich`로 기대 행을 계산하고, 1의 값에 더한 것과 두 저장소의 값이 같아질 때까지 기다린다(600초). `emitted_at`은 비교하지 않고 0뿐인 행은 뺀다.
6. 이벤트 구간 안의 `category` 수정이 1건 이상인지 확인한다(없으면 시점 결합을 검증하지 못한 실행이다).

걸린 시간은 `e2e/results/enrich.json`에 남긴다. 이 e2e는 혼자 돌린다(같은 분에 다른 원천 변경이 있으면 주문 값이 어긋난다).

## 검토한 대안

| 대안 | 장점 | 단점 | 선택 |
| --- | --- | --- | --- |
| `gold-behavior`에 넣기 | 컨테이너와 상한이 그대로다. 이벤트 source와 집계·내보내기 연산자를 다시 쓴다 | gold 잡의 상태와 CPU 부담이 는다. 결합이 실패하면 기존 세 테이블도 같이 멈춘다 | 선택 |
| 새 잡 `gold-enrich` | 장애와 배포가 분리된다 | 2Gi·0.8코어가 더 든다. 덜어 낼 여유는 743Mi다("자원 한도") | 버림 |
| `cdc-tables`에 넣기 | 상품 스트림이 이미 있다 | TaskManager가 CPU 상한에 닿아 있다. 이벤트 source와 ClickHouse sink를 새로 실어야 한다 | 버림 |
| CDC 토픽을 Kafka에서 직접 읽기 | bronze 커밋(최대 10초)을 기다리지 않는다 | gold 잡에 Kafka·레지스트리 접속과 해독이 더해진다. 처음부터 다시 읽을 때 토픽 보존 기간에 묶인다. 재처리의 출발점은 bronze다 | 버림 |
| `silver.products` 읽기 | 계층 순서에 맞는다 | 현재 값만 있어 과거 시각의 판이 없다. 키로 고쳐 쓰는 테이블이고 Iceberg의 Flink 이어 읽기는 추가만 된 스냅숏을 읽는다 | 버림 |
| Flink SQL의 이벤트 시간 시간 결합 | 판 고르기를 엔진이 한다 | 양쪽 워터마크로 결과가 나온다. 변경이 드문 상품 쪽 워터마크가 멈추면 이벤트가 나오지 않는다. 이 프로젝트의 워터마크는 도착 시각이고 상태를 지우는 데만 쓴다. 늦은 판으로 고치는 동작이 문서에 없다 | 버림 |
| broadcast state에 상품을 싣기 | 이벤트를 다시 나누지 않아 쏠림이 없다 | 상태가 힙에만 있고 모든 작업이 각자 체크포인트한다. 방송 쪽에서 상품별 버퍼를 고칠 수 없다 | 버림 |
| 이벤트를 일정 시간 붙들었다가 한 번만 내기 | 값이 줄지 않아 `event_count` 버전을 그대로 쓴다 | CDC 지연이 잡이 뜬 직후 173~304초였다. 그만큼 붙들면 GOLD-R5(내보내기 주기 안에 낸다)와 어긋나고, 넘기면 틀린 값이 남는다 | 버림 |
| 조회할 때 ClickHouse에서 결합 | 잡이 바뀌지 않는다 | 스트림 결합이 아니다. 1분 구간 안의 시각이 없어 구간 중간의 변경을 가리지 못한다 | 버림 |
| 버전 컬럼을 반영한 입력 수로 | 시계를 쓰지 않는다 | 보정 횟수가 도착 순서에 따라 달라, 다시 시작한 뒤의 값이 옛 값보다 작을 수 있다 | 버림 |
| 버전 컬럼 없이(마지막에 넣은 행) | 컬럼이 없다 | 적어도 한 번 전달의 재시도가 순서를 바꾸면 옛 행이 남는다 | 버림 |
| 삭제 시각을 `source_ts_ms`로 두고 삭제 뒤는 `UNKNOWN` | 삭제된 상품의 상태를 지울 수 있다 | `loadgen`이 그 값을 알 수 없어 경계의 이벤트를 검증하지 못한다 | 버림 |

`emitted_at`의 약점은 작업 노드의 시계가 뒤로 가면 옛 행이 이기는 것이다. 다시 시작에는 수십 초가 걸려 그보다 큰 역행이 있어야 한다.

### Flink·Iceberg·ClickHouse에서 확인한 사실

| 사실 | 출처 |
| --- | --- |
| 두 입력의 저수준 결합은 `KeyedCoProcessFunction`으로 만든다(상태에 한쪽을 두고 다른 쪽이 오면 찾는다) | Flink 2.3 문서 "Process Function"의 Low-level Joins, `nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/process_function/` |
| 이벤트 시간 시간 결합은 양쪽 워터마크로 트리거되고 결합 조건에 기본 키가 필요하다 | 같은 문서 `docs/sql/reference/queries/joins/` |
| broadcast state는 실행 중 메모리에만 있고 모든 작업이 체크포인트하며, 방송 쪽에서는 타이머를 걸 수 없다 | 같은 문서 `docs/dev/datastream/fault-tolerance/broadcast_state/` |
| 워터마크는 입력들의 최솟값이고, 유휴로 표시한 입력은 기다리지 않는다. 워터마크 정렬은 FLIP-27 source에만 된다(이번에는 쓰지 않는다) | 같은 문서 `docs/dev/datastream/event-time/generating_watermarks/`, `WatermarkOutput` javadoc(`markIdle`) |
| Iceberg의 Flink 이어 읽기는 추가만 된 스냅숏을 찾아 읽고 CDC 읽기는 지원하지 않는다 | Iceberg 1.12.0 문서 `iceberg.apache.org/docs/latest/flink-queries/` |
| `ReplacingMergeTree`는 `ver`가 가장 큰 행을 남기고, 같으면 나중에 넣은 행을 남긴다 | `clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree` |

문서로 확인하지 못해 구현 첫 순서에서 미니 클러스터로 확인하는 것: `IcebergSource`가 만든 스트림에 언제나 유휴인 워터마크 전략을 주었을 때 결합 연산자의 타이머가 이벤트 입력의 워터마크만으로 울리는지. 울리지 않으면 CDC 스트림에 `assignTimestampsAndWatermarks`로 같은 전략을 다시 건다.

## 장애 시 동작

- **입력이 잘못됐을 때**: bronze의 CDC 행은 `cdc-tables`가 해독한 것이다. `updated_at`을 읽지 못하는 행은 잡을 실패시킨다(해독 실패의 격리는 변경 015). 원천에 없는 `product_id`는 `UNKNOWN`으로 집계된다.
- **CDC가 밀릴 때**: 이벤트는 알려진 판으로 먼저 나가고 판이 닿으면 고쳐진다. 보정 기간을 넘기면 고치지 않고 `late_versions`가 오른다. 이 지표의 경보는 변경 015의 감시와 함께 정한다.
- **하류가 느릴 때**: 기존과 같다. ClickHouse sink가 밀리면 역압이 source까지 올라간다. 세 source가 한 잡에 있어 CDC 읽기도 같이 느려진다.
- **처리 노드가 죽었을 때**: 세 source의 위치, 결합 상태, Iceberg 커밋이 같은 체크포인트에 묶인다. ClickHouse에는 죽기 전에 나간 행이 남지만, 다시 뜬 뒤 같은 키가 더 큰 `emitted_at`으로 다시 나간다(ENRICH-R12).
- **체크포인트 없이 처음부터 다시 시작할 때**: 판과 주문은 bronze 전체에서 다시 읽는다. 이벤트 쪽은 기존 gold와 같이 런북(7단계)의 대상이다.
- **배포**: 새 연산자는 새 uid라 마지막 체크포인트에서 상태 없이 시작한다. 주문은 bronze의 처음부터 읽어 과거 구간의 행을 한 번 만든다. 이벤트는 source의 위치가 이어져 배포 뒤의 것만 들어온다.

## 성능 목표와 측정 방법

| 목표 | 재는 방법 |
| --- | --- |
| e2e에서 마지막 입력 뒤 600초 안에 두 저장소가 기대 행과 같다 | `e2e/results/enrich.json` |
| gold 잡의 체크포인트 하나가 간격(10초) 안에 끝난다 | Flink 지표 `lastCheckpointDuration`, `lastCheckpointSize`(변경 전후를 함께 적는다) |
| gold TaskManager·JobManager의 최대 메모리가 상한의 95% 이하다 | 컨테이너 지표(`docs/capabilities/OBS.md`의 조회 화면). 넘으면 "자원 한도"의 조치 |
| 기존 gold e2e(GOLD-R11, R12)와 역압 e2e(GOLD-R15, R16)가 그대로 통과한다 | 메인 `e2e/`. 역압 e2e의 gold 따라잡기 시간(2026-12-23에 87.7초)을 다시 재어 적는다 |
