# ENRICH: 그 시점의 상품 정보를 붙인 지표

행동 이벤트와 주문에 발생 시각의 상품 카테고리·가격을 붙여 `gold.category_activity_1m`으로 집계한다.
잡 `gold-behavior`([`GOLD.md`](GOLD.md)) 안에서 돌고 상품과 주문은 CDC의 bronze([`BRONZE.md`](BRONZE.md))에서 읽는다.
버전 컬럼, 쏠림, 복구, 기대 값 도구와 e2e는 [`ENRICHOPS.md`](ENRICHOPS.md)에 있다(R10~R17은 그 영역으로 옮겨 비어 있다).

- 관련 레포: `contracts`, `loadgen`, `streaming`, `infra`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/ENRICH.md`](../trace/ENRICH.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| ENRICH-R1 | `gold.category_activity_1m`(키 `window_start`, `category`)의 컬럼은 `contracts`의 스키마에서 만들고, Iceberg와 ClickHouse의 컬럼이 그 스키마와 같다. |
| ENRICH-R2 | 시각 T의 상품 정보는 `bronze.cdc_products`의 삭제가 아닌 레코드 가운데 `updated_at`이 T 이하이고 `source_lsn`이 가장 큰 것이다. 없으면 `category`는 `UNKNOWN`, 가격은 0이다. |
| ENRICH-R3 | 상품의 삭제 레코드는 상품 정보를 바꾸지 않는다. 삭제 뒤의 시각에는 삭제 전 마지막 정보가 쓰인다. |
| ENRICH-R4 | 이벤트 쪽 값은 silver에서 `product_id`가 있는 이벤트를 `occurred_at`의 1분 구간과 `occurred_at` 시각의 `category`로 묶은 조회·클릭·담기 건수, 담은 금액(수량 × 그 시각의 가격), 이벤트 수와 같다. |
| ENRICH-R5 | 주문 쪽 값은 원천에 있고 `status`가 `CANCELLED`가 아닌 주문을 `ordered_at`의 1분 구간과 `ordered_at` 시각의 `category`로 묶은 주문 수, `amount`의 합과 같다. |
| ENRICH-R6 | 같은 이벤트, 상품 레코드, 주문 레코드의 집합은 도착 순서가 달라도 같은 최종 값을 만든다. 이미 나간 값은 고쳐진다. |
| ENRICH-R7 | 상품 레코드가 `updated_at` + 보정 기간(기본 10분) + 순서 어긋남 허용을 넘겨 도착하면 버퍼에서 지워진 이벤트·주문은 고치지 않고 지표 `late_versions`로 센다. |
| ENRICH-R8 | 구간의 기한(끝 + 허용 기간 + 순서 어긋남 허용)이 지난 뒤 도착한 주문 레코드는 반영하지 않고 지표 `late_order_changes`로 센다. |
| ENRICH-R9 | 결합 버퍼의 항목은 워터마크가 그 발생 시각 + 보정 기간 + 순서 어긋남 허용을 지나면, 주문별 상태는 구간의 기한에 지워진다. |

## 현재 동작

- **시각**: 이벤트는 `occurred_at`, 주문은 `ordered_at`(원천 DB가 삽입 때 정한다)이고 처리 시각은 쓰지 않는다. 비교는 마이크로초로 한다. 판(상품 버전)은 `bronze.cdc_products`의 삭제가 아닌 레코드 하나이고 `updated_at`에 시작한다. 판의 순서는 커밋 순서인 `source_lsn`이다.
- **입력**: 이벤트는 기존 silver source에서 가지를 낸다(`product_id`가 null이면 뺀다). `bronze.cdc_products`, `bronze.cdc_orders`는 Iceberg source 둘이 처음부터 읽고 이어 읽는다. 그래서 잡은 bronze, silver, `cdc-tables`, gold 순서로 뜬다. CDC 두 입력은 워터마크를 내지 않고 유휴로 표시해, 워터마크는 이벤트의 도착 시각만 따른다.
- **결합**: `ProductJoinFunction`(키는 `product_id`와 분산 번호)이 도착 순서에 기대지 않고 `source_lsn`과 `updated_at`만으로 판정한다.

| 상태 | 내용 | 지우는 때 |
| --- | --- | --- |
| `versions` | 판의 목록. `source_lsn`이 같은 판은 한 번만 넣는다 | 워터마크 − 허용 기간 − 순서 어긋남 허용 − 구간 길이(1분)보다 앞선 판은 가장 늦은 하나만 남긴다 |
| `buffer` | 시각별 이벤트·주문의 합(부호가 있는 더하기) | 시각 + 보정 기간 + 순서 어긋남 허용(R9) |
| `orders` | 주문별 반영한 `source_lsn`, `ordered_at`, 집계에 든 금액 | 구간의 기한(R9) |

  - 이벤트가 오면 그 시각의 판으로 `+` 몫을 내고 버퍼에 더한다.
  - 주문 레코드가 오면 `source_lsn`이 반영한 값 이하인 것은 버린다. 앞서 든 몫을 `−`로, 새 레코드가 삭제도 `CANCELLED`도 아니면 `+`로 낸다.
  - 판이 오면 그 판을 고르게 되는 버퍼 항목마다 옛 판의 몫을 `−`, 새 판의 몫을 `+`로 낸다. `category`와 가격이 같으면 내지 않는다.
- **행**: 컬럼은 `window_start`, `category`, `view_count`, `click_count`, `add_to_cart_count`, `add_amount`, `event_count`, `order_count`, `order_amount`, `emitted_at`이다(`contracts` 0.7.0의 `CategoryActivity1m.avsc`). 모든 건수가 0이 된 행은 지우지 않고 0으로 남긴다.
- **설정**: 보정 기간은 `CORRECTION_SECONDS`(기본 600), 나머지 기간은 GOLD와 같다. 컨테이너와 자원 상한은 늘지 않는다(ENRICHOPS-R4).
- **검사 시점**: 계약(R1)은 `contracts`, 규칙·연산자·잡 전체(R1~R9)는 `streaming`의 단위 테스트와 미니 클러스터가 매 PR에서 본다. 실제 클러스터의 값은 [`ENRICHOPS.md`](ENRICHOPS.md)의 R8이 본다.

## 아직 없는 것

- 삭제된 상품의 판 상태 지우기: 상품이 생길 때마다 `versions`가 는다(R3의 대가).
- 주문의 `product_id`가 바뀌는 수정: 옛 키의 몫을 빼지 못한다.
- 보정 기간·구간 기한을 넘긴 변경의 반영.
