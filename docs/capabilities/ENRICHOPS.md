# ENRICHOPS: 상품 정보를 붙인 지표의 버전·쏠림·복구와 검증

`gold.category_activity_1m`의 결합 규칙은 [`ENRICH.md`](ENRICH.md)(R1~R9)에 있다. 이 문서는 그 지표가 값이 줄어도, 상품 하나에 이벤트가 몰려도, 잡이 다시 시작해도 같은 값을 내는 조건과 기대 값을 만드는 도구를 다룬다.
추적 색인이 상한을 넘어 2026-12-28에 `ENRICH-R10~R17`을 이 영역으로 옮겼다.

- 관련 레포: `contracts`, `loadgen`, `streaming`, `infra`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/ENRICHOPS.md`](../trace/ENRICHOPS.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| ENRICHOPS-R1 | 행은 내보낸 시각 `emitted_at`을 가지고, ClickHouse 사본은 키마다 `emitted_at`이 가장 큰 행을 남긴다. 버전 컬럼의 이름은 `contracts`의 `tables.toml`이 정한다. |
| ENRICHOPS-R2 | 상품 하나가 전체 이벤트의 50%를 차지해도 결합 연산자의 병렬 작업 가운데 가장 많이 받은 작업의 입력 건수는 평균의 2배 이하다. |
| ENRICHOPS-R3 | 잡이 체크포인트에서 다시 시작해도 최종 값은 실패 없는 실행과 같다. |
| ENRICHOPS-R4 | 결합과 집계는 잡 `gold-behavior` 안에서 돈다. 스트리밍 잡은 넷 그대로다. |
| ENRICHOPS-R5 | `loadgen`의 원천 변경 명령은 적용한 변경마다 종류, 키, 값, DB가 정한 `updated_at`·`ordered_at`을 이력 파일에 한 줄씩 남긴다. |
| ENRICHOPS-R6 | `loadgen`은 행동 이벤트의 `product_id`를 주어진 상품 목록에서 고르고, silver에 있어야 할 이벤트를 파일로 남긴다. |
| ENRICHOPS-R7 | `loadgen`은 이벤트 파일과 이력 파일에서 `ENRICH-R2~R5`의 규칙으로 `gold.category_activity_1m`의 기대 행을 계산한다. |
| ENRICHOPS-R8 | 실제 클러스터에서 상품 변경과 이벤트를 섞어 보낸 뒤, Iceberg와 ClickHouse의 값이 `loadgen`의 기대 행과 같다. 모든 건수가 0인 행은 없는 행으로 본다. |

## 현재 동작

- **버전 컬럼**(R1): 카테고리 변경이나 주문 취소로 값이 줄 수 있어 `event_count`를 버전으로 쓰지 못한다. 합친 뒤의 연산자 하나가 `emitted_at`(내보낸 처리 시각, 밀리초)을 찍고 같은 행이 Iceberg(upsert)와 ClickHouse(`ReplacingMergeTree(emitted_at)`)로 간다. 테이블의 버전 컬럼은 `tables.toml`의 `version`이 정하고 없으면 `event_count`다(ADR-0009의 보완 절).
- **쏠림**(R2): 이벤트는 `event_id`, 주문은 `order_id`의 분산 번호를 키에 붙이고, 판은 분산 번호 수만큼 복제해 모든 번호에 보낸다. 그래서 `late_versions`는 분산 번호 0의 복제본에서만 센다.
- **복구**(R3): 결합 상태(`versions`, `buffer`, `orders`)는 체크포인트에 들어간다. 연산자의 uid를 바꾸면 last-state 배포가 실패한다([`GOLD.md`](GOLD.md)).
- **잡 배치**(R4): 컨테이너와 자원 상한은 늘지 않는다. 잡은 bronze, silver, `cdc-tables`, gold 순서로 뜬다.
- **`loadgen`**(R5~R7): `commerce`의 `--history-file`은 변경마다 JSON 한 줄을 쓴다. 시각은 DB가 `RETURNING`으로 돌려준 값을 UTC 마이크로초 정수로 쓰고 삭제 줄에는 시각이 없다. 이벤트 명령의 `--products-file`, `--events-file`과 `python -m tidelake_loadgen.enrich`가 기대 행을 만든다. 기대 파일에는 `emitted_at`이 없다.
- **검사 시점**: 계약(R1)은 `contracts`, R5~R7은 `loadgen`의 단위 테스트, R1~R3은 `streaming`의 단위 테스트와 미니 클러스터, R4는 `infra`의 정적 검사가 매 PR에서 본다. R8은 메인의 `e2e/test_enrich_pipeline.py`가 본다(`-m e2e`, 손으로 실행한다). 같은 분에 다른 원천 변경이 있으면 주문 값이 어긋나므로 혼자 돌린다. 걸린 시간은 `e2e/results/enrich.json`에 남는다.

## 아직 없는 것

- `late_versions`의 경보.
- `gold.category_activity_1m`의 재처리([`BATCH.md`](BATCH.md)의 범위 밖).
