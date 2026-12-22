---
id: 004
title: 행동 이벤트 silver(중복 제거, 불량 격리, 순서 무관)
status: 구현 중
repos: [contracts, loadgen, streaming, infra, platform]
areas: [INGEST, BRONZE, SILVER, INFRA]
created: 2026-12-15
---

# 004 행동 이벤트 silver

## 목적

4단계(이벤트 완성)의 첫 변경이다. bronze는 온 것을 그대로 쌓으므로 중복과 불량이 섞여 있다.
믿고 집계할 수 있는 테이블 `silver.behavior_events`를 만든다: `event_id`가 유일하고, 규칙을 지킨 이벤트만 있고, 도착 순서와 무관하게 결과가 같다.
걸러 낸 것은 사유와 함께 격리한다. 부하 생성기가 이 상황들을 일부러 만든다.

4단계는 범위가 커서 셋으로 나눈다. 이 문서는 첫째다.

| 변경 | 내용 | 로드맵의 문제 |
| --- | --- | --- |
| 004(이 문서) | silver, 격리, 결함 주입 | 중복 제거와 정확히 한 번, 순서 뒤바뀜, 불량 데이터 격리 |
| 005 | gold 집계와 ClickHouse 적재 | 늦게 도착한 이벤트(창 집계), 키 쏠림 |
| 006 | 견고성 | 역압, 노드 장애 후 복구, 스키마 진화 |

## 요구사항 변경

| 구분 | ID | 요구사항 |
| --- | --- | --- |
| 추가 | INGEST-R12 | 격리 토픽(DLQ) `commerce.behavior.dlq.v1`의 메시지는 원본의 토픽, 파티션, 오프셋, 사유 코드, 격리한 잡의 이름을 가진다. 해독할 수 없는 메시지는 키와 값의 바이트도 가진다. |
| 추가 | INGEST-R13 | `loadgen`은 지정한 비율만큼 이미 보낸 이벤트를 같은 `event_id`로 다시 보낸다. |
| 추가 | INGEST-R14 | `loadgen`은 지정한 비율만큼 이벤트를 발생 순서와 다르게 보낸다. |
| 추가 | INGEST-R15 | `loadgen`은 지정한 비율만큼 규칙을 어긴 이벤트와 해독할 수 없는 메시지를 보낸다. |
| 추가 | INGEST-R16 | `loadgen`은 결함을 섞어 보낸 뒤 기대 결과(silver에 있어야 할 `event_id`와 사유별 격리 건수)를 파일로 남긴다. 시드와 비율이 같으면 이 파일도 같다. |
| 추가 | BRONZE-R6 | bronze 잡은 해독할 수 없는 메시지를 만나도 멈추지 않고, 그 메시지를 격리 토픽으로 보낸다. |
| 추가 | SILVER-R1 | silver 잡은 `bronze.behavior_events`에 쌓이는 행을 이어 읽어, 규칙을 지킨 것을 Iceberg 테이블 `silver.behavior_events`에 적재한다. |
| 추가 | SILVER-R2 | `silver.behavior_events`에서 `event_id`는 유일하다. 같은 `event_id`가 여러 번 오면 처음 온 것만 남는다. |
| 추가 | SILVER-R3 | 같은 이벤트 집합은 도착 순서가 달라도 silver에 같은 `event_id` 집합을 만든다. |
| 추가 | SILVER-R4 | 발생한 뒤 중복 판정 기간을 넘겨 도착한 이벤트는 silver에 넣지 않고 사유 `LATE`로 격리한다. |
| 추가 | SILVER-R5 | 규칙을 어긴 이벤트는 silver에 넣지 않고 어긴 규칙의 사유 코드로 격리한다. |
| 추가 | SILVER-R6 | 중복 판정에 쓰는 상태는 도착 시각 기준 워터마크가 그 이벤트의 판정 기간 끝을 지나면 지워진다. |
| 추가 | SILVER-R7 | 잡이 체크포인트에서 다시 시작해도 silver에 빠지거나 겹친 `event_id`가 없다. |
| 추가 | INFRA-R18 | `commerce.behavior.v1`의 Kafka 기록 시각은 브로커가 받은 시각이다(생산자가 정하지 못한다). |
| 추가 | SILVER-R8 | 결함을 섞어 보낸 N건에 대해, silver의 `event_id` 집합과 사유별 격리 건수가 `loadgen`이 남긴 기대 결과와 같다. |

## 규칙과 수치

`docs/capabilities/INGEST.md`의 "계약이 보장하지 않는 것"을 요구사항으로 옮긴 것이다.

| 사유 코드 | 조건 |
| --- | --- |
| `UNDECODABLE` | 등록된 스키마로 읽을 수 없다(bronze 잡이 판정한다. 나머지는 silver 잡) |
| `MISSING_PRODUCT` | `event_type`이 `CLICK`, `ADD_TO_CART`, `REMOVE_FROM_CART`인데 `product_id`가 없다 |
| `INVALID_QUANTITY` | `event_type`이 `ADD_TO_CART`, `REMOVE_FROM_CART`인데 `quantity`가 없거나 1보다 작다 |
| `FUTURE_TIMESTAMP` | `occurred_at`이 Kafka 기록 시각보다 5분 넘게 미래다 |
| `LATE` | Kafka 기록 시각이 `occurred_at`보다 중복 판정 기간(1시간) 넘게 뒤다 |

- 여러 규칙을 어기면 위 표의 순서에서 먼저 나오는 사유 하나를 쓴다.
- 판정에 처리 시각을 쓰지 않는다. 격리 여부는 그 이벤트의 값(`occurred_at`, bronze에 남은 Kafka 기록 시각)만으로 정해져, bronze를 다시 읽어도 결과가 같다.
- 수치(5분, 1시간, 워터마크의 순서 어긋남 허용 1분)는 잡의 설정이고 위 값이 기본이다.

## 수용 기준

- INGEST-R12: 격리 스키마의 통과 예시와 거부 예시가 계약 검사를 통과한다. `contracts`의 `VERSION`이 0.2.0이 된다.
- INGEST-R13~R15: 비율 0이면 3단계와 같은 이벤트 열이 나온다. 중복 비율 10%로 1,000건을 만들면 다시 보낸 메시지가 정확히 100건이고 그 필드는 원본과 같다. 순서 뒤바뀜 비율을 주면 `occurred_at`이 앞 메시지보다 이른 메시지가 그만큼 있다. 규칙 위반은 사유별로 고르게 만든다.
- INGEST-R16: 기대 결과 파일의 고유 유효 `event_id` 수 + 사유별 격리 건수 + 중복으로 빠질 건수 = 보낸 메시지 수.
- BRONZE-R6: 해독할 수 없는 메시지 하나와 유효한 메시지 둘을 넣으면 bronze에 2행, 격리 출력에 1건이 생기고 잡이 실패하지 않는다.
- SILVER-R1, R5: bronze에 들어간 유효한 예시는 silver에 같은 필드 값으로 들어간다. 규칙별 위반 예시는 silver에 없고 격리 출력에 해당 사유로 하나씩 있다.
- SILVER-R2: 같은 `event_id`를 세 번(사이에 다른 이벤트를 섞어) 넣으면 silver에 한 행이다.
- SILVER-R3: 같은 100건을 발생 순서대로, 역순으로, 섞어서 넣은 세 실행의 silver `event_id` 집합이 같다(모두 판정 기간 안).
- SILVER-R4: Kafka 기록 시각이 12:00인 이벤트는 `occurred_at`이 10:59면 격리(`LATE`), 11:00이나 11:01이면 silver에 들어간다.
- INFRA-R18: 토픽 선언에 `message.timestamp.type: LogAppendTime`이 있다(정적 테스트).
- SILVER-R6: 이벤트를 넣고 워터마크를 `occurred_at` + 판정 기간 + 순서 어긋남 허용 뒤로 보내면 그 키의 상태가 없다(연산자 테스트 하네스).
- SILVER-R7: 미니 클러스터에서 체크포인트 뒤 실패를 일으켜 다시 시작한 실행의 silver `event_id` 집합이 실패 없는 실행과 같고 겹친 행이 없다.
- SILVER-R8: 실제 클러스터에서 10,000건(중복 5%, 순서 뒤바뀜 10%, 규칙 위반 2%, 해독 불가 0.1%)을 보내면 제한 시간 안에 silver와 격리 토픽이 기대 결과와 같아진다.

## 범위 밖

- gold 집계, ClickHouse, 창 집계에서의 늦은 이벤트 처리, 키 쏠림: 변경 005.
- 역압, 실제 클러스터에서 노드를 죽이는 복구 검증, 스키마 진화(`event_type`이 `UNKNOWN`으로 읽히는 이벤트의 처리 포함): 변경 006. 그때까지 `UNKNOWN`은 그대로 silver에 들어간다.
- `LATE`와 `FUTURE_TIMESTAMP`를 보정해 silver에 다시 넣는 일, DLQ의 조회·다시 넣기 도구: 7단계(`batch`)와 9단계. 원본은 bronze에 있다.
- 격리 토픽을 Iceberg 테이블로 쌓는 일: 필요해질 때 넣는다. 지금은 토픽(보존 7일)에만 둔다.

## 확인 필요

없음. 사용자가 2026-12-15에 확정했다: 4단계를 셋으로 나눈다, silver는 bronze 테이블에서 읽는다, 판정 기간을 넘긴 이벤트는 `LATE`로 격리한다.
규칙과 수치, 미래 시각의 처리(격리하고 7단계에서 보정)는 권장안대로 두었다.
같은 날 실측 뒤 사용자 승인으로 고쳤다: `LATE`는 도착 시각과 발생 시각의 차이로 판정한다(INFRA-R18 추가). 근거는 설계의 "실측 결과".
