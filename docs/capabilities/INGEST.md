# INGEST: 이벤트 수집

사용자 행동 이벤트가 Kafka에 들어오기까지의 계약이다. 지금은 계약(스키마, 토픽, 버전 규칙)만 있고,
생산자(`loadgen`)와 소비자(`streaming`)는 아직 없다.

- 관련 레포: `contracts`
- 추적 색인: [`docs/trace/INGEST.md`](../trace/INGEST.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| INGEST-R1 | 행동 이벤트는 UUID 형식의 `event_id`를 반드시 가진다. 재전송된 이벤트는 같은 `event_id`를 가진다. |
| INGEST-R2 | 행동 이벤트는 행동이 일어난 시각 `occurred_at`(UTC, 밀리초)을 반드시 가진다. |
| INGEST-R3 | 토픽 `commerce.behavior.v1`의 메시지 키는 `user_id`이고 null이 될 수 없다. |
| INGEST-R4 | `event_type`은 스키마에 정한 값만 보낼 수 있고, 읽는 쪽 스키마에 없는 값은 `UNKNOWN`으로 읽힌다. |
| INGEST-R5 | 토픽마다 통과해야 하는 예시와 거부돼야 하는 예시가 있고, 검사 결과가 그 기대와 같다. |
| INGEST-R6 | 스키마를 바꾸면 변경 수준(깨짐은 major, 추가는 minor, 설명은 patch)만큼 `VERSION`을 올려야 하고, 모자라면 검사가 실패한다. |

## 현재 동작

- **토픽**: `commerce.behavior.v1` 하나에 모든 행동 이벤트가 실린다. 추가만 되고 수정·삭제는 없다.
- **스키마**: `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc`

| 필드 | 타입 | 필수 | 쓰임 |
| --- | --- | --- | --- |
| `event_id` | string(uuid) | 예 | 중복 제거 기준 |
| `event_type` | enum: `UNKNOWN`, `VIEW`, `CLICK`, `ADD_TO_CART`, `REMOVE_FROM_CART` | 예 | 행동 종류 |
| `occurred_at` | long(timestamp-millis) | 예 | 이벤트 시간 처리 기준. 도착 시각과 다를 수 있다 |
| `user_id` | string | 예 | 메시지 키. 같은 사용자의 이벤트를 한 파티션에 순서대로 넣는다 |
| `session_id` | string | 예 | 방문 세션 |
| `product_id` | string 또는 null | 아니오 | 대상 상품 |
| `quantity` | int 또는 null | 아니오 | 장바구니 수량 |
| `platform` | enum: `UNKNOWN`, `WEB`, `IOS`, `ANDROID` | 아니오(기본 `UNKNOWN`) | 클라이언트 종류 |

- **호환성 판정**: 새 스키마로 옛 데이터를 읽고 옛 스키마로 새 데이터를 읽을 수 있어야 깨지지 않는 변경이다.
  필드 삭제, 타입 변경, 기본값 없는 필드 추가는 깨지는 변경이다.
- **검사 시점**: `contracts`의 커밋 전 hook과 CI가 `tools/contract_check.py`를 돌린다.

## 계약이 보장하지 않는 것

아래는 스키마로 표현할 수 없어 소비자가 검증해야 한다. `streaming`을 만들 때 요구사항으로 추가한다.

- `event_id`가 실제로 고유한지(중복 제거는 소비자의 일이다)
- `CLICK`·`ADD_TO_CART`·`REMOVE_FROM_CART`에 `product_id`가 있는지, 수량이 양수인지
- `occurred_at`이 미래이거나 지나치게 과거인지
