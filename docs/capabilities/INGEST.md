# INGEST: 이벤트 수집

사용자 행동 이벤트가 Kafka에 들어오기까지의 계약과, 그 계약대로 이벤트를 보내는 생산자(`loadgen`)다.
Kafka에서 읽어 쌓는 쪽은 [`BRONZE.md`](BRONZE.md)에 있다.

- 관련 레포: `contracts`, `loadgen`, `infra`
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
| INGEST-R7 | 토픽의 값 스키마는 `contracts`의 고정한 버전에서 스키마 레지스트리의 주제 `<토픽>-value`로 등록한다. 등록은 명령 하나로 하고 다시 실행해도 결과가 같다. |
| INGEST-R8 | 생산자는 스키마를 등록하지 않는다. 주제에 등록된 최신 스키마로만 직렬화하고, 등록된 스키마가 없으면 보내지 않고 실패한다. |
| INGEST-R9 | `loadgen`은 지정한 건수의 행동 이벤트를 `commerce.behavior.v1`에 `user_id`를 키로 보내고, 브로커가 확인한 건수와 실패한 건수를 출력한다. |
| INGEST-R10 | `loadgen`은 전달에 실패한 이벤트가 하나라도 있으면 0이 아닌 종료 코드로 끝난다. |
| INGEST-R11 | `loadgen`이 만드는 이벤트 열은 시드, 건수, 기준 시각이 같으면 같다. |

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
- **스키마 등록**: `repos/contracts/tools/register_schemas.py`가 `topics.toml`의 토픽마다 주제 `<토픽>-value`에 등록한다.
  이미 같은 스키마가 있으면 아무것도 하지 않는다. 로컬에서는 `infra`의 `scripts/register-schemas.sh`가
  `contracts.lock`의 커밋으로 실행하고, `up.sh`가 끝에 한 번 부른다.
- **생산자**: `repos/loadgen`에서 `uv run python -m tidelake_loadgen --count <건수> [--seed <시드>] [--base-time-ms <시각>] [--ids-file <파일>]`.
  출력은 한 줄(`acked=<건수> failed=<건수>`)이다. 실패가 있거나 등록된 스키마가 없으면 종료 코드가 1이다.
  스키마 자동 등록은 꺼져 있다. `--ids-file`은 보낸 `event_id`를 한 줄에 하나씩 남긴다(끝에서 끝 검증용).
- **이벤트 타입**: `loadgen`의 타입은 `contracts.lock`의 커밋에서 생성한다(`tools/generate_types.py`). 손으로 고치지 않는다.

## 계약이 보장하지 않는 것

아래는 스키마로 표현할 수 없어 소비자가 검증해야 한다. `streaming`을 만들 때 요구사항으로 추가한다.

- `event_id`가 실제로 고유한지(중복 제거는 소비자의 일이다)
- `CLICK`·`ADD_TO_CART`·`REMOVE_FROM_CART`에 `product_id`가 있는지, 수량이 양수인지
- `occurred_at`이 미래이거나 지나치게 과거인지
