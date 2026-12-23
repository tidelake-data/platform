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
| INGEST-R12 | 격리 토픽(DLQ) `commerce.behavior.dlq.v1`의 메시지는 원본의 토픽, 파티션, 오프셋, 사유 코드, 격리한 잡의 이름을 가진다. 해독할 수 없는 메시지는 키와 값의 바이트도 가진다. |
| INGEST-R13 | `loadgen`은 지정한 비율만큼 이미 보낸 이벤트를 같은 `event_id`로 다시 보낸다. |
| INGEST-R14 | `loadgen`은 지정한 비율만큼 이벤트를 발생 순서와 다르게 보낸다. |
| INGEST-R15 | `loadgen`은 지정한 비율만큼 규칙을 어긴 이벤트와 해독할 수 없는 메시지를 보낸다. |
| INGEST-R16 | `loadgen`은 결함을 섞어 보낸 뒤 기대 결과(silver에 있어야 할 `event_id`와 사유별 격리 건수)를 파일로 남긴다. 시드와 비율이 같으면 이 파일도 같다. |
| INGEST-R17 | `loadgen`은 지정한 비율만큼 이벤트의 `product_id`를 상품 하나로 몰아 보낸다. |
| INGEST-R18 | `loadgen`은 지정한 비율만큼 발생 시각이 과거이지만 silver의 판정 기간 안인 이벤트를 보낸다. |
| INGEST-R20 | `loadgen`은 지정한 초당 건수를 넘지 않게 속도를 맞춰 보낸다. |
| INGEST-R19 | `loadgen`의 기대 결과 파일은 gold 세 테이블의 키별 기대 값을 가진다. 시드, 비율, 기준 시각이 같으면 이 값도 같다. |

## 현재 동작

- **토픽**: `commerce.behavior.v1` 하나에 모든 행동 이벤트가 실린다. 추가만 되고 수정·삭제는 없다. 기록 시각은 브로커가 받은 시각이다(INFRA-R18).
- **격리 토픽**: `commerce.behavior.dlq.v1`. 처리에서 걸러 낸 메시지가 사유와 함께 실린다. 키는 없고 보존은 7일이다.
  스키마는 `QuarantinedRecord`(원본의 토픽·파티션·오프셋·기록 시각, 사유 코드 `reason`, 설명 `detail`, 잡 이름 `job`, 해독 불가일 때만 원본 키·값의 바이트)다.
  사유 코드는 문자열이다(enum에 값을 더하면 옛 소비자가 읽지 못한다). 쓰는 쪽은 `streaming`뿐이고 적어도 한 번 전달이라, 읽는 쪽은 원본 위치와 잡 이름으로 겹친 것을 가린다.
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
  이미 같은 스키마가 있으면 아무것도 하지 않는다. 로컬에서는 `infra`의 `up.sh`가 `contracts.lock`의 커밋으로 실행한다.
- **생산자**: `repos/loadgen`에서 `uv run python -m tidelake_loadgen --count <건수> [--seed <시드>] [--base-time-ms <시각>] [--ids-file <파일>] [--rate <초당 건수>]`.
  출력은 한 줄(`acked=<건수> failed=<건수>`)이다. 실패가 있거나 등록된 스키마가 없으면 종료 코드가 1이다.
  스키마 자동 등록은 꺼져 있다. `--ids-file`은 보낸 `event_id`를 한 줄에 하나씩 남긴다. `--rate`는 속도만 늦춘다.
- **결함 주입**: `--duplicate-rate`, `--out-of-order-rate`, `--violation-rate`, `--undecodable-rate`(0 이상 1 미만)로 중복, 순서 뒤바뀜, 규칙 위반, 해독 불가 메시지를 섞는다.
  건수는 `--count`에 비율을 곱해 반올림한다. 중복은 그만큼 더 보내고, 규칙 위반과 해독 불가는 그만큼을 바꿔 보낸다. 규칙 위반은 사유 넷에 고르게 나눈다.
  `--expect-file`은 파이프라인이 만들어야 할 결과를 JSON으로 남긴다(`sent`, `silver_event_ids`, `quarantined`, `duplicates`, `gold`). 비율을 맞출 수 없으면 보내지 않고 실패한다.
- **쏠림과 늦은 이벤트**: `--skew-rate`는 그 비율의 이벤트의 `product_id`를 상품 하나로 바꾼다. `--late-rate`는 발생 시각을 기준 시각보다 10분에서 30분 과거로 바꾼다.
- **gold 기대 값**: 기대 결과의 `gold`는 silver에 있어야 할 이벤트를 gold 세 테이블의 규칙으로 집계한 키별 행이다([`GOLD.md`](GOLD.md)). 시각은 UTC 밀리초다.
- **발생 시각의 범위**: 기준 시각(기본은 보내는 때)에서 앞으로 늘어난다. 폭이 4분을 넘는 계획은 보내지 않는다(silver가 5분 넘게 미래인 이벤트를 격리한다). 건수가 크면 `--mean-interval-ms`를 줄인다.
- **세션 번호**는 `session-<시드>-<사용자>-<순번>`이다. `loadgen`의 타입은 `contracts.lock`의 커밋에서 생성한다(`tools/generate_types.py`).

## 계약이 보장하지 않는 것

아래는 스키마로 표현할 수 없어 소비자가 검증한다. silver 잡이 한다([`SILVER.md`](SILVER.md)).

- `event_id`가 실제로 고유한지
- `CLICK`·`ADD_TO_CART`·`REMOVE_FROM_CART`에 `product_id`가 있는지, 수량이 양수인지
- `occurred_at`이 미래이거나 지나치게 과거인지
