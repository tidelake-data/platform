<!-- scripts/harness.py trace가 생성한다. 직접 고치지 않는다. -->
# INGEST 추적 색인

| ID | 요구사항 | 테스트 | 구현 |
| --- | --- | --- | --- |
| INGEST-R1 | 행동 이벤트는 UUID 형식의 `event_id`를 반드시 가진다. 재전송된 이벤트는 같은 `event_id`를 가진다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc`<br>`repos/contracts/tools/contract_check.py` |
| INGEST-R2 | 행동 이벤트는 행동이 일어난 시각 `occurred_at`(UTC, 밀리초)을 반드시 가진다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc` |
| INGEST-R3 | 토픽 `commerce.behavior.v1`의 메시지 키는 `user_id`이고 null이 될 수 없다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc`<br>`repos/contracts/tools/contract_check.py` |
| INGEST-R4 | `event_type`은 스키마에 정한 값만 보낼 수 있고, 읽는 쪽 스키마에 없는 값은 `UNKNOWN`으로 읽힌다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc` |
| INGEST-R5 | 토픽마다 통과해야 하는 예시와 거부돼야 하는 예시가 있고, 검사 결과가 그 기대와 같다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/tools/contract_check.py` |
| INGEST-R6 | 스키마를 바꾸면 변경 수준(깨짐은 major, 추가는 minor, 설명은 patch)만큼 `VERSION`을 올려야 하고, 모자라면 검사가 실패한다. | `repos/contracts/tests/test_contract_check.py` | `repos/contracts/tools/contract_check.py` |
