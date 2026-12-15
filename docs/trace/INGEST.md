<!-- scripts/harness.py trace가 생성한다. 직접 고치지 않는다. -->
# INGEST 추적 색인

| ID | 요구사항 | 테스트 | 구현 |
| --- | --- | --- | --- |
| INGEST-R1 | 행동 이벤트는 UUID 형식의 `event_id`를 반드시 가진다. 재전송된 이벤트는 같은 `event_id`를 가진다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc`<br>`repos/contracts/tools/contract_check.py` |
| INGEST-R2 | 행동 이벤트는 행동이 일어난 시각 `occurred_at`(UTC, 밀리초)을 반드시 가진다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc` |
| INGEST-R3 | 토픽 `commerce.behavior.v1`의 메시지 키는 `user_id`이고 null이 될 수 없다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc`<br>`repos/contracts/tools/contract_check.py`<br>`repos/loadgen/src/tidelake_loadgen/behavior/send.py` |
| INGEST-R4 | `event_type`은 스키마에 정한 값만 보낼 수 있고, 읽는 쪽 스키마에 없는 값은 `UNKNOWN`으로 읽힌다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/schemas/avro/commerce/behavior/UserBehaviorEvent.avsc` |
| INGEST-R5 | 토픽마다 통과해야 하는 예시와 거부돼야 하는 예시가 있고, 검사 결과가 그 기대와 같다. | `repos/contracts/tests/test_behavior_event.py` | `repos/contracts/tools/contract_check.py` |
| INGEST-R6 | 스키마를 바꾸면 변경 수준(깨짐은 major, 추가는 minor, 설명은 patch)만큼 `VERSION`을 올려야 하고, 모자라면 검사가 실패한다. | `repos/contracts/tests/test_contract_check.py` | `repos/contracts/tools/contract_check.py` |
| INGEST-R7 | 토픽의 값 스키마는 `contracts`의 고정한 버전에서 스키마 레지스트리의 주제 `<토픽>-value`로 등록한다. 등록은 명령 하나로 하고 다시 실행해도 결과가 같다. | `repos/contracts/tests/test_register_schemas.py`<br>`repos/contracts/tests/test_register_schemas_http.py`<br>`repos/infra/tests/cluster/test_schema_registry.py` | `repos/contracts/tools/register_schemas.py`<br>`repos/infra/scripts/register-schemas.sh`<br>`repos/infra/scripts/up.sh` |
| INGEST-R8 | 생산자는 스키마를 등록하지 않는다. 주제에 등록된 최신 스키마로만 직렬화하고, 등록된 스키마가 없으면 보내지 않고 실패한다. | `e2e/test_event_pipeline.py`<br>`repos/loadgen/tests/behavior/test_send.py` | `repos/loadgen/pyproject.toml`<br>`repos/loadgen/src/tidelake_loadgen/behavior/io.py`<br>`repos/loadgen/src/tidelake_loadgen/behavior/model.py`<br>`repos/loadgen/src/tidelake_loadgen/behavior/send.py` |
| INGEST-R9 | `loadgen`은 지정한 건수의 행동 이벤트를 `commerce.behavior.v1`에 `user_id`를 키로 보내고, 브로커가 확인한 건수와 실패한 건수를 출력한다. | `e2e/test_event_pipeline.py`<br>`repos/loadgen/tests/behavior/test_generate.py`<br>`repos/loadgen/tests/behavior/test_send.py` | `repos/loadgen/src/tidelake_loadgen/behavior/model.py` |
| INGEST-R10 | `loadgen`은 전달에 실패한 이벤트가 하나라도 있으면 0이 아닌 종료 코드로 끝난다. | `e2e/test_event_pipeline.py`<br>`repos/loadgen/tests/behavior/test_send.py` | 없음 |
| INGEST-R11 | `loadgen`이 만드는 이벤트 열은 시드, 건수, 기준 시각이 같으면 같다. | `repos/loadgen/tests/behavior/test_generate.py`<br>`repos/loadgen/tests/behavior/test_send.py` | `repos/loadgen/src/tidelake_loadgen/behavior/generate.py`<br>`repos/loadgen/src/tidelake_loadgen/behavior/model.py` |
