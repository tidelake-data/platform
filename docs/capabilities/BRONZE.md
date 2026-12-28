# BRONZE: 원본 적재

Kafka에 들어온 이벤트를 값의 변경 없이 Iceberg 테이블에 쌓는 스트리밍 잡이다. 정제와 중복 제거는 하지 않는다([`SILVER.md`](SILVER.md)의 일이다).
결정의 이유는 ADR-0008에 있다.

- 관련 레포: `streaming`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/BRONZE.md`](../trace/BRONZE.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| BRONZE-R1 | 스트리밍 잡은 `commerce.behavior.v1`의 이벤트를 Iceberg 테이블 `bronze.behavior_events`에 값의 변경 없이 적재한다. |
| BRONZE-R2 | bronze의 각 행은 원본 필드 전부와 Kafka의 파티션, 오프셋, 기록 시각을 가진다. |
| BRONZE-R3 | `bronze.behavior_events`는 `occurred_at`의 날짜(UTC)로 파티션한다. |
| BRONZE-R4 | 장애가 없을 때, 토픽에 들어간 이벤트 N건에 대해 bronze의 행 수는 N이고 `event_id`의 집합이 같다. |
| BRONZE-R5 | 명령 하나로 N건을 보내고 bronze에 모두 쌓일 때까지의 시간과 초당 건수를 재서 기록한다. |
| BRONZE-R6 | bronze 잡은 해독할 수 없는 메시지를 만나도 멈추지 않고, 그 메시지를 격리 토픽으로 보낸다. |
| BRONZE-R7 | 실제 클러스터에서 이벤트를 보내는 도중에 bronze 잡의 Pod가 죽어도, 잡이 다시 뜬 뒤 bronze의 행 수는 보낸 건수 N이고 `event_id`의 집합이 같다. |
| BRONZE-R9 | 처리 능력보다 빠르게 이벤트가 들어오는 동안 bronze 잡은 재시작하지 않고 체크포인트를 계속 완료하며, 전송이 끝난 뒤 lag이 0으로 돌아오고 bronze의 건수가 보낸 건수와 같다. |
| BRONZE-R8 | bronze 잡은 자기가 가진 계약보다 새 버전(깨지지 않는 변경)으로 쓴 메시지를 만나도 멈추지 않고, 자기가 아는 필드를 bronze에 적재한다. |
| BRONZE-R10 | 스트리밍 잡은 CDC 토픽 셋의 변경 레코드 가운데 격리하지 않은 것을 한 건마다 한 행으로 Iceberg 테이블 `bronze.cdc_<테이블>`에 값의 변경 없이 추가한다. 각 행은 레코드의 필드 전부와 Kafka의 파티션, 오프셋, 기록 시각을 가진다. |
| BRONZE-R11 | `bronze.cdc_<테이블>`은 원천의 커밋 시각의 날짜(UTC)로 파티션한다. |
| BRONZE-R12 | 장애가 없을 때, CDC 토픽에 들어온 레코드의 (파티션, 오프셋) 집합은 그 토픽의 bronze 행과 격리 레코드가 가리키는 (파티션, 오프셋) 집합의 합과 같고 둘은 겹치지 않는다. |
| BRONZE-R13 | `bronze.cdc_<테이블>`의 행을 기본 키마다 위치 값이 가장 큰 것 하나로 줄이고 동작 종류가 삭제인 것을 빼면, 그 행 집합이 원천 테이블과 같다. |

## 현재 동작

- **CDC의 bronze**(R10~R13): 잡 `cdc-tables`([`CDC.md`](CDC.md))가 테이블마다 `bronze.cdc_<테이블>`에 추가만 한다. 컬럼은 계약의 필드(시각도 문자열 그대로)에 `source_committed_at`(`source_ts_ms`를 시각 타입으로 옮긴 것, 일 단위 파티션의 기준)과 Kafka의 위치 셋이 붙는다. 커넥터가 다시 보낸 레코드도 한 행으로 남고, 격리한 레코드는 넣지 않는다([`CDCOPS.md`](CDCOPS.md)). R10, R11은 `streaming`의 미니 클러스터가, R12, R13은 메인의 `e2e/test_cdc_pipeline.py`가 본다. R12는 토픽의 처음과 끝 오프셋 사이를 bronze와 격리 토픽의 위치로 대조하고, 결함을 넣은 토픽의 R10, R12는 `e2e/test_cdc_faults.py`가 본다. 아래 항목은 이벤트의 bronze다.

- **잡**: `repos/streaming/jobs/bronze-behavior`(Flink 2.3.1, Java 17). Kafka에서 메시지를 바이트로 읽어 잡 안에서 해독하고(스키마 레지스트리는 조회만 한다) Iceberg `FlinkSink`로 추가만 한다.
  테이블이 없으면 만든다. 체크포인트마다 커밋하므로 체크포인트 간격(기본 10초)만큼 늦게 보인다.
- **테이블**: `bronze.behavior_events`. 컬럼은 계약 스키마의 필드 순서 그대로에 `kafka_partition`, `kafka_offset`, `kafka_timestamp`가 붙는다.
  컬럼 정의는 빌드 때 `contracts.lock`의 커밋에서 받은 스키마에서 만든다. 파티션은 `occurred_at`의 일 단위다.
- **읽지 못한 메시지**: 형식 표시가 없거나, 등록되지 않은 스키마를 가리키거나, 내용이 깨진 값은 사유 `UNDECODABLE`로 격리 토픽에 보낸다(원본 키와 값의 바이트 포함). bronze에는 넣지 않는다.
  레지스트리에 닿지 못한 것은 격리하지 않고 잡이 실패해 다시 시작한다. 격리 레코드의 스키마가 등록돼 있지 않으면 잡이 시작하지 않는다.
- **잡보다 새 계약의 메시지**: 메시지의 스키마 번호로 쓴 쪽의 스키마를 찾아 잡의 스키마로 맞춰 읽는다. 잡이 모르는 필드는 버리고, 모르는 `event_type`은 `UNKNOWN`으로 쌓는다(silver가 격리한다). 그 값은 bronze에 남지 않으므로 계약을 올릴 때는 잡을 먼저 올린다. 생산자가 여럿이 되는 9단계 전에 다시 본다.
- **접속 정보**: 환경변수로 받는다(`repos/streaming/.env.example`). 신뢰할 CA는 JVM의 신뢰 저장소로 받는다.
- **이미지**: `main`의 커밋마다 `image` 워크플로가 self-hosted 러너에서 `localhost:8444/tidelake/streaming:<커밋 해시>`를 만들어 클러스터 안의 저장소에 올린다(ADR-0010). 잡마다 jar 하나가 들어 있다(`bronze-behavior.jar`, `silver-behavior.jar`, `gold-behavior.jar`).
- **검사 시점**: 변환과 테이블 정의는 단위 테스트, 잡 전체는 Flink 미니 클러스터와 로컬 Iceberg 카탈로그로 도는 통합 테스트가 매 PR에서 본다(R1~R3, R4의 500건, R6, R8).
  실제 Kafka·카탈로그·오브젝트 스토리지를 거치는 R4(10,000건)와 R5는 메인의 `e2e/`가 본다(손으로 실행한다. 2026-12-21에 로컬 클러스터에서 통과했다). R5의 첫 측정값은 10만 건에 초당 15,696건이다(보내기 3.01초, 끝에서 끝 6.37초).
- **끝에서 끝 검증**: `infra`의 `up.sh`로 띄우고 접속 정보를 환경변수로 올린 뒤 `uv run pytest -m e2e --no-cov e2e`.
  처리량 측정 결과는 `e2e/results/throughput.json`에 남는다(git 제외).
- **복구 검증**(R7): `uv run pytest -m "e2e and recovery" --no-cov e2e`. 3만 건을 초당 250건으로 보내는 동안 잡의 TaskManager와 JobManager를 한 번씩 지우고 같은 대조를 한다. 다시 뜨는 데 걸린 시간은 `e2e/results/recovery.json`에 남는다. 2026-12-23의 측정은 bronze 4.3초와 31.5초, silver 6.3초와 31.5초, gold 4.3초와 29.3초다(TaskManager, JobManager 순). 이 Mac에서 손으로 돌린다.
- **역압 검증**(R9): `uv run pytest -m "e2e and backpressure" --no-cov e2e`. 결함을 섞은 10만 건을 속도 제한 없이 보내 밀리게 하고, 잡 셋이 재시작하지 않는지와 다 따라잡은 뒤 bronze·silver·gold·ClickHouse의 결과가 기대 결과와 같은지 본다(SILVER-R12, GOLD-R15). 보내는 도중 ClickHouse를 내렸다 올리는 검증도 여기 있다(GOLD-R16). 밀린 건수와 재시작 횟수는 지표로 읽는다([`OBS.md`](OBS.md)). 결과는 `e2e/results/backpressure.json`에 남는다. 2026-12-23의 측정은 최대 밀린 건수 105,000건, 보낸 뒤 밀린 건수가 0으로 돌아오기까지 27.7초, silver 35.5초, gold는 그 뒤 87.7초다. ClickHouse는 43.8초 내려가 있었다.
- **처리량**: TaskManager의 CPU 상한을 0.5코어로 낮춘 뒤(INFRA-R8) R5의 측정값은 10만 건에 초당 6,056건이다(2026-12-23).

## 아직 없는 것

- Kafka, 오브젝트 스토리지, 카탈로그를 죽이는 검증: 로컬은 모두 1대라 하지 못한다. 8단계(클라우드)를 건너뛰어 검증하지 않은 채로 둔다.
- 고아 파일 정리는 없다. 컴팩션과 스냅숏 만료는 [`BATCH.md`](BATCH.md)에 있다.
