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
| BRONZE-R8 | bronze 잡은 자기가 가진 계약보다 새 버전(깨지지 않는 변경)으로 쓴 메시지를 만나도 멈추지 않고, 자기가 아는 필드를 bronze에 적재한다. |

## 현재 동작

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
- **복구 검증**(R7): `uv run pytest -m "e2e and recovery" --no-cov e2e`. 3만 건을 초당 250건으로 보내는 동안 잡의 TaskManager와 JobManager를 한 번씩 지우고 같은 대조를 한다. 다시 뜨는 데 걸린 시간은 `e2e/results/recovery.json`에 남는다. 2026-12-23의 첫 측정은 bronze 4.3초와 24.2초, silver 12.7초와 39.9초, gold 6.4초와 41.4초다(TaskManager, JobManager 순). 이 Mac에서 손으로 돌린다.

## 아직 없는 것

- Kafka, 오브젝트 스토리지, 카탈로그를 죽이는 검증: 로컬은 모두 1대라 8단계(클라우드)에서 한다.
- 컴팩션과 스냅숏 정리: 7단계. 그전까지 작은 파일이 쌓인다.
