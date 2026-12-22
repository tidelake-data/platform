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

## 현재 동작

- **잡**: `repos/streaming/jobs/bronze-behavior`(Flink 2.3.1, Java 17). Kafka에서 메시지를 바이트로 읽어 잡 안에서 해독하고(스키마 레지스트리는 조회만 한다) Iceberg `FlinkSink`로 추가만 한다.
  테이블이 없으면 만든다. 체크포인트마다 커밋하므로 체크포인트 간격(기본 10초)만큼 늦게 보인다.
- **테이블**: `bronze.behavior_events`. 컬럼은 계약 스키마의 필드 순서 그대로에 `kafka_partition`, `kafka_offset`, `kafka_timestamp`가 붙는다.
  컬럼 정의는 빌드 때 `contracts.lock`의 커밋에서 받은 스키마에서 만든다. 파티션은 `occurred_at`의 일 단위다.
- **읽지 못한 메시지**: 형식 표시가 없거나, 등록되지 않은 스키마를 가리키거나, 내용이 깨진 값은 사유 `UNDECODABLE`로 격리 토픽에 보낸다(원본 키와 값의 바이트 포함). bronze에는 넣지 않는다.
  레지스트리에 닿지 못한 것은 격리하지 않고 잡이 실패해 다시 시작한다. 격리 레코드의 스키마가 등록돼 있지 않으면 잡이 시작하지 않는다.
- **접속 정보**: 환경변수로 받는다(`repos/streaming/.env.example`). 신뢰할 CA는 JVM의 신뢰 저장소로 받는다.
- **이미지**: `main`의 커밋마다 `image` 워크플로가 self-hosted 러너에서 `localhost:8444/tidelake/streaming:<커밋 해시>`를 만들어 클러스터 안의 저장소에 올린다(ADR-0010). 잡마다 jar 하나가 들어 있다(`bronze-behavior.jar`, `silver-behavior.jar`, `gold-behavior.jar`).
- **검사 시점**: 변환과 테이블 정의는 단위 테스트, 잡 전체는 Flink 미니 클러스터와 로컬 Iceberg 카탈로그로 도는 통합 테스트가 매 PR에서 본다(R1~R3, R4의 500건, R6).
  실제 Kafka·카탈로그·오브젝트 스토리지를 거치는 R4(10,000건)와 R5는 메인의 `e2e/`가 본다.
- **끝에서 끝 검증**: `infra`의 `up.sh`로 띄우고 접속 정보를 환경변수로 올린 뒤 `uv run pytest -m e2e --no-cov e2e`.
  처리량 측정 결과는 `e2e/results/throughput.json`에 남는다(git 제외).

## 아직 없는 것

- **실제 클러스터에서의 실행**: 잡의 배포 선언과 `e2e/`는 써 두었지만 아직 실제 클러스터에서 돌려 보지 않았다. R4(10,000건)와 R5의 첫 측정값이 없다.
- 실제 클러스터에서 노드를 죽이는 복구 검증: 변경 006.
- 컴팩션과 스냅숏 정리: 7단계. 그전까지 작은 파일이 쌓인다.
