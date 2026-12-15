# BRONZE: 원본 적재

Kafka에 들어온 이벤트를 값의 변경 없이 Iceberg 테이블에 쌓는 스트리밍 잡이다. 정제와 중복 제거는 하지 않는다(silver의 일이다).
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

## 현재 동작

- **잡**: `repos/streaming/jobs/bronze-behavior`(Flink 2.3.1, Java 17). Kafka에서 Avro 메시지를 읽어(스키마 레지스트리) Iceberg `FlinkSink`로 추가만 한다.
  테이블이 없으면 만든다. 체크포인트마다 커밋하므로 체크포인트 간격(기본 10초)만큼 늦게 보인다.
- **테이블**: `bronze.behavior_events`. 컬럼은 계약 스키마의 필드 순서 그대로에 `kafka_partition`, `kafka_offset`, `kafka_timestamp`가 붙는다.
  컬럼 정의는 빌드 때 `contracts.lock`의 커밋에서 받은 스키마에서 만든다. 파티션은 `occurred_at`의 일 단위다.
- **접속 정보**: 환경변수로 받는다(`repos/streaming/.env.example`). 신뢰할 CA는 JVM의 신뢰 저장소로 받는다.
- **이미지**: `main`의 커밋마다 CI가 `ghcr.io/tidelake-data/streaming:<커밋 해시>`를 만든다(amd64, arm64).
- **검사 시점**: 변환과 테이블 정의는 단위 테스트, 잡 전체는 Flink 미니 클러스터와 로컬 Iceberg 카탈로그로 도는 통합 테스트가 매 PR에서 본다(R1~R3, R4의 500건).
  실제 Kafka·카탈로그·오브젝트 스토리지를 거치는 R4(10,000건)와 R5는 메인의 `e2e/`가 본다.
- **끝에서 끝 검증**: `infra`의 `up.sh`로 띄우고 접속 정보를 환경변수로 올린 뒤 `uv run pytest -m e2e --no-cov e2e`.
  처리량 측정 결과는 `e2e/results/throughput.json`에 남는다(git 제외).

## 아직 없는 것

- **실제 클러스터에서의 실행**: 잡의 배포 선언과 `e2e/`는 써 두었지만 아직 실제 클러스터에서 돌려 보지 않았다. R4(10,000건)와 R5의 첫 측정값이 없다.
- 중복 제거, 늦은 이벤트, 잘못된 형식의 격리, 장애 후 복구 검증: 4단계.
- 컴팩션과 스냅숏 정리: 7단계. 그전까지 작은 파일이 쌓인다.
