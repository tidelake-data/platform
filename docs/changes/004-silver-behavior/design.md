---
spec: 004
status: 초안
---

# 004 설계

새 제품은 없다. 3단계의 스택(ADR-0008)을 그대로 쓴다.

## 데이터 흐름

```
loadgen(결함 주입) ──▶ Kafka commerce.behavior.v1 ──▶ bronze-behavior 잡 ──▶ Iceberg bronze.behavior_events
   │ 기대 결과 파일                                        │ 해독 실패                    │ 스냅숏을 이어 읽음
   ▼                                                       ▼                              ▼
e2e(메인): silver와 DLQ를          Kafka commerce.behavior.dlq.v1 ◀── 규칙 위반, 지연 ── silver-behavior 잡 ──▶ Iceberg silver.behavior_events
기대 결과와 비교
```

silver 잡의 단계:

1. **읽기**: Iceberg의 Flink source로 bronze 테이블을 처음부터 읽고, 이어서 새 스냅숏을 계속 읽는다.
2. **규칙 판정**(상태 없음): `MISSING_PRODUCT`, `INVALID_QUANTITY`, `FUTURE_TIMESTAMP`(bronze의 `kafka_timestamp`와 비교). `rule/`의 순수 클래스다.
3. **중복·지연 판정**(`event_id`로 키를 나눈 상태 연산자):
   - `occurred_at`이 워터마크보다 판정 기간 넘게 과거면 `LATE`로 격리한다. 이 이벤트의 상태는 이미 지워졌을 수 있어 중복 여부를 알 수 없기 때문이다.
   - 그 키를 본 적이 있으면 버린다(중복). 지표로만 센다.
   - 처음이면 통과시키고 "봤다"는 표시를 남긴다. `occurred_at + 판정 기간`에 이벤트 시간 타이머를 걸어 지운다.
4. **적재**: 통과한 이벤트를 `FlinkSink`로 추가한다. 격리 출력은 Kafka 싱크로 보낸다.

해독은 bronze 잡의 일이다. 해독할 수 없는 메시지는 bronze 잡이 DLQ로 보내고 bronze 테이블에는 넣지 않는다.

## 주요 결정

- **정확히 한 번**: 중복 판정 상태와 bronze를 읽은 위치, silver의 Iceberg 커밋이 같은 체크포인트에 묶인다. 다시 시작하면 마지막 체크포인트의 상태와 위치에서 이어 가고, 그 뒤에 쓴 파일은 커밋되지 않았으므로 silver에 겹치지 않는다(SILVER-R7).
- **격리 토픽은 적어도 한 번**: 격리 메시지는 다시 시작할 때 겹칠 수 있다. 원본의 토픽, 파티션, 오프셋, 잡 이름으로 구분한다. 트랜잭션 싱크는 쓰지 않는다(격리는 드물고, 트랜잭션은 체크포인트 간격만큼 지연과 운영 부담을 더한다). e2e는 이 넷의 조합이 고유한 건수로 비교한다.
- **워터마크**: 한 스냅숏 안의 파일은 병렬로 읽혀 순서가 섞인다. 과거 구간을 한꺼번에 읽을 때는 순서 어긋남이 1분을 훨씬 넘을 수 있어, 레코드에서 워터마크를 만들면 정상 이벤트가 `LATE`가 된다. 그래서 Iceberg source의 워터마크 기능(파일의 `occurred_at` 통계에서 워터마크를 내고 파일을 그 순서로 배정)을 쓴다. 이 방식은 파일의 최솟값을 쓰므로 미래 시각 하나가 워터마크를 밀어 올리지도 않는다.
- **지연**: 이벤트가 silver에 보이기까지 bronze의 커밋 대기(최대 10초), 새 스냅숏 확인 주기, silver의 커밋 대기(최대 10초)가 더해진다. 확인 주기는 잡의 설정으로 드러내고 기본 5초로 둔다.
- **DLQ의 원본**: silver 잡이 격리한 레코드는 원본 바이트 없이 Kafka 위치(bronze의 `kafka_partition`, `kafka_offset`)만 가진다. 원본은 bronze의 그 행이다.
- **키 쏠림**: 상태 연산자의 키는 `event_id`(UUID)라 고르게 퍼진다.
- **상태 크기**: 키마다 표시 1바이트와 타이머 하나. 초당 1만 건, 판정 기간 1시간이면 키 3,600만 개다. 로컬은 힙 상태 백엔드로 충분하지 않을 수 있어 RocksDB 상태 백엔드를 쓴다. 8단계의 규모에서는 판정 기간을 줄이거나 batch의 병합에 맡긴다.
- **테이블**: `silver.behavior_events`. 컬럼은 계약의 필드 전부와 `kafka_partition`, `kafka_offset`(bronze의 행을 찾아갈 수 있게). 파티션은 `days(occurred_at)`.
- **bronze 잡의 변경**: 레지스트리 역직렬화기 대신 바이트로 읽어 잡 안에서 해독한다. 해독 실패는 `UNDECODABLE`로 DLQ에 보낸다(BRONZE-R6). 유효한 메시지의 결과는 바뀌지 않는다.
- **공용 모듈**: 두 잡이 쓰게 되는 것을 `libs/`로 올린다(`flink.md`). `libs/serialization`(격리 레코드 만들기), `libs/connectors`(DLQ 싱크, 카탈로그 조립).
- **`loadgen`의 결함 주입**: 생성(순수 함수) 뒤에 결함을 입히는 단계를 둔다. 시드로 결정되고, 무엇을 넣었는지를 같이 돌려줘 기대 결과 파일을 만든다. 해독 불가 메시지는 Avro가 아닌 바이트를 그대로 보낸다. `LATE`는 발생 시각을 판정 기간보다 더 과거로 만든 이벤트를 워터마크가 충분히 나아간 뒤에 보내서 만든다.

## 계약 변경

- 토픽 `commerce.behavior.dlq.v1` 추가. 키는 없다. 스키마 `QuarantinedRecord`:

| 필드 | 타입 | 내용 |
| --- | --- | --- |
| `source_topic`, `source_partition`, `source_offset` | string, int, long | 원본의 위치 |
| `source_timestamp` | long(timestamp-millis) | 원본의 Kafka 기록 시각 |
| `source_key`, `source_value` | bytes 또는 null | 원본 그대로. 해독 불가일 때만 채운다 |
| `reason` | string | 사유 코드. enum으로 하지 않는다(사유는 늘어나고, enum에 값을 더하면 옛 소비자가 못 읽는다) |
| `detail` | string 또는 null | 사람이 읽을 설명 |
| `job` | string | 격리한 잡 |

- `VERSION` 0.1.0 → 0.2.0(추가). 기존 토픽과 스키마는 바뀌지 않는다.
- `topics.toml`의 `key`가 없는 토픽을 계약 검사 도구가 받는지 확인하고, 안 받으면 도구를 먼저 고친다.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `contracts` | 격리 토픽과 스키마, 예시, `VERSION` 0.2.0(INGEST-R12) |
| `loadgen` | 결함 주입과 기대 결과 파일(INGEST-R13~R16). `contracts.lock` 갱신 |
| `streaming` | `libs/` 신설, `jobs/silver-behavior` 추가, `bronze-behavior`의 해독 실패 격리(SILVER-R1~R7, BRONZE-R6). 이미지에 jar 둘 |
| `infra` | 격리 토픽 선언, `streaming` 사용자의 격리 토픽 쓰기 권한, 카탈로그 계정의 `silver` 권한, `silver-behavior`의 `FlinkDeployment`, 메모리 예산 확인. 3단계의 잡 배포 브랜치 위에 쌓는다 |
| `platform` | `e2e/`의 silver·격리 비교(SILVER-R8), 현재 동작 문서 `SILVER.md` |

순서: `contracts` → `loadgen`, `streaming`(병행) → `infra` → `platform`.
`infra`의 잡 배포와 SILVER-R8의 실행은 이미지 저장소가 준비된 뒤다. 그전까지 `streaming`의 통합 테스트가 가장 강한 검증이다.

## 검사 시점

| 요구사항 | 검사 | 어디서 | 시점 |
| --- | --- | --- | --- |
| INGEST-R12 | 계약 검사 | `contracts` | 매 PR |
| INGEST-R13~R16 | 단위 테스트 | `loadgen` | 매 PR |
| SILVER-R1~R6, BRONZE-R6 | 규칙의 단위 테스트, 연산자 테스트 하네스, 미니 클러스터 통합 테스트 | `streaming` | 매 PR |
| SILVER-R7 | 미니 클러스터 복구 테스트 | `streaming` | 매 PR |
| SILVER-R8 | 실제 클러스터에서 끝에서 끝으로 | 메인 `e2e/` | 수동(이미지 저장소가 준비된 뒤) |

SILVER-R8과 잡의 배포는 3단계의 남은 검증과 같이 이미지 저장소(Harbor)가 준비될 때까지 실행하지 못한다. 코드와 선언은 써 둔다.

## 구현 전에 실측으로 확인할 것

`streaming`의 첫 작업으로 미니 클러스터와 로컬 카탈로그에서 확인한다. 안 되면 구현을 멈추고 이 설계를 먼저 고친다.

| 항목 | 안 될 때의 대안 |
| --- | --- |
| Iceberg 1.12.0의 Flink source가 Flink 2.3에서 테이블을 처음부터 읽고 새 스냅숏을 이어 읽는지 | silver가 Kafka를 직접 읽는다 |
| source의 워터마크 기능으로 과거 구간을 한꺼번에 읽어도 정상 이벤트가 `LATE`가 되지 않는지 | 과거 구간을 읽는 동안은 지연 판정을 끄는 설정을 둔다 |
| 다시 시작했을 때 읽던 스냅숏 위치에서 이어 가는지(빠짐·겹침 없음) | silver가 Kafka를 직접 읽는다 |

## 자원 예산

silver 잡의 JobManager 1.5Gi와 TaskManager 2Gi를 더하면 약 15.7Gi로 지금 예산(13GiB)을 넘는다.
두 잡을 한 Flink 클러스터에 올릴 수 없으므로(애플리케이션 모드는 잡마다 클러스터가 하나다) 아래 중에서 `infra` 작업 때 실측으로 정하고, 예산을 바꿔야 하면 그때 spec을 고쳐 확인을 받는다.

- 로컬에서는 JobManager를 1Gi, TaskManager를 1.5Gi로 줄여 두 잡 합계 5Gi로 맞춘다(합계 약 13.7Gi, 예산 14GiB로 조정 필요).
- 또는 세션 클러스터 하나에 두 잡을 올린다(`FlinkSessionJob`). 메모리는 줄지만 잡 사이 격리가 없어진다.

## 검토한 대안

| 대안 | 버린 이유 |
| --- | --- |
| silver가 Kafka 토픽을 직접 읽기 | 지연은 작지만(최대 10초) Kafka 보존 기간이 지난 구간을 같은 잡으로 다시 만들 수 없고, 두 잡이 같은 해독 불가 메시지를 각각 격리한다. 레이크하우스의 기준 구조(bronze에서 silver를 만든다)와도 다르다. 아래 실측이 실패하면 이 안으로 돌아온다 |
| bronze 잡 하나에서 가지를 쳐 silver까지 쓰기 | 한 잡의 장애와 배포가 두 계층에 걸린다. 상태가 있는 쪽과 없는 쪽의 확장 기준이 다르다 |
| Iceberg upsert(동등 삭제)로 중복 제거 | 판정 기간이 필요 없지만 삭제 파일이 쌓여 읽기가 느려지고 컴팩션에 의존한다. 추가만 하는 테이블이 하류(gold, ClickHouse)에 단순하다 |
| 상태 TTL(처리 시간 기준)로 지우기 | 재처리 속도에 따라 결과가 달라진다. 이벤트 시간 타이머를 쓴다 |
| `LATE`를 통과시키기 | silver의 유일성을 보장할 수 없게 된다 |
| 격리 토픽에 트랜잭션 싱크 | 위 "격리 토픽은 적어도 한 번" 참고 |
| 불량을 Iceberg 테이블로 바로 쓰기 | 해독 불가 메시지는 형식이 없어 바이트로 둬야 하고, 알림과 재처리는 토픽이 다루기 쉽다 |

## 장애 시 동작

- 해독 불가, 규칙 위반: 격리하고 계속 돈다. 격리 비율은 지표로 낸다(알림은 관측성을 넣을 때).
- 격리 토픽에 쓸 수 없음: 잡이 실패하고 다시 시작한다. 격리를 조용히 버리지 않는다.
- 잡 재시작: 마지막 체크포인트에서 이어 간다. silver는 겹치지 않고, 격리 토픽은 겹칠 수 있다.
- 체크포인트 없이 처음부터 다시 시작(상태 유실): 이미 silver에 있는 이벤트가 다시 들어간다. 이 경우의 복구(구간 삭제 후 재적재)는 7단계의 런북과 batch가 맡는다.
- bronze 잡이 멈춤: bronze에 새 스냅숏이 없어 silver도 새로 쌓지 않는다. bronze가 돌아오면 이어서 읽는다.
- 입력이 끊김: 새 파일이 없으면 워터마크가 나아가지 않아 상태가 지워지지 않는다. 상태가 늘지는 않으므로 그대로 둔다.

## 성능 목표와 측정 방법

목표 수치는 없다. 3단계의 측정 명령을 silver까지 넓혀(보낸 뒤 silver에 기대한 건수가 쌓일 때까지) 초당 건수를 재고, bronze만 쌓을 때와의 차이를 기록한다.
