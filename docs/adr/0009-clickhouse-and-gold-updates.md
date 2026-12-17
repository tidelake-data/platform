---
id: ADR-0009
title: 조회 저장소 ClickHouse의 제품과 버전, gold의 값을 고치는 방식, 로컬 메모리 상한 20GiB
status: 채택
date: 2026-12-17
---

# ADR-0009 조회 저장소 ClickHouse의 제품과 버전, gold의 값을 고치는 방식, 로컬 메모리 상한 20GiB

## 맥락

ADR-0002가 조회에 ClickHouse를 쓰기로 정했다. 변경 005에서 실제로 띄우려면 버전, 배포 방식, Flink에서 쓰는 방법을 정해야 한다.
gold의 값은 늦은 이벤트가 오면 고쳐진다(변경 005의 사용자 결정). Iceberg와 ClickHouse가 각각 "키마다 최신 값 하나"를 내는 방법이 필요하다.
ClickHouse와 gold 잡이 더해져 로컬 메모리 상한(INFRA-R8, 13GiB)을 넘는다. ADR-0007에 따라 TLS와 인증은 필수다.

## 결정

- **ClickHouse 26.8 LTS**(이미지 `26.8.67.13`)를 **Altinity Kubernetes Operator 0.28.0**으로 띄운다. 로컬은 샤드 1, 복제 1이고 Keeper는 두지 않는다. 선언(`ClickHouseInstallation`)은 Argo CD가 반영한다.
- Flink에서는 **ClickHouse 공식 Flink 커넥터 0.3.0**(`flink-connector-clickhouse-2.0.0`, DataStream API)으로 쓴다. 전달은 적어도 한 번이다.
- **ClickHouse의 gold 테이블은 `ReplacingMergeTree`** 이고 버전 컬럼은 그 키에 반영된 이벤트 수(`event_count`)다. 조회는 `FINAL`로 한다. 같은 행이 다시 오거나 순서가 바뀌어 와도 이벤트를 가장 많이 반영한 행이 남는다.
- **Iceberg의 gold 테이블은 형식 버전 2의 upsert**(`FlinkSink`의 `upsert`, 동등 삭제)로 고친다. 파티션의 원본 컬럼은 키에 포함한다.
- **로컬 메모리 상한 합을 13GiB에서 20GiB로 올린다**(INFRA-R8). 계산은 변경 005 설계의 "자원 예산"에 있다.

## 검토한 대안

| 대안 | 버린 이유 |
| --- | --- |
| ClickHouse 공식 오퍼레이터 0.0.9 | API가 `v1alpha` 단계이고 복제 1에도 Keeper 클러스터가 필요해 파드와 메모리가 늘어난다. TLS 설정은 가장 단순해 1.0이 나오면 다시 본다 |
| 오퍼레이터 없이 직접 만든 차트 | 사용자, 설정 변경에 따른 재시작, 저장소 확장을 직접 다뤄야 한다. Kafka와 PostgreSQL을 오퍼레이터로 둔 것과도 어긋난다 |
| ClickHouse 최신 안정판(26.11) | 달마다 판이 바뀐다. LTS는 수정만 받는다 |
| Flink JDBC 커넥터로 쓰기 | ClickHouse가 직접 지원하지 않는 경로다. 배치와 재시도를 따로 맞춰야 한다 |
| ClickHouse가 Iceberg 카탈로그를 읽어 조회 | 적재가 없어 단순하지만 조회마다 오브젝트 스토리지를 읽고, Polaris 인증 연동을 확인하지 못했다. 사용자가 사본 방식을 선택했다(2026-12-17) |
| Kafka gold 토픽을 거쳐 ClickHouse가 읽기 | 토픽, 계약, 소비 설정이 하나씩 더 생긴다. 지금은 읽는 쪽이 ClickHouse 하나뿐이다 |
| Iceberg에 새 값을 추가만 하고 읽을 때 최신을 고르기 | 읽는 쪽(Spark, e2e, ClickHouse)이 모두 같은 규칙을 구현해야 한다 |
| `IcebergSink`의 삭제 벡터 변환 | 실험 표기다(ADR-0008의 다시 볼 조건과 같다) |
| 버전 컬럼을 보낸 순번이나 시각으로 | 다시 시작하면 순번이 되돌아가 옛 값이 이긴다. 이벤트 수는 내용이 늘 때만 커진다 |

## 결과

- 좋아지는 점: Iceberg는 정확히 한 번, ClickHouse는 적어도 한 번에 덮어쓰기라 두 저장소가 같은 최종 값에 닿는다. 트랜잭션을 묶지 않는다.
- 감수할 점:
  - 동등 삭제 파일이 쌓여 gold 읽기가 느려진다. 컴팩션은 7단계(`batch`)에서 한다.
  - ClickHouse는 병합 전까지 옛 행을 가지고 있어 `FINAL` 없이 조회하면 값이 겹친다.
  - 상한 20GiB는 메모리 32GB 장비를 전제로 한다. 16GB 장비에서는 전체가 뜨지 않는다.
  - 공식 커넥터가 시험한 Flink는 2.0.x와 최신판이다. 2.3.1에서의 동작, 로컬 CA 신뢰, e2e의 동등 삭제 읽기는 문서로 확인하지 못했다. 구현 첫 순서에서 실측한다(변경 005 설계).
- 다시 볼 조건: 실측에서 커넥터가 Flink 2.3.1과 맞지 않으면 ClickHouse Java 클라이언트로 직접 쓰는 sink를 검토한다. 공식 오퍼레이터가 1.0이 되면 교체를 검토한다.
