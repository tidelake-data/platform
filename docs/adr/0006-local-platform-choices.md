---
id: ADR-0006
title: 로컬 플랫폼은 kind, Strimzi, Confluent Schema Registry, SeaweedFS로 구성한다
status: 채택
date: 2026-12-15
---

# ADR-0006 로컬 플랫폼은 kind, Strimzi, Confluent Schema Registry, SeaweedFS로 구성한다

ADR-0002의 "로컬은 MinIO"와 "로컬 k3d"를 이 결정으로 바꾼다. 나머지 스택은 그대로다.

## 맥락

2단계에서 로컬 클러스터에 Kafka, 스키마 레지스트리, 오브젝트 스토리지를 띄운다. 제품을 고르면서 확인한 사실이다.

- MinIO 커뮤니티 판은 2025년 12월에 유지보수 모드가 됐고 2026년에 저장소가 보관 처리됐다. 보안 패치를 기대할 수 없다.
- Flink의 Avro 연동은 Confluent 형식(메시지 앞 5바이트에 스키마 ID)을 기본으로 지원한다.
- 개발 장비에는 kind, kubectl, helm이 설치되어 있고 k3d는 없다. 메모리는 16GB이고 Docker에 약 12.5GB가 할당되어 있다.
- Kafka 4부터는 ZooKeeper가 없는 KRaft 방식만 있다.

## 결정

| 영역 | 선택 | 이유 |
| --- | --- | --- |
| 로컬 클러스터 | kind | 추가 설치가 없고 표준 Kubernetes에 가깝다. GitHub 제공 러너에서도 돈다 |
| Kafka | Strimzi 오퍼레이터, KRaft | 쿠버네티스에서 Kafka를 운영하는 표준 방식이다. 토픽도 선언(KafkaTopic)으로 관리한다 |
| 스키마 레지스트리 | Confluent Schema Registry | Flink와의 연동 위험이 가장 낮다. 라이선스(Confluent Community License)는 경쟁 서비스 제공만 금지해 이 프로젝트에 제약이 없다 |
| 오브젝트 스토리지(로컬·테스트) | SeaweedFS | 활발히 개발되는 Apache 2.0 오픈소스이고 S3 호환 API를 제공한다 |

운영(클라우드)의 오브젝트 스토리지는 S3다. SeaweedFS는 로컬과 테스트에서만 쓴다.
버전은 구현할 때 릴리스 노트를 확인해 고정하고 `infra` 레포에 적는다.

## 검토한 대안

| 대안 | 버린 이유 |
| --- | --- |
| MinIO 유지 | 지금은 동작하지만 유지보수가 끝났다 |
| RustFS | MinIO와 사용법이 비슷하지만 신생 프로젝트라 성숙도가 낮다 |
| Apicurio Registry | Apache 2.0이지만 Confluent 호환 모드로 설정해야 Flink와 맞고, 호환 모드에 보고된 버그가 있다 |
| k3d | 더 가볍지만 추가 설치가 필요하다 |
| Kafka를 일반 Helm 차트로 설치 | 토픽·사용자를 선언으로 관리하지 못하고 운영 환경과 방식이 달라진다 |

## 결과

- 좋아지는 점: 유지보수되는 제품만 쓴다. 로컬과 CI가 같은 도구(kind)로 돈다.
- 감수할 점: SeaweedFS의 S3 호환성이 Iceberg가 쓰는 기능을 모두 덮는지는 3단계에서 실제로 확인해야 한다. 로컬(SeaweedFS)과 운영(S3)의 차이에서 오는 문제는 클라우드 부하 테스트 전에 드러나지 않을 수 있다.
- 다시 볼 조건: 3단계에서 Iceberg 쓰기가 SeaweedFS에서 실패하면 오브젝트 스토리지를 다시 고른다. 로컬 메모리가 모자라면 구성 요소별 상한을 조정하거나 k3d를 다시 검토한다.
