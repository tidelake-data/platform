---
id: ADR-0002
title: 수집은 Kafka, 실시간은 Flink(Java), 저장은 Iceberg, 배치는 Spark(Python), 서버는 Spring Boot로 한다
status: 채택
date: 2026-12-15
---

# ADR-0002 수집은 Kafka, 실시간은 Flink(Java), 저장은 Iceberg, 배치는 Spark(Python), 서버는 Spring Boot로 한다

## 맥락

목표는 초대규모까지 수평 확장되는 커머스 ETL 플랫폼을 만들고 확장성과 정확성을 측정치로 증명하는 것이다.
학습과 포트폴리오 용도이며, 이벤트 스트림(양이 많고 추가만 됨)과 CDC 스트림(수정·삭제가 있음)을 함께 다룬다.

## 결정

| 영역 | 선택 | 이유 |
| --- | --- | --- |
| 수집 | Kafka, Avro, 스키마 레지스트리 | 재생이 가능해 재처리의 기반이 된다 |
| CDC | Debezium, 원천은 PostgreSQL | 트랜잭션 로그를 읽어 원천 부하가 작고 삭제도 잡는다 |
| 실시간 처리 | Flink, 순수 Java(Spring 없음) | 이벤트 시간, 상태, 체크포인트를 가장 완전하게 지원한다. Flink가 코드를 직렬화해 여러 노드로 보내므로 Spring 컨테이너와 섞지 않는다 |
| 저장 | Iceberg, S3 호환 스토리지(로컬은 SeaweedFS. ADR-0006에서 MinIO를 바꿨다) | 저장과 연산이 분리되어 구조 변경 없이 커진다 |
| 배치 | Spark(PySpark), Airflow | 백필, 병합, 컴팩션. 연산은 엔진 안에서 돌아 Python이어도 손실이 작다 |
| 조회 | ClickHouse | 대량 집계를 초 단위로 응답한다 |
| 메인 서버 | Spring Boot(Java) | 운영 API와 파이프라인 제어. `streaming`과 빌드 도구를 공유한다 |
| 화면 | TypeScript | 운영 대시보드 |
| 인프라 | Kubernetes(로컬 kind. ADR-0006에서 k3d를 바꿨다), Helm, Terraform, Argo CD | 로컬과 클라우드에 같은 매니페스트를 쓴다 |
| 관측성 | Prometheus, Grafana, OpenTelemetry | 처리량·지연·랙을 증거로 남긴다 |

## 검토한 대안

| 대안 | 버린 이유 |
| --- | --- |
| 실시간까지 Spark Structured Streaming(Python)으로 통일 | 학습 부담은 줄지만 지연 시간과 이벤트 시간 처리의 정교함이 떨어져 목표의 설득력이 약해진다 |
| PyFlink | Java와 Python 프로세스 사이 전달 비용으로 대규모에서 처리량 손실이 크다 |
| 서버를 FastAPI로 | 사용자가 메인 서버는 Spring으로 정했다 |

## 결과

- 좋아지는 점: 넓게 쓰이는 기술(Spring, Kafka, Spark, Airflow)과 대규모 실시간의 표준(Flink)을 함께 다룬다.
- 감수할 점: 언어가 셋(Java, Python, TypeScript)이라 레포마다 도구가 다르다. 범위가 넓어 한 줄을 끝까지 관통한 뒤 넓힌다.
- 다시 볼 조건: 3단계(이벤트 한 줄 관통)에서 Flink 학습 비용이 일정을 막으면 실시간 엔진 선택을 다시 본다.
