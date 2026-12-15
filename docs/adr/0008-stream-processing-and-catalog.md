---
id: ADR-0008
title: 스트림 처리와 테이블 카탈로그의 제품과 버전
status: 채택
date: 2026-12-15
---

# ADR-0008 스트림 처리와 테이블 카탈로그의 제품과 버전

## 맥락

ADR-0002가 Flink와 Iceberg를 쓰기로 정했다. 3단계에서 실제로 띄우려면 버전, 배포 방식, Iceberg 카탈로그를 정해야 한다.
카탈로그는 Flink, Spark, ClickHouse가 같은 방식으로 붙어야 하고, ADR-0007에 따라 인증이 필수다.

## 결정

- **Flink 2.3.1(Java 17)** 을 **Flink Kubernetes Operator 1.16.1** 로 배포한다. 잡은 `FlinkDeployment` 선언이고 Argo CD가 반영한다.
- **Iceberg 1.12.0**, Flink 싱크는 문서가 기본으로 두는 `FlinkSink`를 쓴다.
- **카탈로그는 Apache Polaris 1.9.1**(Iceberg REST 카탈로그)이고 저장소는 PostgreSQL이다.
- **PostgreSQL은 CloudNativePG 오퍼레이터**로 띄운다. 5단계의 원천 DB에도 같은 오퍼레이터를 쓴다.
- 생산자는 스키마를 등록하지 않는다. 스키마는 `contracts`의 등록 도구로만 레지스트리에 들어간다.

## 검토한 대안

| 대안 | 버린 이유 |
| --- | --- |
| Flink 1.20(LTS) | 새로 시작하는 프로젝트이고 Iceberg 1.12와 커넥터가 2.3을 지원한다 |
| Lakekeeper | 자체 계정 발급이 없어 외부 인증 서버나 쿠버네티스 토큰이 필요하다 |
| Nessie, Gravitino | 외부 인증 서버가 필요하다. Gravitino는 기본 힙이 1GiB다 |
| JDBC 카탈로그 | 엔진마다 DB 접속 정보를 따로 줘야 하고 운영에서 바꿔야 한다 |
| 차트로 PostgreSQL 단독 설치 | 원천 DB에 필요한 복제 설정, 백업, 장애 조치를 직접 다뤄야 한다 |

## 결과

- 좋아지는 점: 엔진이 모두 REST 카탈로그 하나에 붙는다. Polaris가 OAuth2 클라이언트 자격 증명을 자체 발급해 외부 인증 서버가 필요 없다.
- 감수할 점:
  - 구성 요소가 늘어 로컬 메모리 예산이 6.5GiB에서 13GiB로 커진다. 메모리 16GB 장비에서는 전체가 뜨지 않을 수 있다.
  - SeaweedFS에 STS가 없어 Polaris가 임시 자격 증명을 내려 주지 못한다. 엔진이 S3 키를 직접 가진다. 운영(S3)에서는 임시 자격 증명으로 바꾼다.
  - Polaris의 파드 TLS와 메모리, JVM 클라이언트의 로컬 CA 신뢰, SeaweedFS의 체크섬 업로드 호환은 문서로 확인하지 못했다. 구현 첫 순서에서 실측한다(변경 003 설계).
- 다시 볼 조건: `IcebergSink`가 실험 표기를 벗으면 4단계 이후 교체를 검토한다. 실측에서 Polaris가 조건을 못 맞추면 Lakekeeper를 다시 본다.
