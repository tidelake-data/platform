# 진행 상태

마지막 갱신: 2026-12-21. 이 파일은 덮어쓴다(50줄 이내). 결정의 이유는 `docs/adr/`에 둔다.
목표와 단계별 완료 기준, 다룰 문제는 `docs/ROADMAP.md`에 있다.

## 지금 단계

**3단계(이벤트 한 줄 관통) 구현 중.** 각 레포의 코드는 끝났고, 잡을 실제 클러스터에 띄워 끝에서 끝으로 검증하는 일이 남았다.

| 단계 | 내용 | 상태 |
| --- | --- | --- |
| 1 | 메인 레포와 하네스, `contracts` 첫 이벤트 스키마 | 완료 |
| 2 | `infra`: 로컬 kind에 Kafka, 스키마 레지스트리, SeaweedFS. Argo CD로 반영, TLS·인증 | 완료 |
| 3 | 이벤트 한 줄 관통: `loadgen` → Kafka → Flink → Iceberg bronze | 구현 중(끝에서 끝 검증 전) |
| 4 | 이벤트 완성: silver(변경 004) → gold·ClickHouse(005) → 견고성(006) | 004, 005 코드 완료(잡 배포와 SILVER-R8, GOLD-R11·R12의 실행은 3단계와 같이 보류). ClickHouse는 로컬에 떠 있다 |
| 5 | CDC 한 줄 관통 | 대기 |
| 6 | CDC 완성과 스트림 결합 | 대기 |
| 7 | `batch`: 백필, 병합, 컴팩션, Airflow | 대기 |
| 8 | 클라우드 부하 테스트 | 대기 |
| 9 | `backend`, `frontend` | 대기 |

## 레포 상태

| 레포 | 내용 | CI | `main` 보호 |
| --- | --- | --- | --- |
| `platform`(메인) | 하네스, 문서 | 있음 | 있음 |
| `contracts` | 행동 이벤트, 격리 레코드, gold 테이블 셋의 계약 0.3.0 | 있음 | 있음 |
| `infra` | 로컬 플랫폼, 카탈로그, Flink 오퍼레이터, 격리 토픽, ClickHouse(INFRA-R1~R15, R17~R20) | 있음(`checks`, 야간 `cluster`) | 있음 |
| `loadgen` | 행동 이벤트 생성기, 결함 주입, 쏠림과 늦은 이벤트, gold 기대 값 | 있음 | 있음 |
| `streaming` | Flink 잡 `bronze-behavior`, `silver-behavior`, `gold-behavior` | 있음(`checks`, `image`) | 있음 |
| `batch`, `backend`, `frontend` | 비어 있음 | 없음 | 없음 |

새 레포는 첫 커밋의 CI가 통과한 직후에 `main` 보호(필수 검사 `checks`, PR 필수, 관리자 포함, 강제 push 금지)를 건다.

## 아직 하지 않은 것

- 규칙 로딩 확인: 다음 세션을 `repos/contracts`에서 시작해 `.py` 파일을 열었을 때 어떤 규칙이 실리는지 확인한다(메인 `.claude/rules/`가 함께 실리는지, 같은 규칙이 두 번 실리는지).
- 계약의 패키지 배포, 버전 올리기 PR 자동 생성: 지금은 각 레포가 `contracts.lock`의 커밋에서 빌드 때 생성한다.
- 변경분 커버리지는 레포의 CI를 만들 때, 변이 테스트는 3단계 야간 워크플로에 넣는다.
- `post-edit-format` hook은 Python만 다룬다. Java와 TypeScript는 해당 레포를 만들 때 추가한다.
- backend의 서비스 목록은 9단계 spec에서 정한다(ADR-0005). 야간 워크플로는 하네스 점검만 있다. `e2e/`는 손으로 실행한다(gold 검증은 JDK 17이나 21이 필요하다. 이 Mac의 기본 JDK 24에서는 Spark가 뜨지 않는다). 야간에 넣는 것은 3단계 마무리에서 정한다. `infra`의 실제 클러스터 검사는 야간과 수동 실행이다(이 Mac에서 2026-12-21에 50건 통과).
- `loadgen`이 실행마다 같은 세션 번호를 다시 쓴다. 끝난 세션은 하루 동안 다시 열리지 않아(GOLD-R4), 같은 스택에서 1시간 31분 뒤에 다시 보내면 gold e2e가 어긋난다. 세션 번호를 실행마다 다르게 만드는 것을 검토한다.

## 다음 할 일

1. **보류 중(사용자 결정, 2026-12-15)**: 이미지 저장소를 Harbor로, 빌드 머신을 self-hosted 러너로 바꾼다. 사용자가 다른 장비에서 세팅한다. 그때 ADR을 쓰고 `streaming`의 `image` 워크플로와 `infra`의 이미지 주소를 고친다. 지금의 `ghcr.io` 이미지는 비공개라 클러스터가 받지 못한다. 아래 2~4는 이것이 끝난 뒤에 한다.
2. `infra`의 브랜치 `feat/003-streaming-job`(잡 배포 선언, INFRA-R16)에 `KAFKA_DLQ_TOPIC`, silver 잡과 gold 잡의 배포(`infra`의 005 T4, 카탈로그 계정의 `gold` 권한 포함)를 더해 `cluster` 워크플로로 검증하고 머지한다.
3. 메인 `e2e/`를 실제 클러스터에서 돌린다(BRONZE-R4·R5, INGEST-R8~R10, SILVER-R8, GOLD-R11·R12). Spark가 카탈로그와 S3에 붙는 설정은 이때 처음 확인된다. 첫 처리량을 기록한다.
4. 마무리: INFRA-R16을 현재 동작 문서에 넣고, 설계 문서에 구현 중 달라진 점을 반영하고, 변경 003, 004, 005를 `archive/`로 옮기고, 각 레포의 tasks를 지운다.
5. Harbor와 무관하게 할 수 있는 것: 변경 006(견고성)의 spec.
