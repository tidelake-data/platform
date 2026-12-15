# 진행 상태

마지막 갱신: 2026-12-15. 이 파일은 덮어쓴다(50줄 이내). 결정의 이유는 `docs/adr/`에 둔다.
목표와 단계별 완료 기준, 다룰 문제는 `docs/ROADMAP.md`에 있다.

## 지금 단계

**2단계 완료. 3단계(이벤트 한 줄 관통)는 spec과 설계 작성 완료, 사용자 승인 대기.**

| 단계 | 내용 | 상태 |
| --- | --- | --- |
| 1 | 메인 레포와 하네스, `contracts` 첫 이벤트 스키마 | 완료 |
| 2 | `infra`: 로컬 kind에 Kafka, 스키마 레지스트리, SeaweedFS. Argo CD로 반영, TLS·인증 | 완료 |
| 3 | 이벤트 한 줄 관통: `loadgen` → Kafka → Flink → Iceberg bronze | spec 승인 대기 |
| 4 | 이벤트 완성: silver·gold, ClickHouse, 이벤트 쪽 문제 목록 | 대기 |
| 5 | CDC 한 줄 관통 | 대기 |
| 6 | CDC 완성과 스트림 결합 | 대기 |
| 7 | `batch`: 백필, 병합, 컴팩션, Airflow | 대기 |
| 8 | 클라우드 부하 테스트 | 대기 |
| 9 | `backend`, `frontend` | 대기 |

## 레포 상태

| 레포 | 내용 | CI | `main` 보호 |
| --- | --- | --- | --- |
| `platform`(메인) | 하네스, 문서 | 있음 | 있음 |
| `contracts` | 행동 이벤트 계약 0.1.0 | 있음 | 있음 |
| `infra` | 로컬 플랫폼(INFRA-R1~R14) | 있음(`checks`, 야간 `cluster`) | 있음 |
| `loadgen`, `streaming`, `batch`, `backend`, `frontend` | 비어 있음 | 없음 | 없음 |

새 레포는 첫 커밋의 CI가 통과한 직후에 `main` 보호(필수 검사 `checks`, PR 필수, 관리자 포함, 강제 push 금지)를 건다.

## 아직 하지 않은 것

- 규칙 로딩 확인: 다음 세션을 `repos/contracts`에서 시작해 `.py` 파일을 열었을 때 어떤 규칙이 실리는지 확인한다(메인 `.claude/rules/`가 함께 실리는지, 같은 규칙이 두 번 실리는지).
- 계약의 타입 생성과 패키지 배포, 버전 올리기 PR 자동 생성: 3단계에서 첫 소비자와 함께 만든다.
- 변경분 커버리지는 레포의 CI를 만들 때, 변이 테스트는 3단계 야간 워크플로에 넣는다.
- 구조 규칙(`harness/rules/`)의 의존 방향 검사(import-linter, ArchUnit 등)는 해당 레포를 만들 때 넣는다. 그전까지는 문서 규칙이다.
- 언어별 CI 워크플로(Java, TypeScript 등)는 첫 해당 레포가 생길 때 `harness/repos/<레포>/`에 만든다.
- `post-edit-format` hook은 Python만 다룬다. Java와 TypeScript는 해당 레포를 만들 때 추가한다.
- 야간 워크플로는 하네스 점검만 있다. E2E와 벤치마크는 3단계 이후에 넣는다.
- `infra`의 실제 클러스터 검사는 야간과 수동 실행이다(약 6분). 이 Mac에서는 아직 띄워 보지 않았다(GitHub 러너에서만 검증).
- backend의 서비스 목록은 9단계 spec에서 정한다(`api-gateway`만 확정, ADR-0005).

## 다음 할 일

1. 변경 003(`docs/changes/003-event-walking-skeleton/`)의 spec과 설계를 사용자가 승인한다.
2. 설계의 "구현 전에 실측으로 확인할 것"을 `infra`에서 먼저 확인한다. 안 되는 것이 있으면 설계를 고친다.
3. 순서대로 구현한다: `contracts`(등록 도구) → `infra`(기반) → `loadgen`, `streaming` → `infra`(잡 배포) → 메인 `e2e/`.
