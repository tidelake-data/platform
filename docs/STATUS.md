# 진행 상태

마지막 갱신: 2026-12-15. 이 파일은 덮어쓴다(50줄 이내). 결정의 이유는 `docs/adr/`에 둔다.

## 지금 단계

**1단계(메인 레포와 하네스, 첫 이벤트 스키마): 구현 완료, 사용자 검토 대기**

| 단계 | 내용 | 상태 |
| --- | --- | --- |
| 1 | 메인 레포와 하네스, `contracts` 첫 이벤트 스키마 | 검토 대기 |
| 2 | `infra`: 로컬 k3d에 Kafka, 스키마 레지스트리, MinIO | 대기 |
| 3 | 이벤트 한 줄 관통: `loadgen` → Kafka → Flink → Iceberg bronze | 대기 |
| 4 | 이벤트 완성: silver·gold, ClickHouse, 이벤트 쪽 문제 목록 | 대기 |
| 5 | CDC 한 줄 관통 | 대기 |
| 6 | CDC 완성과 스트림 결합 | 대기 |
| 7 | `batch`: 백필, 병합, 컴팩션, Airflow | 대기 |
| 8 | 클라우드 부하 테스트 | 대기 |
| 9 | `backend`, `frontend` | 대기 |

목표와 단계별 완료 기준, 다룰 문제는 `docs/ROADMAP.md`에 있다.

## 사용자 확인이 필요한 것

- `docs/changes/001-behavior-event-contract/spec.md`의 "사용자가 검토할 결정" 5가지
- 브랜치 보호 설정(아래 "아직 하지 않은 것" 첫 항목)

## 아직 하지 않은 것

- **브랜치 보호**: 첫 CI가 통과하면 모든 레포의 `main`에 필수 검사(checks)와 직접 push 금지를 건다. 이것이 걸리기 전까지 검사는 강제가 아니라 권고다.
- 언어별 CI 워크플로(Java, TypeScript 등)는 첫 해당 레포가 생길 때 `harness/repos/<레포>/`에 만든다.
- 계약의 타입 생성과 패키지 배포, 버전 올리기 PR 자동 생성: 3단계에서 첫 소비자와 함께 만든다.
- 야간 워크플로는 하네스 점검(하위 레포 최신 커밋 기준)만 있다. E2E와 벤치마크는 3단계 이후에 넣는다.
- `post-edit-format` hook은 Python만 다룬다. Java와 TypeScript는 해당 레포를 만들 때 추가한다.
- 구조 규칙(`harness/rules/`)의 의존 방향 검사(import-linter, ArchUnit 등)는 해당 레포를 만들 때 넣는다. 그전까지는 문서 규칙이다.
- backend의 서비스 목록은 9단계 spec에서 정한다(`api-gateway`만 확정, ADR-0005).
- 변경분 커버리지는 CI가 실제로 돌기 시작할 때, 변이 테스트는 3단계 야간 워크플로에 넣는다.
- 규칙 로딩 확인: 다음 세션을 `repos/contracts`에서 시작해 `.py` 파일을 열었을 때 어떤 규칙이 실리는지 확인한다(메인 `.claude/rules/`가 함께 실리는지, 같은 규칙이 두 번 실리는지).

## 다음 할 일

1. 사용자 검토 반영 후 변경 001의 spec을 `docs/changes/archive/`로 옮기고 `contracts`의 tasks 폴더를 삭제한다.
2. 2단계 spec 작성: `infra` 레포와 로컬 k3d 구성.
