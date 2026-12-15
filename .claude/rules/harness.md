---
paths:
  - ".claude/**"
  - "harness/config.toml"
  - "harness/**"
  - "scripts/harness.py"
  - "CONSTRAINTS.md"
  - "ruff.toml"
  - ".editorconfig"
  - ".github/workflows/**"
  - "lefthook.yml"
---

# 하네스 수정 규칙

## 원본과 배포

- 하네스 파일의 원본은 메인 레포다. `harness/config.toml`의 `[sync]`에 적힌 파일이 하위 레포에 복사된다.
- 코드 구조 규칙의 원본은 `harness/rules/`이고 하위 레포의 `.claude/rules/`로 배포된다. 메인의 `.claude/rules/`에 두지 않는다(두면 메인에서 하위 레포 파일을 다룰 때 같은 규칙이 두 번 실린다).
- 원본을 고치면 `python3 scripts/harness.py sync`를 돌리고, 바뀐 하위 레포마다 따로 커밋한다.
- 하위 레포는 `.harness.lock`(파일별 sha256)과 `.claude/harness/check.py`로 배포 파일이 레포 안에서 고쳐지지 않았는지 스스로 검사한다.
- 하위 레포는 `repos/` 아래에 둔다. 새 하위 레포는 `harness/config.toml`의 `[repos]`와 `CLAUDE.md`의 레포 지도에 추가한 뒤 `sync`한다.
- 새 레포는 첫 커밋의 CI가 통과한 직후에 `main` 보호(필수 검사 `checks`, PR 필수, 관리자 포함, 강제 push 금지)를 건다.

## 하위 레포와 묶인 검사

- 레포 고유의 CI 워크플로와 `lefthook.yml`의 원본은 `harness/repos/<레포>/`에 두고 `[repos.<레포>] files`로 배포한다. 레포에서 직접 고치면 잠금 검사가 실패한다.
- 커버리지 하한은 `[repos.<레포>] coverage_min`이 기준이다. 레포의 설정이 이보다 낮거나 분기 측정이 빠지면 레포의 검사가 실패한다.
- `trace`는 색인을 만들 때 본 하위 레포 커밋을 `docs/trace/SOURCES.json`에 적는다. 메인 CI는 그 커밋을 내려받아 검사한다(`bootstrap --pinned`).
- 그래서 순서를 지킨다: 하위 레포를 먼저 커밋·push → 메인에서 `trace` → 메인 커밋. 기록된 커밋이 push되지 않았으면 메인 CI가 실패한다.
- 하위 레포의 최신 커밋과 메인이 어긋났는지는 야간 워크플로(`nightly.yml`)가 본다.

## 기준을 바꿀 때

- 품질 기준을 낮추는 변경(규칙 제거, 상한 완화, 커버리지 하한 인하)은 사용자 확인과 ADR이 필요하다.
- `tests/test_harness_config.py`가 배포 목록, 문서 상한, 차단 규칙, 커버리지 하한, CI 검사 단계를 지킨다. 기준을 바꾸면 이 테스트도 함께 고쳐야 통과한다.
- 문서 크기 상한은 `harness/config.toml`의 `[[limits]]`에 있다. 상한에 걸리면 상한을 올리지 말고 문서를 줄이거나 나눈다.
- 절차를 줄이는 예외는 `harness/exceptions.toml`에 만료일과 함께 적는다. 바닥층에는 예외를 두지 않는다.

## hook

- `guard-secrets.py`(PreToolUse): 비밀값을 화면에 꺼내는 Bash 명령을 막는다. 검사 도중 오류가 나도 통과시키지 않고 막는다. 판정 사례는 `.claude/hooks/tests/`에 있고, 규칙을 바꾸면 사례를 먼저 추가한다.
- `post-edit-format.py`(PostToolUse): 편집한 파일을 포맷하고, 자동으로 못 고치는 lint 오류를 돌려준다. 새 언어를 추가할 때는 `commands_for`에 넣는다.
- hook은 빠른 피드백용이다. 관문은 CI이고, CI는 같은 검사를 전체 대상으로 다시 돈다.

## CI

- PR 검사는 GitHub 제공 러너에서 10분 안에 끝나게 유지한다. 무거운 E2E와 벤치마크는 야간 워크플로로 분리한다.
- 서드파티 액션은 커밋 SHA로 고정하고 옆에 버전 주석을 단다. 기본 권한은 `contents: read`다.
- 워크플로를 고치면 `actionlint`를 돌린다.
- 흔들리는 테스트는 재실행으로 넘기지 않는다. 원인을 고치거나 야간 검사로 옮긴다.
