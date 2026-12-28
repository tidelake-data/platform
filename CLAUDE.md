# etl-project (메인 레포, GitHub `tidelake-data/platform`)

초대규모까지 수평 확장되는 커머스 ETL 플랫폼의 조종석이다. 서비스 코드는 없고 하네스 원본, 문서, E2E를 둔다.
지금 단계와 다음 할 일은 `docs/STATUS.md`에 있다.

## 레포 지도

`repos/` 아래 디렉터리는 각각 독립된 git 레포이고 `repos/`는 이 레포의 `.gitignore`에 들어 있다. 목록의 원본은 `harness/config.toml`이다.

| 경로 | 내용 | 상태 |
| --- | --- | --- |
| `repos/contracts/` | Avro 스키마, 토픽 정의, 계약 검사 도구 | 있음 |
| `repos/loadgen/` | 부하 생성기 (Python) | 있음 |
| `repos/streaming/` | Flink 잡 (Java, Spring 없음) | 있음 |
| `repos/batch/` | Spark 잡, Airflow DAG (Python) | 있음 |
| `repos/backend/` | 운영 API (Java, Spring Boot). MSA, 외부 접근은 `api-gateway`로만 | 예정 |
| `repos/frontend/` | 운영 대시보드 (TypeScript) | 예정 |
| `repos/infra/` | Helm, Argo CD, 로컬 클러스터(Terraform, Debezium 설정은 예정) | 있음 |

- git 명령은 바꾼 파일이 속한 레포 디렉터리에서 실행한다. 메인 레포에서 하위 레포 파일을 커밋하지 않는다.
- 한 레포 안의 작업은 그 레포에서 Claude Code를 실행한다. 메인 레포 실행은 여러 레포에 걸친 작업에만 쓴다.
- 레포끼리는 서로 직접 참조하지 않고 `contracts`의 버전만 참조한다.

## 문서 위치

| 찾는 것 | 위치 |
| --- | --- |
| 전체 영역 한 장 요약(요구사항 수, 테스트 없는 요구사항, 관련 레포) | `docs/trace/INDEX.md` (생성물) |
| 요구사항 ID → 테스트·구현 파일 | `docs/trace/<영역>.md` (생성물, 직접 고치지 않는다) |
| 기능 영역의 현재 동작과 요구사항 ID | `docs/capabilities/<영역>.md` |
| 진행 중인 변경의 spec, design | `docs/changes/NNN-<slug>/` (한 레포 안의 변경도 여기에 둔다) |
| 진행 중인 변경의 tasks | 작업하는 레포의 `docs/changes/NNN-<slug>/tasks.md` (끝나면 삭제) |
| 끝난 변경의 spec, design | `docs/changes/archive/` (평소에는 읽지 않는다) |
| 전체 아키텍처 그림(데이터 흐름, 운영 기반) | `docs/ARCHITECTURE.md` |
| 아키텍처 결정 | `docs/adr/` |
| 목표, 단계, 다룰 문제 | `docs/ROADMAP.md` |
| 품질 기준과 예외 규칙 | `CONSTRAINTS.md` |
| 코드 구조·모듈화·디렉터리 규칙 | 원본 `harness/rules/`(공통 `code-structure`, `testing`, 스택별 `python`, `batch`, `java`, `flink`, `spring`, `msa`, `typescript`, `infra`). 각 레포의 `.claude/rules/`에 자기 스택 것만 배포된다 |

읽는 순서를 지켜 필요한 것만 연다.

- **전체 검토·분석**: `INDEX.md` → 볼 영역의 추적 색인 → 색인이 가리키는 파일. 레포를 통째로 훑지 않는다.
- **기능 수정**: 영역의 추적 색인에서 ID 행을 찾아 그 파일로 바로 간다. 동작의 배경이 필요할 때만 현재 동작 문서를 연다.
- **기능 추가**: 현재 동작 문서 → 변경 문서 작성 → 구현.
- `docs/changes/archive/`는 읽지 않는다.

## 명령

```bash
python3 scripts/harness.py bootstrap   # 하위 레포 내려받기 + 하네스 배포 + git hook 설치
python3 scripts/harness.py sync        # .claude 설정·CONSTRAINTS.md 등을 하위 레포에 배포
python3 scripts/harness.py trace       # 추적 색인 다시 만들기
python3 scripts/harness.py check       # 배포 일치·문서 크기·예외 만료·색인 최신 여부
uv run pytest && uv run mypy && ruff check . && ruff format --check .
```

작업을 끝내기 전에 위 검사를 돌리고 결과를 그대로 보고한다. 실패는 실패라고 보고한다.

## 작업 규칙

- 품질 기준은 `CONSTRAINTS.md`를 따른다. 바닥층 검사는 어떤 경우에도 끄지 않는다.
- 코드 구조는 각 레포 `.claude/rules/`의 구조 규칙을 따른다(해당 파일을 다룰 때 자동으로 실린다). 정해진 자리가 없는 최상위 디렉터리는 만들기 전에 확인한다.
- 변경 크기에 맞는 문서를 먼저 쓴다. 절차와 문서 형식은 `.claude/rules/sdd-workflow.md`에 있다(해당 경로를 다룰 때 자동으로 실린다).
- 요구사항 ID(`INGEST-R3`)는 기능 영역에 고정한다. 테스트 이름이나 설명에 `[INGEST-R3]`, 커밋 본문 끝에 `Refs: INGEST-R3`을 적는다.
- 하네스 파일(`.claude/`, `CONSTRAINTS.md`, `ruff.toml`, `.editorconfig`)은 이 레포에서만 고치고 `sync`로 배포한다.
- `.env` 계열 파일은 읽지 않는다. 값이 필요하면 `.env.example`을 보거나 사용자에게 묻는다.
- 운영 변경은 git을 거친다. 클러스터와 클라우드에 직접 적용하는 명령은 실행하지 않는다.
- 커밋과 push는 사용자가 요청할 때만 한다. 커밋은 Conventional Commits 형식에 한국어 설명을 쓴다.
- 답변, 문서, 주석, 커밋 메시지는 한국어로 쓴다. 식별자, 경로, 로그 메시지는 영어로 쓴다.
- 주석은 무엇이 아니라 왜를 쓴다. 근거가 요구사항이면 ID를 적는다.
