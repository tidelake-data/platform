# etl-project

초대규모까지 수평 확장되는 커머스 ETL 플랫폼. 이벤트 스트림과 CDC 스트림을 Kafka로 받아 Flink로 처리하고
Iceberg에 쌓는다. 이 레포는 메인 레포로, 서비스 코드 없이 하네스 원본과 문서, E2E를 둔다.

```
                ┌→ (이벤트) ─────────────────────┐
부하 생성기 ────┤                                 ├→ Kafka → Flink ─┬→ Iceberg (bronze → silver → gold)
                └→ PostgreSQL → Debezium (CDC) ──┘                  │      ↑ Spark: 백필·병합·컴팩션
                                                                    └→ ClickHouse (실시간 조회)
```

## 레포

| 디렉터리 | 내용 |
| --- | --- |
| `./` | 하네스 원본, 문서, E2E |
| `repos/contracts/` | Avro 스키마, 토픽 정의, 계약 검사 |
| `repos/` 아래 `loadgen`, `streaming`, `batch`, `backend`, `frontend`, `infra` | 예정 |

`repos/` 아래 디렉터리는 각각 독립된 git 레포이고 메인 레포에는 포함되지 않는다. 목록은 `harness/config.toml`에 있다.

## 시작하기

```bash
python3 scripts/harness.py bootstrap   # 하위 레포 내려받기, 하네스 배포, git hook 설치
uv run pytest                          # 하네스 스크립트 테스트
python3 scripts/harness.py check       # 배포 일치, 문서 크기, 예외 만료, 추적 색인
```

필요한 도구: git, Python 3.12 이상, uv, ruff, lefthook, actionlint.

## 문서

| 문서 | 내용 |
| --- | --- |
| [`docs/STATUS.md`](docs/STATUS.md) | 지금 단계와 다음 할 일 |
| [`CONSTRAINTS.md`](CONSTRAINTS.md) | 품질 기준: 끌 수 없는 바닥층과 조절하는 절차층 |
| [`docs/capabilities/`](docs/capabilities/) | 기능 영역별 현재 동작과 요구사항 |
| [`docs/trace/`](docs/trace/) | 요구사항 → 테스트·구현 파일(생성물) |
| [`docs/ROADMAP.md`](docs/ROADMAP.md) | 목표, 단계, 다룰 문제, 규모 증명 계획 |
| [`docs/changes/`](docs/changes/) | 진행 중인 변경의 spec, design(작업 목록은 각 레포에 둔다) |
| [`docs/adr/`](docs/adr/) | 아키텍처 결정과 이유 |
