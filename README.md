# platform

초대규모까지 수평 확장되는 커머스 ETL 플랫폼이다. 이벤트 스트림과 CDC 스트림을 Kafka로 받아 Flink로 처리하고 Iceberg에 쌓는다. 학습과 포트폴리오 용도이며 운영을 전제로 설계한다.

이 레포는 메인 레포다. 서비스 코드는 없고 문서, 품질 규칙(하네스)의 원본, 끝에서 끝 검증(`e2e/`)을 둔다.

```
                ┌→ (이벤트) ─────────────────────┐
부하 생성기 ────┤                                 ├→ Kafka → Flink ─┬→ Iceberg (bronze → silver → gold)
                └→ PostgreSQL → Debezium (CDC) ──┘                  │      ↑ Spark: 백필·병합·컴팩션
                                                                    └→ ClickHouse (실시간 조회)
```

## 지금 되는 것

이벤트 쪽 경로와 CDC의 첫 테이블(상품)이 로컬 클러스터에서 끝까지 동작한다. 나머지 CDC 테이블, 배치, 운영 화면은 아직 없다(순서는 [`docs/ROADMAP.md`](docs/ROADMAP.md)).

- 부하 생성기가 보낸 이벤트가 bronze(원본) → silver(격리, 중복 제거) → gold(집계)를 거쳐 Iceberg와 ClickHouse에 쌓인다.
- 끝에서 끝 검증이 보낸 건수와 값이 쌓인 결과와 같은지 대조한다. 중복, 순서 뒤바뀜, 규칙 위반, 늦은 이벤트, 상품 쏠림을 일부러 섞어서 본다.
- 복구 검증이 처리 도중 Flink의 TaskManager와 JobManager를 지워도 결과가 같은지 확인한다.
- 모든 접속점에 TLS와 인증이 걸려 있고, 클러스터는 Argo CD가 git의 선언에서 반영한다.

## 레포

| 레포 | 내용 | 상태 |
| --- | --- | --- |
| `platform`(이 레포) | 문서, 하네스 원본, 끝에서 끝 검증 | 있음 |
| [`contracts`](https://github.com/tidelake-data/contracts) | Avro 스키마, 토픽과 테이블 정의, 계약 검사 | 있음 |
| [`loadgen`](https://github.com/tidelake-data/loadgen) | 부하 생성기(Python) | 있음 |
| [`streaming`](https://github.com/tidelake-data/streaming) | Flink 잡(Java) | 있음 |
| [`infra`](https://github.com/tidelake-data/infra) | Helm, Argo CD, 로컬 클러스터 | 있음 |
| `batch` | Spark 잡, Airflow DAG | 예정 |
| `backend`, `frontend` | 운영 API와 대시보드 | 예정 |

하위 레포는 `repos/` 아래에 내려받는다. 각각 독립된 git 레포이고 이 레포에는 포함되지 않는다. 레포끼리는 서로 참조하지 않고 `contracts`의 버전만 참조한다.

## 시작하기

필요한 도구는 git, Python 3.12 이상, uv, ruff, lefthook, actionlint다.

```bash
python3 scripts/harness.py bootstrap   # 하위 레포 내려받기, 하네스 배포, git hook 설치
uv run pytest                          # 하네스 스크립트 테스트
python3 scripts/harness.py check       # 배포 일치, 문서 크기, 예외 만료, 추적 색인
```

파이프라인을 직접 돌려 보려면 `repos/infra`에서 클러스터를 띄운 뒤 끝에서 끝 검증을 실행한다.

```bash
(cd repos/infra && ./scripts/up.sh)    # 로컬 클러스터와 전체 구성 요소(약 20분)
set -a; . repos/infra/.env.local; set +a
uv run pytest -m "e2e and not recovery and not backpressure" --no-cov e2e   # 끝에서 끝 검증(JDK 17이나 21이 필요하다)
uv run pytest -m "e2e and recovery" --no-cov e2e       # 복구 검증(약 12분)
uv run pytest -m "e2e and backpressure" --no-cov e2e   # 역압 검증
```

## 작업 방식

요구사항마다 ID(`INGEST-R3`)가 있고, 변경은 spec → 실패하는 테스트 → 구현 순서로 한다. 모든 요구사항에는 그 ID를 적은 테스트가 하나 이상 있어야 하고, 없으면 검사가 실패한다. 규칙의 원본은 이 레포에 있고 `harness.py sync`가 각 레포에 배포한다.

## 문서

| 문서 | 내용 |
| --- | --- |
| [`docs/STATUS.md`](docs/STATUS.md) | 지금 단계와 다음 할 일 |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | 전체 아키텍처 그림: 데이터 흐름과 운영 기반 |
| [`docs/COMPONENTS.md`](docs/COMPONENTS.md) | 구성 요소별 역할과 공식 문서 주소 |
| [`CONSTRAINTS.md`](CONSTRAINTS.md) | 품질 기준: 끌 수 없는 바닥층과 조절하는 절차층 |
| [`docs/capabilities/`](docs/capabilities/) | 기능 영역별 현재 동작과 요구사항 |
| [`docs/trace/`](docs/trace/) | 요구사항 → 테스트·구현 파일(생성물) |
| [`docs/ROADMAP.md`](docs/ROADMAP.md) | 목표, 단계, 다룰 문제, 규모 증명 계획 |
| [`docs/changes/`](docs/changes/) | 진행 중인 변경의 spec, design(작업 목록은 각 레포에 둔다) |
| [`docs/adr/`](docs/adr/) | 아키텍처 결정과 이유 |
