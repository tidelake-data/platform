# 진행 상태

마지막 갱신: 2026-12-26. 이 파일은 덮어쓴다(50줄 이내). 결정의 이유는 `docs/adr/`에 둔다.
목표와 단계별 완료 기준, 다룰 문제는 `docs/ROADMAP.md`에 있다.

## 지금 단계

**6단계의 첫째 변경(013: 주문·회원 테이블과 CDC의 bronze)이 끝났다.** 원천 테이블 셋(`products`, `customers`, `orders`)의 삽입·수정·삭제가 PostgreSQL → Debezium → Kafka → Flink 잡 `cdc-tables` → Iceberg `bronze.cdc_<테이블>`(이력)과 `silver.<테이블>`(현재 값)로 간다. 2026-12-26에 새로 만든 클러스터에서 `infra`의 클러스터 테스트 105건과 메인 `e2e/` 14건이 통과했다. 테이블마다 변경 10,000건 뒤 silver 셋이 원천과 행 단위로 일치했고(64.5~67.0초), bronze는 토픽과 건수·위치가 같았으며 bronze만으로 원천 테이블을 다시 만들 수 있었다. 로컬 클러스터는 꺼 두었다. 다음은 6단계의 둘째 변경(이벤트에 상품 정보 붙이기)이다.

| 단계 | 내용 | 상태 |
| --- | --- | --- |
| 1 | 메인 레포와 하네스, `contracts` 첫 이벤트 스키마 | 완료 |
| 2 | `infra`: 로컬 kind에 Kafka, 스키마 레지스트리, SeaweedFS. Argo CD로 반영, TLS·인증 | 완료 |
| 3 | 이벤트 한 줄 관통: `loadgen` → Kafka → Flink → Iceberg bronze | 완료(10만 건 일치, 첫 처리량 초당 15,696건) |
| 4 | 이벤트 완성: silver(변경 004) → gold·ClickHouse(005) → 견고성(006) → 역압·관측성(008) | 완료 |
| 5 | CDC 한 줄 관통(변경 012) | 완료(1만 건 일치) |
| 6 | CDC 완성과 스트림 결합 | 진행 중(셋 중 첫째 변경 013 완료) |
| 7 | `batch`: 백필, 병합, 컴팩션, Airflow | 대기 |
| 8 | 클라우드 부하 테스트 | 건너뜀(2026-12-26, 클라우드 계정과 예산 없음. `docs/ROADMAP.md`의 "규모 증명") |
| 9 | `backend`, `frontend` | 대기 |

## 레포 상태

| 레포 | 내용 | CI | `main` 보호 |
| --- | --- | --- | --- |
| `platform`(메인) | 하네스, 문서 | 있음 | 있음 |
| `contracts` | 행동 이벤트, 격리 레코드, gold 테이블 셋, 원천 테이블 셋의 정의와 변경 레코드의 계약 0.5.0 | 있음 | 있음 |
| `infra` | 로컬 플랫폼, 카탈로그, Flink 오퍼레이터, 격리 토픽, ClickHouse, 이미지 저장소, 잡 셋 배포, 지표 수집기와 조회 화면, 원천 DB와 Debezium 커넥터(INFRA-R1~R28, OBS-R1~R8, CDC) | 있음(`checks`, 야간 `cluster`) | 있음 |
| `loadgen` | 행동 이벤트 생성기, 결함 주입, 쏠림과 늦은 이벤트, gold 기대 값, 원천 DB 테이블 셋의 변경 생성 | 있음 | 있음 |
| `streaming` | Flink 잡 `bronze-behavior`, `silver-behavior`, `gold-behavior`, `cdc-tables` | 있음(`checks`, self-hosted 러너의 `image`) | 있음 |
| `batch`, `backend`, `frontend` | 비어 있음 | 없음 | 없음 |

이미지 빌드 러너는 이 Mac의 `~/actions-runner-tidelake`에 있고 `streaming` 레포에만 등록돼 있다(ADR-0010). 자동으로 뜨지 않는다. `./run.sh`로 켠다. 꺼져 있거나 클러스터가 내려가 있으면 `streaming`의 `image` 워크플로가 실패하고, 그 커밋의 이미지는 `infra`의 `up.sh`가 필요할 때 채운다. 클러스터를 새로 만들면 로컬 CA와 계정의 비밀값이 바뀌고 접속 정보는 `repos/infra/.env.local`에 다시 쓰인다.
새 레포는 첫 커밋의 CI가 통과한 직후에 `main` 보호(필수 검사 `checks`, PR 필수, 관리자 포함, 강제 push 금지)를 건다.

## 아직 하지 않은 것

- 규칙 로딩 확인: 메인 레포 쪽에서 시작한 세션이 `repos/contracts`의 `.py`를 열면 그 레포의 `CLAUDE.md`와 `.claude/rules/`의 `python.md`, `code-structure.md`가 한 번씩 실리고 메인 `.claude/rules/`는 실리지 않았다(2026-12-26). `repos/contracts`에서 시작한 세션은 아직 확인하지 않았다.
- 계약의 패키지 배포, 버전 올리기 PR 자동 생성: 지금은 각 레포가 `contracts.lock`의 커밋에서 빌드 때 생성한다.
- 변경분 커버리지는 레포의 CI를 만들 때, 변이 테스트는 3단계 야간 워크플로에 넣는다.
- `post-edit-format` hook은 Python만 다룬다. Java와 TypeScript는 해당 레포를 만들 때 추가한다.
- backend의 서비스 목록은 9단계 spec에서 정한다(ADR-0005). 야간 워크플로는 하네스 점검만 있다. `e2e/`는 손으로 실행한다(평소는 `-m "e2e and not recovery and not backpressure"`, 복구 검증은 `-m "e2e and recovery"`, 역압 검증은 `-m "e2e and backpressure"`. gold 검증은 JDK 17이나 21이 필요하다. 이 Mac의 기본 JDK 24에서는 Spark가 뜨지 않는다). 야간에 넣는 것은 3단계 마무리에서 정한다. `infra`의 실제 클러스터 검사는 야간과 수동 실행이다. 야간의 GitHub 러너(4 vCPU, 16GB)에는 잡 셋이 들어가지 않아 잡 셋을 빼고 돌린다(2026-12-23에 72건 통과). 잡 셋의 검사(INFRA-R16, R23)는 이 Mac에서 손으로 돌린다(2026-12-21에 전체 50건 통과).

## 다음 할 일

1. 6단계의 둘째 변경(이벤트에 상품 정보를 붙이는 스트림 결합, 주문을 쓰는 gold 지표)의 spec을 쓴다. 셋째는 해독 실패의 격리와 커넥터 중단·WAL 누적의 감시다. 변경 013에서 남은 것: `cdc-tables` 잡이 뜬 직후의 첫 e2e는 일치까지 298초로 기준(300초)에 가깝다(두 번째부터 64.5~67.0초). 상태 파일을 처음 오브젝트 스토리지에 쓰는 체크포인트 하나가 282초 걸렸고 원인은 확인하지 못했다. `infra`의 클러스터 테스트도 기동 직후에는 응답 시간 초과로 1~2건이 실패할 수 있다(세 번째 실행에서 전부 통과). `harbor-core`(CPU 상한 0.1코어, 상태 확인 제한 1초)는 Mac의 부하 평균이 13일 때 80분에 10번 재시작했고, 그 사이 `up.sh`의 이미지 올리기가 502로 한 번 실패했다.
2. 3단계가 끝났으므로 하네스가 작업 속도를 막는지 점검하고 조정한다(ADR-0003, `docs/ROADMAP.md`). 현재 동작 문서 셋(INFRA, INGEST, GOLD)이 상한 8000바이트에 닿아 있다. 상한은 올리지 않고, 6단계 둘째 변경의 요구사항은 새 영역 문서에 둔다(이름은 spec에서 정한다).
3. 확인하지 못한 것: Argo CD가 `ServiceMonitor`의 `metricRelabelings`만 바뀐 커밋을 차이 없음으로 판정했다(2026-12-23, 변경 008의 design). 선언이 바뀌는 도중에 오브젝트 스토리지가 내려가 생기는 잡의 교착은 런북(`docs/runbooks/streaming-job-not-running.md`)의 절차를 실제로 써 보지 못했다.

로컬 클러스터는 `infra`의 `main`을 따라간다(INFRA-R24). 메모리 상한 합 22.0GiB와 CPU 상한 합 12.0코어가 한도(INFRA-R8)에 꼭 맞아, 컨테이너를 더하려면 다른 것을 낮춰야 한다. TaskManager가 0.5코어가 된 뒤 처리량은 10만 건에 초당 6,056건이다.
