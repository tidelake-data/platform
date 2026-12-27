# 진행 상태

마지막 갱신: 2026-12-27. 이 파일은 덮어쓴다(50줄 이내). 결정의 이유는 `docs/adr/`에 둔다.
목표와 단계별 완료 기준, 다룰 문제는 `docs/ROADMAP.md`에 있다.

## 지금 단계

**6단계의 첫째 변경(013: 주문·회원 테이블과 CDC의 bronze)이 끝났고, 2026-12-27에 남은 문제를 조사해 `infra`에 수정을 넣었다(PR #30~#32).** 원천 테이블 셋(`products`, `customers`, `orders`)의 삽입·수정·삭제가 PostgreSQL → Debezium → Kafka → Flink 잡 `cdc-tables` → Iceberg `bronze.cdc_<테이블>`(이력)과 `silver.<테이블>`(현재 값)로 간다. 2026-12-27에 `infra`의 클러스터 테스트 105건(첫 실행에 전부)과 CDC e2e 7건이 통과했다. 넣은 수정: Harbor core의 생존 검사 완화(5초, 6회)와 CPU 상한 250m, 이미지 올리기 재시도, `up.sh`의 준비 판정을 1분 연속으로, S3 게이트웨이 512Mi, `cdc-tables` JobManager 1Gi(`silver-behavior` TaskManager 1152Mi에서 덜었다). 8단계(클라우드)는 건너뛴다. 다음은 6단계의 둘째 변경(이벤트에 상품 정보 붙이기)이다.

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

1. 6단계의 둘째 변경(이벤트에 상품 정보를 붙이는 스트림 결합, 주문을 쓰는 gold 지표)의 spec을 쓴다. 셋째는 해독 실패의 격리와 커넥터 중단·WAL 누적의 감시다. 노드 컨테이너를 껐다 켜면 JobManager가 카탈로그보다 먼저 떠 잡이 실패로 끝나고 사라졌다(2026-12-26에 이벤트 잡 셋). 런북 3번으로 복구했고, 잡이 카탈로그·오브젝트 스토리지·Kafka·스키마 레지스트리의 포트가 열린 뒤에 뜨게 고쳤다(`infra` PR #33). 변경 수집기(`cdc-connect`)가 다 뜨기 전에 생존 확인에 걸려 죽던 것도 고쳤다(PR #34). 2026-12-27에 노드 재기동 테스트(`-m restart`)가 12분 23초에 통과했고 잡 넷이 스스로 돌아왔다. `infra`의 `environments/local/*-behavior.values.yaml`에 남은 `redeploy`는 다음 정리 때 지운다.
2. 3단계가 끝났으므로 하네스가 작업 속도를 막는지 점검하고 조정한다(ADR-0003, `docs/ROADMAP.md`). 현재 동작 문서 셋(INFRA, INGEST, GOLD)이 상한 8000바이트에 닿아 있다. 상한은 올리지 않고, 6단계 둘째 변경의 요구사항은 새 영역 문서에 둔다(이름은 spec에서 정한다).
3. 남은 문제(2026-12-27 측정). ① `cdc-tables`의 TaskManager가 CPU 상한 0.4코어에 닿아 잡이 뜬 직후의 e2e가 173~304초 걸린다(두 번째부터 65초 안팎). 상한을 올리려면 CPU 합계 한도 안에서 덜어낼 곳을 정해야 한다. ② 오브젝트 스토리지의 볼륨 서버(384Mi)가 잡 둘이 잡 파일(약 200MB)을 함께 올릴 때 메모리 부족으로 한 번 죽었다. 잡 넷이 함께 다시 뜰 때는 S3 게이트웨이(512Mi)도 한 번 죽었다. 잡은 재시도로 올라왔다. ③ Argo CD가 values만 바뀐 커밋을 차이 없음으로 판정한 것(2026-12-23)은 v3.6.6의 다중 소스 Application에서 values 레포의 리비전을 두 번 해석하는 경합과 diff 캐시로 추정한다. 재현하지 못했다. ④ Mac의 부하는 클러스터 밖(`kernel_task`, `fseventsd`, Spotlight)에서도 온다. Docker에 준 CPU는 8개다. ⑤ `repos/contracts`에서 시작한 세션의 규칙 로딩은 확인하지 못했다.

로컬 클러스터는 `infra`의 `main`을 따라간다(INFRA-R24). 메모리 상한 합 22.0GiB와 CPU 상한 합 12.0코어가 한도(INFRA-R8)에 꼭 맞아, 컨테이너를 더하려면 다른 것을 낮춰야 한다. TaskManager가 0.5코어가 된 뒤 처리량은 10만 건에 초당 6,056건이다.
