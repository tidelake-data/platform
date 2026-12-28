# 진행 상태

마지막 갱신: 2026-12-28. 이 파일은 덮어쓴다(50줄 이내). 결정의 이유는 `docs/adr/`에 둔다. 목표와 단계별 완료 기준, 다룰 문제는 `docs/ROADMAP.md`에 있다.

## 지금 단계

**6단계(변경 014 상품 정보 결합, 015 CDC 견고성)와 7단계(016 batch)가 끝났다. 남은 것은 9단계(`backend`, `frontend`)다.** 2026-12-28에 새로 만든 로컬 클러스터에서 초기 스냅숏 검증 1건(10분 24초), CDC·과부하 검증 20건, batch 검증 5건, `infra`의 CDC·batch 계정 클러스터 테스트 38건이 통과했다. 그 앞의 전체 e2e(batch 제외)는 31건 중 23건이 통과했고, 실패 8건 중 7건은 이전 클러스터에 남은 행 때문이었고 1건은 검증 코드가 다른 테스트의 컨슈머 그룹을 합산한 것이어서 고쳤다. 8건 모두 새 클러스터에서 통과했다. 추적 색인 `ENRICH`가 상한(12000바이트)을 넘어 `ENRICH-R10~R17`을 새 영역 `ENRICHOPS-R1~R8`로 옮겼다.

| 단계 | 내용 | 상태 |
| --- | --- | --- |
| 1 | 메인 레포와 하네스, `contracts` 첫 이벤트 스키마 | 완료 |
| 2 | `infra`: 로컬 kind에 Kafka, 스키마 레지스트리, SeaweedFS. Argo CD로 반영, TLS·인증 | 완료 |
| 3 | 이벤트 한 줄 관통: `loadgen` → Kafka → Flink → Iceberg bronze | 완료 |
| 4 | 이벤트 완성: silver → gold·ClickHouse → 견고성 → 역압·관측성 | 완료 |
| 5 | CDC 한 줄 관통(변경 012) | 완료 |
| 6 | CDC 완성과 스트림 결합(013, 014, 015) | 완료 |
| 7 | `batch`: 재처리, 병합, 컴팩션, Airflow(016) | 완료 |
| 8 | 클라우드 부하 테스트 | 건너뜀(2026-12-26, 클라우드 계정과 예산 없음) |
| 9 | `backend`, `frontend` | 대기 |

## 레포 상태

| 레포 | 내용 | CI | `main` 보호 |
| --- | --- | --- | --- |
| `platform`(메인) | 하네스, 문서, e2e | 있음 | 있음 |
| `contracts` | 행동 이벤트, 격리 레코드, gold·원천 테이블, 변경 레코드의 계약 0.7.1 | 있음 | 있음 |
| `infra` | 로컬 플랫폼, 카탈로그, 잡 넷 배포, 관측, 원천 DB와 커넥터, CDC 격리·경보, batch 계정 | 있음(`checks`, 야간 `cluster`) | 있음 |
| `loadgen` | 행동 이벤트와 원천 DB 변경 생성, 결함 주입, 기대 값 | 있음 | 있음 |
| `streaming` | Flink 잡 `bronze-behavior`, `silver-behavior`, `gold-behavior`, `cdc-tables` | 있음(`checks`, self-hosted 러너의 `image`) | 있음 |
| `batch` | Spark 잡(재처리, 병합, 컴팩션, 만료)과 Airflow DAG | 있음 | 있음 |
| `backend`, `frontend` | 비어 있음 | 없음 | 없음 |

이미지 빌드 러너(`~/actions-runner-tidelake`, ADR-0010)는 자동으로 뜨지 않는다. 2026-12-28 현재 꺼져 있어 `streaming`의 `image` 워크플로가 대기 중이다. 그 커밋의 이미지는 `infra`의 `scripts/images.sh`와 `up.sh`가 채운다. 클러스터를 새로 만들면 로컬 CA와 비밀값이 바뀌고 접속 정보는 `repos/infra/.env.local`에 다시 쓰인다. 로컬 클러스터는 `infra`의 `main`을 따라간다(INFRA-R24). 메모리 상한 합의 한도는 22.5GiB, CPU 상한 합의 한도는 12코어다(INFRA-R8).

## 2026-12-28에 잰 값

- 과부하 10만 5천 건: 보내는 데 3.6초, bronze의 밀린 건수는 21.7초 뒤 0, silver 27.8초, gold는 그 뒤 27.1초. batch: 테이블 여섯의 컴팩션이 각 8.4~11.1초(`gold.session_funnel`은 데이터 파일 14개와 삭제 파일 15개가 1개로), 쓰는 도중의 유지보수 DAG는 304초.
- 메모리: 전체 e2e 3시간 동안 메모리 부족으로 죽은 컨테이너는 없다. 상한 대비 최대 사용률은 polaris 99%(640Mi), grafana 93%, `cdc-connect` 93%(640Mi)다. 사용량 합은 약 18.0GiB였다.

## 아직 하지 않은 것

- 변경 수집의 exactly-once source: 커넥터가 위치를 저장하기 전에 죽으면 스냅숏을 다시 떠 그 사이의 삭제가 silver에 남는다(실측 170건). 저장 주기를 10초로 줄여 구간만 좁혔다(`docs/ROADMAP.md`).
- 연산자 uid: 바꾸면 last-state 배포가 실패한다. 멈춘 뒤 `redeploy`로 올린다(런북 `streaming-job-not-running.md` 4번).
- `infra`의 클러스터 테스트가 `streaming-test-*` 컨슈머 그룹을 남긴다. e2e는 bronze 그룹만 보게 고쳤고, 그룹 삭제는 하지 않았다.
- polaris의 메모리 여유가 1%다. 합계 한도(22.5GiB) 안에서 덜어낼 곳을 정해 올린다.
- 계약의 패키지 배포와 버전 올리기 PR 자동 생성, 변이 테스트, Java·TypeScript의 `post-edit-format`. `e2e/`는 손으로 실행한다(평소 `-m "e2e and not batch"`, 초기 스냅숏은 새 클러스터에서 `-m snapshot`). JDK 21이 필요하다.

## 다음 할 일

9단계 spec을 쓴다. backend의 서비스 목록은 그 spec에서 정한다(ADR-0005). 위 "아직 하지 않은 것"의 앞 넷을 9단계 전에 할지 먼저 정한다.
