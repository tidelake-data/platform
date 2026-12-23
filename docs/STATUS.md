# 진행 상태

마지막 갱신: 2026-12-23. 이 파일은 덮어쓴다(50줄 이내). 결정의 이유는 `docs/adr/`에 둔다.
목표와 단계별 완료 기준, 다룰 문제는 `docs/ROADMAP.md`에 있다.

## 지금 단계

**4단계(이벤트 완성)의 견고성까지 끝났다.** 잡 셋(bronze, silver, gold)이 로컬 클러스터에 떠 있고 메인 `e2e/` 7건(2026-12-21)과 복구 검증 3건(2026-12-23, Pod를 지워도 결과가 같다)이 통과했다. 남은 것은 역압과 관측성(변경 008)이다.

| 단계 | 내용 | 상태 |
| --- | --- | --- |
| 1 | 메인 레포와 하네스, `contracts` 첫 이벤트 스키마 | 완료 |
| 2 | `infra`: 로컬 kind에 Kafka, 스키마 레지스트리, SeaweedFS. Argo CD로 반영, TLS·인증 | 완료 |
| 3 | 이벤트 한 줄 관통: `loadgen` → Kafka → Flink → Iceberg bronze | 완료(10만 건 일치, 첫 처리량 초당 15,696건) |
| 4 | 이벤트 완성: silver(변경 004) → gold·ClickHouse(005) → 견고성(006) | 004, 005, 006 완료(끝에서 끝 검증과 복구 검증 포함). 역압·관측성(008) 대기 |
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
| `infra` | 로컬 플랫폼, 카탈로그, Flink 오퍼레이터, 격리 토픽, ClickHouse, 이미지 저장소, 잡 셋 배포(INFRA-R1~R23) | 있음(`checks`, 야간 `cluster`) | 있음 |
| `loadgen` | 행동 이벤트 생성기, 결함 주입, 쏠림과 늦은 이벤트, gold 기대 값 | 있음 | 있음 |
| `streaming` | Flink 잡 `bronze-behavior`, `silver-behavior`, `gold-behavior` | 있음(`checks`, self-hosted 러너의 `image`) | 있음 |
| `batch`, `backend`, `frontend` | 비어 있음 | 없음 | 없음 |

이미지 빌드 러너는 이 Mac의 `~/actions-runner-tidelake`에 있고 `streaming` 레포에만 등록돼 있다(ADR-0010). 자동으로 뜨지 않는다. `./run.sh`로 켠다. 꺼져 있거나 클러스터가 내려가 있으면 `streaming`의 `image` 워크플로가 실패하고, 그 커밋의 이미지는 `infra`의 `up.sh`가 필요할 때 채운다. 클러스터를 새로 만들면 로컬 CA와 계정의 비밀값이 바뀌고 접속 정보는 `repos/infra/.env.local`에 다시 쓰인다.

새 레포는 첫 커밋의 CI가 통과한 직후에 `main` 보호(필수 검사 `checks`, PR 필수, 관리자 포함, 강제 push 금지)를 건다.

## 아직 하지 않은 것

- 규칙 로딩 확인: 다음 세션을 `repos/contracts`에서 시작해 `.py` 파일을 열었을 때 어떤 규칙이 실리는지 확인한다(메인 `.claude/rules/`가 함께 실리는지, 같은 규칙이 두 번 실리는지).
- 계약의 패키지 배포, 버전 올리기 PR 자동 생성: 지금은 각 레포가 `contracts.lock`의 커밋에서 빌드 때 생성한다.
- 변경분 커버리지는 레포의 CI를 만들 때, 변이 테스트는 3단계 야간 워크플로에 넣는다.
- `post-edit-format` hook은 Python만 다룬다. Java와 TypeScript는 해당 레포를 만들 때 추가한다.
- backend의 서비스 목록은 9단계 spec에서 정한다(ADR-0005). 야간 워크플로는 하네스 점검만 있다. `e2e/`는 손으로 실행한다(평소는 `-m "e2e and not recovery"`, 복구 검증은 `-m "e2e and recovery"`. gold 검증은 JDK 17이나 21이 필요하다. 이 Mac의 기본 JDK 24에서는 Spark가 뜨지 않는다). 야간에 넣는 것은 3단계 마무리에서 정한다. `infra`의 실제 클러스터 검사는 야간과 수동 실행이다. 야간의 GitHub 러너(4 vCPU, 16GB)에는 잡 셋이 들어가지 않아 잡 셋을 빼고 돌린다(2026-12-23에 72건 통과). 잡 셋의 검사(INFRA-R16, R23)는 이 Mac에서 손으로 돌린다(2026-12-21에 전체 50건 통과).

## 다음 할 일

1. 로컬 클러스터를 `down.sh`와 `up.sh`로 다시 만든다(사용자 승인 뒤). 지금 떠 있는 클러스터는 SeaweedFS의 Pod가 다시 만들어지며 버킷이 비워져 카탈로그와 어긋나 있다(변경 011의 원인). 다시 만든 뒤 `uv run pytest -m restart`(INFRA-R26)와 SeaweedFS Pod를 다시 만들어도 객체가 남는지(INFRA-R27)를 확인하고 010, 011의 spec을 보관한다. 2026-12-23의 재시작 시험 두 번은 실패했다(첫 번째는 생존 확인, 두 번째는 비워진 버킷 탓이고 CPU 포화는 없었다).
2. 변경 008(역압, 관측성)의 spec을 쓴다. 지표 수집기를 올려야 해서 메모리 예산(INFRA-R8)을 다시 정한다. 잡 제출이 실패하면 JobManager가 잡 없이 떠 있고 Flink 오퍼레이터가 기다리기만 하는 문제(2026-12-23에 S3 관문이 내려간 동안 발생)도 여기서 다룬다.
3. 3단계가 끝났으므로 하네스가 작업 속도를 막는지 점검하고 조정한다(ADR-0003, `docs/ROADMAP.md`).
