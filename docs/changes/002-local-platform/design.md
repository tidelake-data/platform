---
spec: 002
status: 초안
---

# 002 설계

## 구성

```
호스트(Mac, CI 러너)
 │  localhost:9094  Kafka        localhost:8081  스키마 레지스트리        localhost:8333  S3 API
 ▼
kind 클러스터 "tidelake" (노드 1개)
 ├─ 네임스페이스 kafka
 │   ├─ Strimzi 오퍼레이터
 │   ├─ Kafka 브로커 1대 (KRaft, 컨트롤러 겸용)
 │   ├─ 토픽 오퍼레이터  ← KafkaTopic 선언을 읽어 토픽 생성
 │   └─ 스키마 레지스트리 (Kafka 내부 토픽 _schemas에 저장)
 └─ 네임스페이스 storage
     └─ SeaweedFS (master, volume, filer + S3 게이트웨이)
```

- 호스트 접근은 kind의 포트 매핑과 NodePort로 한다. Ingress 컨트롤러는 두지 않는다(외부 공개 대상이 아직 없다).
- Kafka는 리스너를 둘 둔다. 클러스터 안에서 쓰는 내부 리스너와 호스트에서 쓰는 외부 리스너(광고 주소 `localhost:9094`)다.
- 데이터는 클러스터 안의 볼륨에 두고 `down.sh`에서 클러스터와 함께 지운다. 로컬 데이터는 언제든 다시 만들 수 있어야 한다.

## 레포 구조 (`infra`)

`harness/rules/infra.md`의 구조를 따르되 이번 범위에 필요한 것만 만든다.

```
infra/
├── kind/cluster.yaml                 # 노드와 포트 매핑
├── platform/
│   ├── strimzi/                      # 오퍼레이터 차트 버전과 기본 values
│   ├── kafka/                        # Kafka, KafkaNodePool, KafkaTopic 선언
│   └── seaweedfs/                    # 공식 차트 버전과 기본 values
├── charts/schema-registry/           # 직접 만든 작은 차트(유지되는 공식 단독 차트가 없다)
├── environments/local/               # 구성 요소별 values(자원 상한, 복제 수, 포트), images.yaml
├── scripts/up.sh, down.sh, wait.sh   # 띄우기, 지우기, 준비 대기
├── contracts.lock                    # 고정한 contracts 버전과 커밋
├── tests/
│   ├── static/                       # 렌더링 결과 검사(R4, R8, R9)
│   └── cluster/                      # 실제 클러스터 검사(R1~R3, R5~R7)
└── pyproject.toml                    # 테스트 실행용(pytest, uv)
```

- 테스트는 Python(pytest)으로 쓴다. 매니페스트를 `helm template`으로 렌더링해 YAML로 읽어 검사하고, 클러스터 테스트는 Kafka·HTTP·S3 클라이언트로 호스트에서 접근한다.
- 스크립트는 셸로 쓰고 shellcheck를 통과시킨다. 판정 로직은 스크립트에 넣지 않고 테스트에 둔다.

## 띄우는 순서 (`up.sh`)

1. kind 클러스터가 없으면 만든다.
2. Strimzi 오퍼레이터를 설치하고 준비를 기다린다.
3. Kafka와 노드 풀을 적용하고 `Ready`를 기다린다.
4. KafkaTopic을 적용한다.
5. 스키마 레지스트리와 SeaweedFS를 설치하고 준비를 기다린다.
6. 스키마 레지스트리의 전역 호환성을 `FULL`로 설정한다(설정값으로 주입).

모든 단계는 `helm upgrade --install`과 `kubectl apply`로 해서 다시 실행해도 같다(R3).
대기는 구성 요소마다 제한 시간을 두고, 넘으면 준비되지 않은 리소스의 상태를 출력하고 실패한다(R2).

## 자원 예산 (R8)

장비 메모리 16GB, Docker 할당 약 12.5GB다. 3~4단계에 Flink, ClickHouse, PostgreSQL이 더해지므로 2단계는 5GiB 안에 둔다.

| 구성 요소 | 메모리 상한 |
| --- | --- |
| Strimzi 오퍼레이터 | 512Mi |
| Kafka 브로커(컨트롤러 겸용) | 2Gi |
| 토픽 오퍼레이터 | 384Mi |
| 스키마 레지스트리 | 512Mi |
| SeaweedFS(master, volume, filer·S3) | 합계 1280Mi |
| 합계 | 약 4.7Gi |

수치는 시작값이다. 실제로 띄워 보고 OOM이 나거나 남으면 `environments/local/`에서 조정한다.

## 계약과의 연결 (R4, R6)

- `contracts.lock`에 `contracts`의 버전과 커밋을 적는다. 정적 테스트는 그 커밋의 `topics.toml`을 읽어 KafkaTopic 선언과 이름 집합을 비교한다. 로컬에서는 옆 폴더(`../contracts`)를, CI에서는 그 커밋을 내려받아 쓴다.
- 파티션 수와 보존 기간은 계약이 아니라 `infra`가 정한다. 로컬 기본값은 파티션 6개, 보존 1일이다. 파티션을 여러 개 두는 것은 키 쏠림과 순서 보장을 로컬에서도 볼 수 있게 하기 위해서다.
- 스키마 레지스트리의 주제 이름은 `<토픽>-value` 규칙을 쓴다.

## 검토한 대안

| 대안 | 장점 | 단점 | 선택 |
| --- | --- | --- | --- |
| docker compose로 구성 | 가장 단순하고 가볍다 | 운영(쿠버네티스)과 방식이 달라 매니페스트를 두 벌 관리한다 | 아니오 |
| 로컬도 Argo CD로 적용 | 운영과 적용 방식이 같다 | 2단계에 구성 요소와 메모리가 더 든다 | 스테이징을 만들 때 |
| 클러스터 테스트를 셸로 작성 | 의존성이 없다 | 판정과 오류 보고가 약하고 요구사항 ID 추적이 어렵다 | 아니오 |
| Kafka 브로커 3대 | 복제와 장애 복구를 볼 수 있다 | 메모리 예산을 넘는다 | 4단계에서 |

## 장애 시 동작

- 구성 요소가 준비되지 않음: `up.sh`가 제한 시간 뒤 실패하고 해당 리소스의 상태와 최근 이벤트를 출력한다.
- 클러스터가 이미 있고 일부만 떠 있음: `up.sh`를 다시 실행하면 빠진 것만 반영한다.
- 상태가 꼬였을 때: `down.sh`로 전부 지우고 다시 띄운다. 로컬 데이터를 보존하는 경로는 두지 않는다.
- 포트 충돌(9094, 8081, 8333이 이미 쓰임): 클러스터 생성 단계에서 실패하고 어느 포트인지 출력한다.

## 하네스에 추가되는 것

- `harness/config.toml`에 `infra` 레포(스택 `infra`, `python`)와 레포 고유 CI 워크플로를 추가한다.
- PR 검사: lint(ruff, shellcheck, actionlint), `helm lint`, 렌더링 후 kubeconform, 정적 테스트.
- 야간·수동 워크플로: kind를 띄워 클러스터 테스트를 돌린다.
- `post-edit-format` hook은 이번에 바꾸지 않는다(YAML과 셸의 포맷은 커밋 전 검사와 CI가 본다).
