---
spec: 002
status: 완료
---

# 002 설계

## 구성

```
호스트(Mac, CI 러너) ── 모두 TLS + 인증
 │  localhost:9094 Kafka(SCRAM)   localhost:8081 스키마 레지스트리(Basic)   localhost:8333 S3(접근 키)
 ▼
kind 클러스터 "tidelake" (노드 1개)
 ├─ argocd        Argo CD(서버, 저장소 서버, 컨트롤러, redis)  ← git의 선언을 읽어 아래 전부를 반영
 ├─ cert-manager  로컬 CA와 인증서 발급
 ├─ kafka         Strimzi 오퍼레이터, Kafka 브로커 1대(KRaft), 토픽·사용자 오퍼레이터, 스키마 레지스트리
 └─ storage       SeaweedFS(master, volume, filer + S3 게이트웨이)
```

- 호스트 접근은 kind의 포트 매핑과 NodePort로 한다. Ingress 컨트롤러는 두지 않는다.
- 데이터는 클러스터 안의 볼륨에 두고 `down.sh`에서 클러스터와 함께 지운다.

## 반영 방식 (R10)

`up.sh`가 직접 하는 일은 넷뿐이다.

1. kind 클러스터 생성
2. Argo CD 설치(버전 고정한 차트)
3. 루트 Application 적용
4. 로컬 Secret 생성(아래 "비밀값"). 네임스페이스를 Argo CD가 만들므로 그 뒤에 만든다

나머지는 Argo CD가 `argocd/local/`의 Application 정의를 읽어 반영한다(루트 Application은 `argocd/root/`). 순서는 sync wave로 정한다.

| 순서 | 대상 |
| --- | --- |
| 1 | cert-manager |
| 2 | 로컬 CA와 발급자(Issuer), 인증서 |
| 3 | Strimzi 오퍼레이터 |
| 4 | Kafka, 노드 풀, 토픽, 사용자 |
| 5 | 스키마 레지스트리, SeaweedFS |

- 자동 동기화와 자기 복구(self-heal), 정리(prune)를 켠다. 손으로 고친 리소스는 되돌아간다.
- `up.sh`는 루트 Application이 `Synced`와 `Healthy`가 될 때까지 기다리고, 제한 시간을 넘으면 준비되지 않은 Application과 리소스 상태를 출력하고 실패한다(R2).
- **Argo CD가 읽는 git 위치**: GitHub의 `infra` 레포다. 어느 리비전을 볼지는 `up.sh`가 정한다. 기본은 현재 체크아웃한 커밋이고, 그 커밋이 push되어 있지 않으면 안내와 함께 실패한다. CI에서는 PR의 커밋을 가리킨다.
  - 따라서 로컬에서 선언을 바꿔 보려면 브랜치에 커밋하고 push해야 한다. "운영 변경은 git을 거친다"를 로컬에서도 같게 하려는 것이다.

## 암호화와 인증 (R11, R12, R13)

| 접속점 | 암호화 | 인증 | 권한 |
| --- | --- | --- | --- |
| Kafka(내부·외부 리스너 모두) | TLS. 인증서는 Strimzi의 클러스터 CA가 발급 | SCRAM-SHA-512 | 사용자별 ACL(`KafkaUser`) |
| 스키마 레지스트리 | HTTPS. 인증서는 cert-manager의 로컬 CA가 발급 | HTTP Basic | 없음. 커뮤니티 판은 인증만 가리고 역할별 권한은 상용 플러그인이 필요하다. 계정은 `admin` 하나 |
| S3 API | HTTPS. 인증서는 로컬 CA가 발급 | 접근 키와 비밀 키 | 신원별 허용 동작 |
| 스키마 레지스트리 → Kafka | TLS | SCRAM(전용 사용자) | 자기 내부 토픽만 |

Kafka 사용자(선언으로 관리):

| 사용자 | 허용 |
| --- | --- |
| `loadgen` | `commerce.behavior.v1`에 쓰기 |
| `streaming` | `commerce.behavior.v1` 읽기, 컨슈머 그룹 `streaming-*` |
| `schema-registry` | 내부 토픽 `_schemas` 읽기·쓰기 |

- 클라이언트 인증서 방식(mTLS)이 아니라 SCRAM을 고른 것은 사용자 추가와 교체가 선언 하나로 끝나고, Python·Java 클라이언트 모두 설정이 단순하기 때문이다.
- 스키마 레지스트리의 Basic 인증과 SeaweedFS S3의 HTTPS 설정은 구현할 때 고정한 버전의 공식 문서로 확인한다. 제품이 지원하지 않는 것이 드러나면 구현을 멈추고 이 설계를 먼저 고친다.

## 비밀값 (R14)

- git에는 값이 없다. 선언은 Secret의 이름과 키만 참조한다.
- Kafka 사용자 비밀번호는 Strimzi가 클러스터 안에서 만든다.
- 스키마 레지스트리 계정과 S3 접근 키는 `scripts/secrets.sh`가 임의 값으로 Secret을 만든다. 이미 있으면 건드리지 않는다(R3).
- 호스트의 테스트와 도구가 쓸 접속 정보(주소, CA 인증서 경로, 계정)는 `up.sh`가 `.env.local`과 `.local/ca/`에 내려 쓴다. 둘 다 `.gitignore` 대상이고, 에이전트는 `.env.local`을 읽지 않는다. 테스트는 환경변수로 받는다.
- 정적 테스트가 렌더링 결과에 값이 든 Secret이 없는지 보고, CI에서 비밀값 탐지 도구(gitleaks)를 돌린다.

## 레포 구조 (`infra`)

```
infra/
├── kind/cluster.yaml                 # 노드와 포트 매핑
├── argocd/local/                     # 루트 Application과 구성 요소별 Application
├── platform/
│   ├── argocd/                       # Argo CD 차트 버전과 values
│   ├── cert-manager/                 # 차트 버전, 로컬 CA, 발급자, 인증서
│   ├── strimzi/                      # 오퍼레이터 차트 버전과 values
│   ├── kafka/                        # Kafka, KafkaNodePool, KafkaTopic, KafkaUser
│   └── seaweedfs/                    # 공식 차트 버전과 values
├── charts/schema-registry/           # 직접 만든 작은 차트
├── environments/local/               # 구성 요소별 values(자원 상한, 포트), images.yaml
├── scripts/up.sh, down.sh, secrets.sh, wait.sh
├── contracts.lock                    # 고정한 contracts 버전과 커밋
├── tests/static/                     # 렌더링 결과와 레포 파일 검사
├── tests/cluster/                    # 실제 클러스터 검사
└── pyproject.toml                    # 테스트 실행용(pytest, uv)
```

- 테스트는 Python(pytest)으로 쓴다. 스크립트는 셸로 쓰고 shellcheck를 통과시킨다. 판정 로직은 테스트에 둔다.

## 자원 예산 (R8)

장비 메모리 16GB, Docker 할당 약 12.5GB다.

| 구성 요소 | 메모리 상한 |
| --- | --- |
| Argo CD(서버 256Mi, 저장소 서버 384Mi, 컨트롤러 512Mi, redis 128Mi) | 1280Mi |
| cert-manager(컨트롤러, 웹훅, CA 주입기) | 320Mi |
| Strimzi 오퍼레이터 | 512Mi |
| Kafka 브로커(컨트롤러 겸용) | 2Gi |
| 토픽·사용자 오퍼레이터 | 512Mi |
| 스키마 레지스트리 | 512Mi |
| SeaweedFS(master, volume, filer·S3) | 1280Mi |
| 합계 | 약 6.3Gi |

- Argo CD는 쓰지 않는 구성 요소(dex, 알림, ApplicationSet)를 끈다.
- **위험**: 남는 메모리가 약 6GB다. 3~5단계의 Flink, ClickHouse, PostgreSQL, Kafka Connect를 모두 얹으면 모자랄 수 있다. 3단계 설계에서 Docker 할당을 늘리거나 단계별로 필요한 것만 띄우는 구성(프로필)을 정한다.

## 계약과의 연결 (R4, R6)

- `contracts.lock`에 `contracts`의 버전과 커밋을 적는다. 정적 테스트가 그 커밋의 `topics.toml`과 KafkaTopic 선언의 이름 집합을 비교한다. 로컬은 옆 폴더(`../contracts`), CI는 그 커밋을 내려받아 쓴다.
- 파티션 수와 보존 기간은 `infra`가 정한다. 로컬 기본값은 파티션 6개, 보존 1일이다.
- 스키마 레지스트리의 주제 이름은 `<토픽>-value` 규칙을 쓴다.

## 검토한 대안

| 대안 | 버린 이유 |
| --- | --- |
| 로컬은 평문으로 두고 스테이징에서 인증 추가 | 가장 빠르지만 사용자가 처음부터 적용하기로 정했다. 클라이언트 설정이 나중에 한꺼번에 바뀌는 것을 피한다 |
| Kafka 클라이언트 인증서(mTLS) | 사용자마다 인증서 발급·배포가 필요해 클라이언트 설정이 무겁다 |
| Argo CD가 로컬 작업 폴더를 직접 읽게 하기 | push 없이 반영되지만 저장소를 노드에 마운트하는 구성이 복잡하고 운영과 방식이 달라진다. 반복 속도가 문제되면 다시 본다 |
| docker compose | 운영(쿠버네티스)과 방식이 달라 선언을 두 벌 관리한다 |
| 인증서를 스크립트로 직접 발급 | 갱신과 교체를 다루지 못하고 운영 방식과 다르다 |

## 장애 시 동작

- 구성 요소가 준비되지 않음: `up.sh`가 제한 시간 뒤 실패하고 해당 Application과 리소스의 상태, 최근 이벤트를 출력한다.
- 체크아웃한 커밋이 push되지 않음: Argo CD를 적용하기 전에 실패하고 push하라고 안내한다.
- 일부만 떠 있음: `up.sh`를 다시 실행하면 빠진 것만 반영된다.
- 상태가 꼬였을 때: `down.sh`로 전부 지우고 다시 띄운다. 비밀값과 인증서도 새로 만들어진다.
- 포트 충돌(9094, 8081, 8333): 클러스터 생성 단계에서 실패하고 어느 포트인지 출력한다.

## 하네스에 추가되는 것

- `harness/config.toml`에 `infra` 레포(스택 `infra`, `python`)와 레포 고유 CI 워크플로를 추가한다.
- PR 검사: lint(ruff, shellcheck, actionlint), `helm lint`, 렌더링 후 kubeconform, 정적 테스트, gitleaks.
- 야간·수동 워크플로: kind를 띄워 클러스터 테스트를 돌린다.
- 에이전트의 차단 규칙(`kubectl apply`, `helm install` 등)은 그대로 둔다. 클러스터 조작은 `scripts/`의 스크립트로만 한다.
