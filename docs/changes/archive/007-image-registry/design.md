---
spec: 007
status: 승인
created: 2026-12-21
---

# 007 설계: 이미지 저장소와 스트리밍 잡 배포

새 제품은 Harbor다. 선택의 이유는 ADR-0010에 있다.

## 데이터 흐름

```
streaming main에 push ─▶ self-hosted 러너(이 Mac): jar 빌드 → 이미지 빌드 → push ─┐
infra의 up.sh(새 클러스터): 고정한 커밋의 이미지가 없으면 같은 빌드 → push ───────┤
                                                                                   ▼
                              Harbor(클러스터 안, localhost:8444) 프로젝트 tidelake
                                                                                   │ pull(받는 계정)
                          kind 노드의 containerd ─▶ FlinkDeployment 셋(bronze, silver, gold)
```

이미지 이름은 호스트와 노드에서 같다: `localhost:8444/tidelake/streaming:<40자 커밋>`.

## 주요 결정

- **Harbor 배치**: 공식 차트 1.20.0(Harbor 2.16.0)을 Argo CD가 네임스페이스 `registry`에 반영한다. 순서는 스키마 레지스트리와 같은 5번이고 초기 설정이 6번, 잡은 그 뒤 7~9번이다. 취약점 검사(Trivy)는 끈다.
- **접속점**: 호스트와 노드가 같은 주소 `localhost:8444`로 붙는다. Harbor가 토큰을 받을 주소로 자기 외부 주소를 알려 주므로 노드의 containerd도 그 주소로 가야 하고, NodePort(30000번대)로는 번호를 맞출 수 없다. 노드마다 뜨는 DaemonSet이 노드의 8444에서 Harbor의 HTTPS 포트로 TCP를 그대로 넘기고(TLS는 Harbor에서 끝난다), kind의 호스트 포트 8444도 그 포트에 잇는다. Harbor의 서비스는 클러스터 안에만 둔다. 인증서는 로컬 CA가 발급하고(cert-manager) 구성 요소 사이도 TLS를 켠다(차트의 `internalTLS`).
- **차트에 박힌 비밀값을 쓰지 않는다**(INFRA-R14): 차트 기본값에 관리자 비밀번호, 암호화 키, 구성 요소 사이의 비밀값, 내장 DB 비밀번호가 적혀 있다. `secrets.sh`가 임의 값으로 Secret을 만들고 차트는 그 이름만 참조한다.
- **DB는 CloudNativePG**: 차트의 내장 PostgreSQL은 비밀번호를 values에 적어야 한다. 카탈로그와 같은 방식으로 CloudNativePG의 클러스터(`registry-db`, TLS 접속만)를 따로 선언해 쓴다. Redis는 차트의 내장을 쓴다(인증이 없다. 클러스터 밖으로 내보내지 않는다).
- **프로젝트와 계정은 초기 설정 Job이 만든다**(INFRA-R22): Harbor에는 선언용 리소스가 없다. 카탈로그 초기 설정과 같은 방식의 차트(`charts/registry-setup`)가 API로 비공개 프로젝트 `tidelake`, 올리는 로봇 계정(push와 pull), 받는 로봇 계정(pull만)을 만들고 `secrets.sh`가 만든 비밀값을 넣는다. 다시 실행해도 결과가 같다.
- **노드가 저장소를 믿는 방법**: containerd의 저장소별 설정(`certs.d/localhost:8444/hosts.toml`)에 로컬 CA를 적는다. 이 파일은 위의 DaemonSet이 노드에 써 넣는다(Argo CD가 반영하므로 스크립트가 노드를 직접 고치지 않는다). 받는 계정은 잡의 네임스페이스에 `imagePullSecrets`로 준다.
- **올리는 쪽의 인증**: `up.sh`가 접속 정보를 쓸 때 이 Mac의 Docker에 올리는 계정으로 로그인해 둔다. 러너와 `up.sh`의 빌드가 그 로그인을 쓴다. 클러스터를 새로 만들면 계정의 비밀값이 바뀌므로 GitHub에 비밀값을 두지 않는다.
- **새 클러스터의 이미지 채우기**(INFRA-R23): `infra`의 `scripts/images.sh`가 `images.yaml`이 고정한 커밋마다 저장소에 태그가 있는지 묻고, 없으면 옆 폴더의 `streaming`에서 그 커밋을 임시 작업 폴더로 꺼내 `shadowJar` → `docker build` → push한다. `up.sh`가 Harbor와 초기 설정이 준비된 뒤 부른다. 실패하면 어느 이미지인지 출력하고 끝낸다.
- **러너의 워크플로**: `image`를 `runs-on: [self-hosted, tidelake-image]`로 바꾸고 `ghcr.io` 로그인과 다중 아키텍처 빌드를 뺀다(이 Mac의 아키텍처 하나). 저장소가 내려가 있으면 실패한다. 그 커밋은 다음 `up.sh`가 필요할 때 채운다.
- **러너의 범위**(ADR-0010): `streaming` 레포에만 등록하고 전용 라벨을 준다. 레포 설정에서 외부 기여자의 PR 워크플로는 승인을 요구한다. 러너는 손으로 켜고 끄는 프로세스로 둔다(자동 시작 서비스로 등록하지 않는다).
- **잡 셋의 배포**(INFRA-R16): 브랜치 `feat/003-streaming-job`의 차트 `charts/streaming-job`과 bronze 선언을 가져와 silver, gold를 더한다. 004 설계의 격리 토픽 설정과 카탈로그 계정의 `silver`·`gold` 권한, ClickHouse 접속(`clickhouse-streaming` Secret)을 넣는다.
- **잡의 순서와 상태 판정**: 뒤 단계는 앞 단계의 테이블을 읽으므로 bronze(7), silver(8), gold(9)를 하나씩 반영한다. Argo CD에는 `FlinkDeployment`의 상태 판정이 없어 직접 넣었다(잡이 `RUNNING`이고 JobManager가 `READY`일 때 Healthy). 이 판정이 없으면 Argo CD가 잡이 뜨기 전에 다음 순서로 넘어간다.
- **실패한 잡의 재시작**: 잡이 시작 단계에서 실패하면 `FlinkDeployment`가 실패 상태에 머문다. 오퍼레이터가 다시 띄우도록 `kubernetes.operator.job.restart.failed`를 켠다.
- **카탈로그의 저장소 키**: STS가 없으면 Polaris는 테이블 메타데이터를 쓸 때 AWS SDK의 기본 순서로 키를 찾는다. 차트의 `storage.secret`이 넣는 값은 그 순서에 없어 `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`로도 넣는다(잡이 테이블을 처음 만들 때 드러났다).
- **걸린 반영 끝내기**: 루트 Application은 자식이 Healthy가 될 때까지 반영을 끝내지 않는다. 잡이 뜨지 못하는 커밋의 반영이 걸려 있으면 수정 커밋이 반영되지 않으므로, `up.sh`는 다른 커밋의 반영이 진행 중이면 끝내고 시작한다. `up.sh`는 현재 커밋이 반영된 상태만 준비 완료로 본다.
- **스키마 등록 시점**: bronze 잡은 격리 토픽의 스키마가 등록되어 있어야 뜬다. `up.sh`는 스키마 레지스트리가 준비되면 바로 등록하고 그 뒤에 잡을 기다린다(전에는 전부 준비된 뒤에 등록했다).
- **카탈로그의 저장소 주소는 Polaris만 쓴다**: 카탈로그 설정의 `endpoint`는 테이블 설정으로 클라이언트에게 내려가 클라이언트의 값을 덮어쓴다. 클러스터 안의 주소는 호스트에서 풀리지 않아 e2e의 Spark가 gold를 읽지 못했다. `endpointInternal`로 넣고 엔진은 자기 주소를 직접 쓴다.
- **오브젝트 스토리지의 용량**: SeaweedFS의 볼륨 자리 20개(2GB)가 e2e(10만 건) 동안 다 차서 쓰기가 실패했다. 100개(10GB)로 늘렸다. e2e 한 번 뒤의 사용량은 27개, 1.6GB다.
- **Flink 오퍼레이터의 메모리**: 잡 셋을 띄우자 웹훅(256Mi)과 오퍼레이터(512Mi)가 메모리 부족으로 죽어 512Mi와 1Gi로 올렸다.
- **야간 `cluster` 워크플로**(GitHub 러너): 러너(4 vCPU, 16GB)에는 잡 셋까지의 요청 합(CPU 5.2개, 메모리 15.5GiB)이 들어가지 않아 silver의 TaskManager가 배치되지 못했다(2026-12-23). 야간에는 `STREAMING_JOBS=false`로 잡 셋을 빼고 띄우고 `jobs` 표식의 검사(R16, R23의 클러스터 검사)를 뺀다. 그 검사는 이 Mac에서 손으로 돌린다. 잡의 요청을 러너에 맞게 낮추는 길은 실측으로 맞춘 상한을 다시 줄여야 해서, 야간을 이 Mac의 러너로 옮기는 길은 매일 로컬 클러스터를 지우고 ADR-0010의 범위를 넓혀야 해서 버렸다.
- **러너에서 이미지를 올리는 길은 넣지 않았다**: 시험해 보니 Linux Docker의 containerd 이미지 저장 방식은 `/etc/docker/certs.d`의 CA를 토큰 요청에 쓰지 않아, 예전 저장 방식으로 바꿔야 로컬 CA의 저장소에 올라갔다(`infra` PR #15, 닫음). 잡 셋을 빼면서 필요가 없어졌다.
- **러너의 라벨과 `actionlint`**: `actionlint`는 전용 라벨 `tidelake-image`를 모르면 실패한다. 라벨을 적은 `.github/actionlint.yaml`을 하네스가 `streaming`에 배포한다.
- **러너의 빌드 도구**: Java는 워크플로가 `setup-java`로 러너의 도구 폴더에 받는다(이 Mac에 설치된 JDK에 기대지 않는다). Gradle 캐시는 러너 장비의 홈에 남는다. 저장소 로그인은 `images.sh`가 새 클러스터에서 빌드할 때 Docker에 해 둔 것을 쓴다.

## 계약 변경

없음.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `infra` | Harbor와 그 DB, 인증서, 초기 설정 차트, 노드의 접속·신뢰 DaemonSet, `secrets.sh`·`up.sh`·`images.sh`, 호스트 포트 8444, 잡 셋의 배포 선언, 임시 한도 24GiB와 실측 뒤 상한 조정(INFRA-R8, R16, R21~R23) |
| `streaming` | `image` 워크플로를 self-hosted 러너와 Harbor로 바꾼다. 러너 등록과 레포 설정 |
| `platform` | `INFRA.md`, ADR-0010, 추적 색인, `STATUS.md`. `e2e/` 실행과 변경 003·004·005의 archive 이동 |

순서: `infra`(Harbor) → 러너와 `streaming` 워크플로 → `infra`(잡 셋) → 실측과 상한 조정 → `platform`.

## 검사 시점

| 요구사항 | 검사 | 레포 | 시점 |
| --- | --- | --- | --- |
| INFRA-R21, R22 | 선언 검사(버전 고정, 차트의 기본 비밀값 없음, TLS), 클러스터 검사(익명·평문 거부, 계정별 권한) | `infra` | 매 PR, 야간 |
| INFRA-R16 | 선언 검사(태그 40자, 저장소 주소), 클러스터 검사(잡 셋 실행 중) | `infra` | 매 PR, 수동 |
| INFRA-R23 | 띄우기 검증(`lifecycle`) | `infra` | 수동 |
| INFRA-R8 | 선언 검사(상한 합) | `infra` | 매 PR |
| 보류된 검증 | 메인 `e2e/` | `platform` | 수동 |

## 구현 전에 실측으로 확인할 것

문서로 확인하지 못했다. `infra`의 첫 작업에서 확인하고, 안 되면 구현을 멈추고 이 설계를 고친다. ✓ 표시한 항목은 2026-12-21과 12-23에 확인했다.

| 항목 | 안 될 때의 대안 |
| --- | --- |
| ✓ kind v0.33.0의 containerd가 `certs.d`를 읽고, DaemonSet이 써 넣은 설정이 재시작 없이 적용되는지 | `kind/cluster.yaml`의 containerd 설정으로 켠다. 그래도 안 되면 `up.sh`가 노드에 써 넣는 것을 ADR-0007의 예외로 더한다 |
| ✓ 이 Mac의 Docker가 `localhost:8444`(로컬 CA 인증서)에 올리는지 | Docker의 저장소별 CA 폴더에 로컬 CA를 넣는다 |
| ✓ Harbor의 로봇 계정에 정해 둔 비밀값을 API로 넣을 수 있는지 | Job이 발급받은 값을 Secret에 쓴다(Job에 그 Secret만 고치는 권한을 준다) |
| ✓ 차트가 CloudNativePG의 TLS 전용 DB에 붙는지(`sslmode=verify-ca`) | 차트의 내장 DB를 쓰고 비밀번호는 Secret으로 넘길 방법을 다시 본다 |
| ✓ 러너가 이 Mac에서 jar와 이미지를 빌드하는 데 걸리는 시간 | 3분 33초였다(2026-12-23). 10분을 넘지 않아 대안은 쓰지 않았다 |

## 자원 예산

| 항목 | 메모리 상한 |
| --- | --- |
| 지금(ClickHouse까지, 실제 선언의 합) | 11.1Gi |
| 잡 셋(bronze 3.5Gi, silver 2.5Gi, gold 3Gi) | 9Gi |
| Harbor(core, registry, jobservice, portal, nginx, redis)와 DB | 약 2.3Gi |
| 합 | 약 22.4Gi |

구현 중의 임시 한도는 24GiB였다. Docker의 메모리는 23.4GiB 그대로 둔다.

**실측 결과**: 전부 띄우고 메인 `e2e/`(11만 건, 약 4분)를 돌린 뒤 kubelet의 `container_memory_max_usage_bytes`로 쟀다. 상한 합은 23.25GiB, 최대 사용량 합은 13.03GiB였다. 최대 사용량이 상한의 절반 아래인 곳을 낮추고(낮춘 뒤에도 최대 사용량의 1.3배 이상), 상한을 다 쓴 곳을 올렸다. 한도는 21GiB로 고쳤다.

| 컨테이너 | 최대 사용량 | 상한 전 → 후 |
| --- | --- | --- |
| Kafka 브로커(힙 1g) | 554Mi | 2Gi → 1536Mi |
| ClickHouse | 1046Mi | 2Gi → 1536Mi |
| bronze TaskManager | 1166Mi | 2Gi → 1536Mi |
| Polaris | 353Mi | 1Gi → 768Mi |
| Harbor core | 88Mi | 512Mi → 256Mi |
| Harbor DB | 110Mi | 512Mi → 256Mi |
| Harbor jobservice | 25Mi | 256Mi → 128Mi |
| Harbor Redis | 10Mi | 256Mi → 64Mi |
| CloudNativePG 오퍼레이터 | 39Mi | 256Mi → 128Mi |
| ClickHouse 오퍼레이터 | 28Mi | 256Mi → 128Mi |
| Argo CD 서버 | 61Mi | 256Mi → 128Mi |
| SeaweedFS master | 35Mi | 256Mi → 128Mi |
| Argo CD 컨트롤러 | 512Mi(상한 도달, 재시작 1회) | 512Mi → 768Mi |

낮춘 뒤 새 클러스터에서 e2e 7건이 통과했고 재시작한 컨테이너가 없었다. 떠 있는 컨테이너의 상한 합은 20.77GiB(kube-system 포함), 최대 사용량 합은 12.35GiB다. 그대로 둔 것은 잡의 JobManager와 silver·gold의 TaskManager(상한의 56~86%), 지표가 페이지 캐시를 포함해 상한에 닿아 보이는 Harbor registry와 SeaweedFS volume·s3다. Argo CD 컨트롤러는 올린 뒤에도 최대 657Mi(85%)를 썼다. Application이 늘면 다시 잰다.

## 검토한 대안

| 대안 | 장점 | 단점 | 결론 |
| --- | --- | --- | --- |
| 새 클러스터의 이미지를 러너의 워크플로를 불러서 채우기 | 올리는 경로가 하나다 | `up.sh`가 GitHub와 러너 상태에 묶이고 야간 워크플로에서는 쓸 수 없다 | 버림 |
| 노드 신뢰 설정을 `up.sh`가 `docker exec`로 쓰기 | 단순하다 | 스크립트가 노드를 직접 고친다(ADR-0007) | 실측이 실패할 때의 대안 |
| Harbor의 내장 DB | 구성 요소가 하나 준다 | 비밀번호가 values에 남는다 | 버림 |

## 장애 시 동작

- 저장소가 내려감: 떠 있는 잡은 계속 돈다. 다시 뜨는 Pod는 노드에 받아 둔 이미지를 쓴다(태그가 커밋이라 바뀌지 않는다). 새 커밋의 배포만 멈춘다.
- 클러스터를 지움: 이미지가 사라진다. 다음 `up.sh`가 고정한 커밋을 다시 빌드해 올린다.
- 러너가 꺼져 있음: `image` 워크플로가 대기하다 시간 초과로 실패한다. 배포할 커밋은 `up.sh`가 채운다.
- 빌드 실패: `up.sh`가 그 이미지 이름을 출력하고 실패 종료한다. 잡 없이 준비 완료로 넘어가지 않는다.

## 성능 목표와 측정 방법

- 새 클러스터에서 `up.sh`가 끝나는 시간(이미지 빌드 포함)을 잰다. 기본 제한 시간(1500초)을 넘으면 제한 시간을 조정한다.
- 끝에서 끝 검증의 첫 처리량(변경 003의 남은 항목): 10만 건을 3.01초에 보냈고 bronze에 모두 쌓일 때까지 6.37초가 걸렸다(초당 15,696건, 이 Mac의 kind, 2026-12-21). 기록은 `e2e/results/throughput.json`에 남는다.
