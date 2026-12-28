# 전체 아키텍처

쇼핑몰에서 생기는 데이터(클릭 같은 행동 이벤트, 주문·회원·상품의 변경)를 받아 세 단계로 다듬어 저장한다. 그림은 데이터가 왼쪽에서 오른쪽으로 흐르는 순서로 읽는다. 각 구성 요소가 맡은 역할과 공식 문서는 [`COMPONENTS.md`](COMPONENTS.md)에, 영역별 동작과 요구사항은 [`capabilities/`](capabilities/)에, 선택의 이유는 [`adr/`](adr/)에 있다.

![Tidelake 전체 아키텍처: 데이터 만들기, 받아 두기, 다듬기, 저장하기, 쓰기의 다섯 단계와 운영 기반](images/architecture.svg)

위 그림은 한 장 요약이고 원본은 [`images/architecture.svg`](images/architecture.svg)다. 구성이 바뀌면 이 파일과 아래 Mermaid 그림을 함께 고친다.

## 데이터 흐름

아래 그림은 잡별 연결까지 적은 상세 흐름이다. 실선은 지금 동작하는 흐름이고 점선은 구현 중이거나 예정인 흐름이다.

```mermaid
flowchart LR
  subgraph make["① 데이터 만들기"]
    LG1["loadgen<br/>행동 이벤트 전송"]
    LG2["loadgen<br/>주문·회원·상품 변경"]
  end

  subgraph ingest["② 받아 두기"]
    DB[("원천 DB<br/>PostgreSQL")]
    DBZ["Debezium<br/>변경 수집기"]
    subgraph kafka["Kafka"]
      T1["행동 이벤트 토픽"]
      T2["변경(CDC) 토픽 셋"]
      T3["격리 토픽"]
    end
    SR["스키마 레지스트리"]
  end

  subgraph process["③ 다듬기 · Flink 잡 넷"]
    J1["bronze-behavior<br/>받은 그대로 적재"]
    J2["silver-behavior<br/>검사 · 중복 제거"]
    J3["gold-behavior<br/>1분 단위 지표 집계"]
    J4["cdc-tables<br/>변경 기록 → 최신 상태"]
  end

  subgraph store["④ 저장하기"]
    subgraph iceberg["Iceberg 테이블 · Polaris 카탈로그 + SeaweedFS(S3)"]
      B[("bronze · 원본")]
      S[("silver · 정제본")]
      G[("gold · 지표")]
    end
    CH[("ClickHouse<br/>gold 지표 조회")]
  end

  subgraph use["⑤ 쓰기"]
    E2E["e2e 검증<br/>보낸 것과 대조"]
    BATCH["batch<br/>Spark · Airflow"]
    API["운영 API · 화면"]
  end

  LG1 -->|전송| T1
  LG2 -->|SQL| DB
  DB -->|WAL| DBZ
  DBZ -->|변경 기록| T2
  T1 --> J1
  J1 --> B
  B --> J2
  J2 --> S
  S --> J3
  J3 --> G
  J3 --> CH
  T2 --> J4
  J4 --> B
  J4 --> S
  J1 -->|규칙 위반| T3
  J2 -->|규칙 위반| T3
  J4 -->|규칙 위반| T3
  B -.->|상품·주문 결합, 구현 중| J3
  iceberg --> E2E
  CH --> E2E
  BATCH -.->|재처리 · 파일 정리, 구현 중| iceberg
  CH -.->|9단계 예정| API
```

| 단계 | 하는 일 | 구성 요소 | 현재 동작 문서 |
| --- | --- | --- | --- |
| ① 데이터 만들기 | 실제 쇼핑몰 대신 행동 이벤트를 보내고 원천 DB의 주문·회원·상품을 바꾼다. | `loadgen`(Python) | [`INGEST`](capabilities/INGEST.md), [`CDC`](capabilities/CDC.md) |
| ② 받아 두기 | 들어온 데이터를 순서대로 쌓아 두어 뒤 단계가 멈춰도 잃지 않는다. 원천 DB의 변경은 Debezium이 WAL을 읽어 옮긴다. | Kafka(Strimzi), 스키마 레지스트리, PostgreSQL(CloudNativePG), Debezium | [`INGEST`](capabilities/INGEST.md), [`CDC`](capabilities/CDC.md) |
| ③ 다듬기 | bronze는 받은 그대로 적재하고, silver는 규칙 검사와 중복 제거를 하고, gold는 1분 단위 지표로 집계한다. 각 잡은 앞 단계의 Iceberg 테이블을 이어 읽는다. 규칙을 어긴 레코드는 격리 토픽에 둔다. | Flink 잡 넷(`streaming`, Java) | [`BRONZE`](capabilities/BRONZE.md), [`SILVER`](capabilities/SILVER.md), [`GOLD`](capabilities/GOLD.md) |
| ④ 저장하기 | 세 단계의 결과를 Iceberg 테이블에 저장한다. gold 지표는 바로 조회할 수 있게 ClickHouse에도 넣는다. | Iceberg, Polaris, SeaweedFS, ClickHouse | [`GOLD`](capabilities/GOLD.md) |
| ⑤ 쓰기 | e2e가 보낸 데이터와 저장된 데이터를 대조한다. `batch`는 저장된 데이터를 다시 계산하고 작은 파일을 합친다(구현 중). 운영 API와 화면은 9단계에 만든다. | 메인 `e2e/`, `batch`(Spark, Airflow), `backend`, `frontend` | — |

## 운영 기반

②~④의 구성 요소는 로컬 Kubernetes 클러스터(kind, 노드 하나) 안에서 돈다. `loadgen`, `batch`, e2e는 호스트에서 실행한다.

```mermaid
flowchart LR
  C["contracts<br/>스키마 · 토픽 · 테이블 정의"]
  ST["streaming<br/>Flink 잡 코드"]
  I["infra<br/>무엇을 어떤 버전으로 띄울지의 선언"]
  A["Argo CD"]
  H["Harbor<br/>잡 이미지 저장소"]
  K["kind 클러스터<br/>Kafka · Flink · Iceberg · ClickHouse"]
  P["Prometheus · Grafana<br/>지표 · 경보 · 대시보드"]

  C -->|버전 고정| ST
  C -->|버전 고정| I
  ST -->|이미지 빌드| H
  I -->|main을 따라감| A
  A -->|배포| K
  H -->|이미지| K
  K -->|지표| P
```

- **배포**: 클러스터에 직접 적용하지 않는다. `infra`의 `main`에 머지하면 Argo CD가 약 3분 안에 반영한다([ADR-0007](adr/0007-security-and-gitops-from-local.md)).
- **계약**: `loadgen`, `streaming`, `infra`, `batch`는 서로를 참조하지 않고 `contracts`의 같은 버전을 따른다([ADR-0001](adr/0001-polyrepo-with-main-repo.md)).
- **이미지**: 잡 이미지는 `infra`의 `environments/local/images.yaml`에 커밋으로 고정하고 클러스터 안의 Harbor에서 받는다([ADR-0010](adr/0010-in-cluster-harbor-and-self-hosted-runner.md)).
- **관측**: 지표와 경보의 요구사항은 [`OBS`](capabilities/OBS.md), 클러스터 구성은 [`INFRA`](capabilities/INFRA.md)에 있다.
