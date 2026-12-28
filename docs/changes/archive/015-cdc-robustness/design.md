---
spec: 015
status: 초안
---

# 015 설계

## 로드맵의 CDC 문제와 남은 검증

| 로드맵의 문제 | 지금 있는 검증 | 남은 것 | 이 변경 |
| --- | --- | --- | --- |
| 초기 스냅숏에서 변경 로그로 끊김 없이 전환 | CDC-R5(커넥터 전에 있던 행), CDC-R6(뜬 뒤의 변경)을 따로 본다. 스냅숏 대상은 시드 100행이고 그동안 쓰기가 없다 | 스냅숏 앞과 뒤에 걸친 쓰기 | CDCOPS-R10 |
| 수정·삭제를 병합해 현재 상태 테이블 유지 | CDC-R7(단위, 미니 클러스터), CDC-R10(테이블마다 10,000건), BRONZE-R13 | 없다 | - |
| 기본 키 기준 순서 보장 | CDC-R6(한 행의 변경이 커밋 순서로 들어온다), CDC-R7(`LatestChangeFunction`) | 커넥터와 잡이 다시 떠서 옛 변경이 다시 올 때의 실제 클러스터 검증 | CDCOPS-R8, R11 |
| 원천 DB 스키마 변경 대응 | 없다(`contract_check.py`의 정적 비교뿐) | 전부 | CDCOPS-R6, R7, CDC-R2 |
| 커넥터 중단 시 WAL 누적 감시 | 없다 | 전부 | OBS-R9~R11, CDCOPS-R8, R9 |
| 이벤트에 상품 정보를 붙이는 스트림 결합 | 변경 014 | 변경 014 | - |

공통 문제의 "불량 데이터 격리"는 CDC 쪽에 검증이 없다. CDCOPS-R1~R5가 다룬다.

## 데이터 흐름

```
loadgen commerce ──────────► PostgreSQL commerce-db ──► Debezium commerce ──► commerce.cdc.<테이블>.v1
loadgen commerce.schema ───► (migrator: 컬럼 추가·삭제)   (column.include.list = 계약의 컬럼)      │
loadgen commerce.faults ───────────────────────(cdc-fault 계정)──────────────────────────────────┤
                                                                                                  ▼
                                    cdc-tables: 해독 ─ 실패 ──► commerce.cdc.dlq.v1 (UNDECODABLE, 키·값 바이트)
                                                 └ 규칙 ─ 위반 ─► commerce.cdc.dlq.v1 (사유, 키·값 바이트)
                                                        └ 통과 ─► bronze.cdc_<테이블>, silver.<테이블>

commerce-db(9187, TLS) ─► PodMonitor commerce-db ─┐
cdc-connect(9404)      ─► PodMonitor cdc-connect ─┴► Prometheus ─► 규칙 2개, 대시보드 "파이프라인"
```

### 격리(CDCOPS-R1~R5, BRONZE-R10, R12)

- 이벤트 쪽과 같은 원칙을 쓴다. 잡을 멈추지 않는다. 사유 코드 하나와 원본의 위치를 남긴다. 레지스트리에 닿지 못한 것은 격리하지 않고 잡이 실패해 다시 시작한다. 격리 토픽은 적어도 한 번 전달이다. 격리 레코드의 스키마가 등록돼 있지 않으면 잡이 시작하지 않는다.
- 다른 점은 하나다. 규칙을 어긴 레코드를 bronze에도 넣지 않는다. 이벤트의 bronze는 규칙 위반도 쌓고 silver 잡이 거른다. CDC의 bronze는 그것만으로 원천 테이블을 다시 만들 수 있어야 하고(BRONZE-R13), CDC 토픽에 쓰는 정상 생산자는 커넥터 하나뿐이라 규칙을 어긴 레코드는 업무 데이터가 아니다. bronze에 원본이 남지 않으므로 격리 레코드가 키와 값의 바이트를 가진다(`QuarantinedRecord`의 `source_key`, `source_value`는 "bronze에 남지 않는 메시지일 때만 채운다"로 정의돼 있다).
- `DecodeFunction`은 해독 → 규칙 판정 순으로 돌고 곁 출력 하나(격리)를 더 낸다. 판정은 `rule/ChangeRules`(Flink를 모른다)가 한다. 세 테이블의 격리 스트림을 합쳐 `DlqSink` 하나로 보낸다. 생산자를 테이블마다 두면 TaskManager(CPU 0.4코어)에 Kafka 클라이언트가 셋 더 생긴다.
- 값이 없는 메시지(삭제 뒤의 빈 표시)는 지금처럼 버린다. 커넥터가 `tombstones.on.delete: false`라 정상 경로에는 없다.
- `source_lsn`이 없는 레코드는 지금 위치 0으로 반영된다. 순서를 판정할 수 없는 값이 silver에 들어가므로 `MISSING_POSITION`으로 격리하게 바꾼다.
- 결함 레코드의 메시지 키는 `fault-<시드>-<번호>`다. CDC 토픽은 `cleanup.policy: compact`라 키 없는 메시지를 브로커가 거부한다. 결함 레코드는 키마다 마지막 하나가 토픽에 남고, 잡을 처음부터 다시 돌리면 다시 격리된다.
- 규칙 위반 레코드는 계약의 스키마로 쓴다. `loadgen`이 레지스트리에서 `<토픽>-value`의 최신 스키마 번호를 조회해 붙인다(등록하지 않는다).

### 원천 스키마 변경(CDCOPS-R6, R7, CDC-R2)

커넥터의 Avro 변환기는 `use.latest.version: true`라 레코드를 레지스트리의 최신 스키마로, 필드의 자리 순서대로 쓴다(`ProductChange.avsc`의 `doc`: "커넥터는 이 스키마의 필드 순서대로 값을 쓴다"). 원천에 컬럼이 더해지면 Debezium이 그 컬럼을 테이블 컬럼의 끝, `op` 앞에 싣는다. 자리가 하나씩 밀려 `source_lsn`(long) 자리에 `op`의 문자열이 와서 태스크가 실패할 것으로 예상한다. 구현 첫 순서에서 `column.include.list` 없이 컬럼을 더해 이 실패를 Red로 확인한다.

- **계약에 없는 컬럼**(R6): 커넥터에 `column.include.list`를 두고 계약의 컬럼만 싣는다. 값은 `public\.<테이블>\.<컬럼>`의 목록이고 정적 검사가 `sources.toml`과 비교한다. 원천의 컬럼 추가와 삭제는 변경 레코드의 모양을 바꾸지 못한다.
- **계약에 올리는 컬럼**(R7): `sources.toml`에 `nullable = true` 컬럼을, 스키마에 기본값 `null`인 필드를 더한다(minor). 잡은 시작할 때 Iceberg 테이블에 없는 컬럼을 `updateSchema().addColumn`으로 더한다. 옛 스키마로 쓴 레코드는 Avro의 스키마 해석이 기본값 `null`로 채운다. null 허용이 아닌 컬럼은 기본값 없는 필드라 major로 판정된다(기존 규칙).
- **상황을 만드는 방법**: `python -m tidelake_loadgen.commerce.schema add|drop --table products --column <이름>`. 타입은 `text`, null 허용으로 고정한다. 계정은 `migrator`다. CloudNativePG의 `managed.roles`에 `inRoles: [commerce]`(테이블의 소유 역할)로 선언하므로 떠 있는 클러스터에도 반영된다. 서비스의 마이그레이션 도구를 대신하는 계정이다.
- **계약에 올리는 절차**(런북 `docs/runbooks/source-schema-change.md`, 검증은 범위 밖): ① `contracts` minor 릴리스 ② `streaming` 잡 올리기(옛 스키마와 새 스키마를 모두 읽는다) ③ 커넥터를 `stopped`로 ④ `migrator`로 `ALTER TABLE` ⑤ `infra`에서 `contracts.lock`과 `column.include.list`를 올리고 `up.sh`(스키마 등록, 커넥터 `running`). ③ 없이 ④나 ⑤를 하면 레코드의 모양과 최신 스키마가 어긋나는 동안 태스크가 실패하고 `autoRestart`가 다시 띄운다.

### 커넥터 중단과 WAL(OBS-R9~R11, CDCOPS-R8, R9)

- **커넥터 지표**: `KafkaConnect`의 `metricsConfig`(`type: jmxPrometheusExporter`, 규칙은 ConfigMap `cdc-connect-metrics`)를 켠다. 에이전트가 Connect 컨테이너 안에서 9404로 낸다. 규칙은 Strimzi 예시의 `connector-metrics`, `connector-task-metrics`, `connect-worker-metrics` 셋만 둔다. 클라이언트 지표를 빼서 계열 수와 힙 사용을 줄인다.
- **슬롯 지표**: CloudNativePG의 인스턴스 관리자가 9187로 내는 기본 지표 `cnpg_pg_replication_slots_pg_wal_lsn_diff`(현재 LSN − `restart_lsn`, 바이트)와 `cnpg_pg_replication_slots_active`를 쓴다. 사용자 정의 질의는 더하지 않는다. `spec.monitoring.tls.enabled: true`로 서버 인증서를 쓰고, `PodMonitor`는 `scheme: https`, 로컬 CA, `serverName: commerce-db-rw.commerce.svc`로 읽는다. 9404는 지금의 9249와 같이 클러스터 안 평문이다(`OBS.md`의 "아직 없는 것").
- **경보**: `absent(kafka_connect_connector_task_status{connector="commerce",status="running"} == 1)`이 2분, `cnpg_pg_replication_slots_pg_wal_lsn_diff{slot_name="debezium_commerce"} > 64 * 1024 * 1024`가 1분이다. 64MiB는 WAL 세그먼트(16MB) 넷이고 상한 1GB의 1/16이다.
- **상한**: `postgresql.parameters`에 `max_slot_wal_keep_size: 1GB`. 볼륨 2Gi의 절반이다. 넘으면 다음 체크포인트에서 슬롯이 무효가 되고 커넥터가 실패한다. 서비스의 DB가 디스크가 차서 멈추는 것보다 파이프라인을 다시 스냅숏하는 쪽을 택한다. 오퍼레이터의 기본값 `wal_keep_size: 512MB`가 이미 그만큼의 WAL을 남기므로 디스크 사용의 최대치는 512MB에서 1GB로 는다.
- **커넥터를 멈추는 방법**: `up.sh`에 `CDC_CONNECTOR_STATE=running|stopped`를 더한다. `STREAMING_JOBS`와 같이 루트 Application의 매개변수(`cdc.connectorState`)로 넘기고, Application `cdc`가 Helm 값 `connectorState`로 `KafkaConnector`의 `spec.state`를 정한다(`platform/cdc/`를 작은 차트로 바꾼다. kustomize 패치는 정적 검사가 읽지 못해 쓰지 않는다). 선언은 git에 있고 `kubectl`로 고치지 않는다. `stopped`는 태스크를 내리고 복제 접속을 끊어 슬롯이 비활성이 된다. `paused`는 접속이 남아 실제 중단과 다르다.
- **WAL을 만드는 방법**: `infra`의 테스트가 `migrator`로 publication 밖의 테이블 `public.wal_fill`을 만들어 80MiB를 넣고 지운다. 변경 레코드가 생기지 않아 잡에 부하를 주지 않는다. 커넥터는 읽는 테이블의 변경을 받아야 읽은 위치를 앞으로 보내므로, 되돌린 뒤 변경 한 건을 만들어야 붙잡힌 WAL이 준다.
- 하트비트는 켜지 않는다. 평소 이 DB에 쓰는 것은 커넥터가 읽는 테이블 셋뿐이다.

### 스냅숏 전환과 복구(CDCOPS-R10, R11)

- R10: `down.sh` 뒤 `CDC_CONNECTOR_STATE=stopped ./scripts/up.sh`로 띄우면 슬롯도 스냅숏도 아직 없다. e2e가 `loadgen`을 초당 100건으로 돌리는 도중에 `infra`의 `up.sh`를 실행해 `running`으로 바꾼다. 스냅숏 앞에 커밋된 행은 `op`가 `r`, 뒤에 커밋된 변경은 `c`·`u`·`d`로 온다. 둘 다 있어야 걸쳤다는 증거이므로 테스트가 bronze에서 확인한다.
- R11: `e2e/chaos.py`의 `kill`을 네임스페이스와 선택자를 받게 넓혀 `kafka`의 `strimzi.io/cluster=cdc` Pod도 지운다. 커넥터는 커밋된 오프셋부터 다시 보내고(중복), 잡은 `source_lsn`으로 거른다.
- `python -m tidelake_loadgen.commerce`에 `--rate`(초당 변경 수 상한)를 더한다. 두 검증이 도중이라는 조건을 만드는 데 쓴다.

## 계약 변경

| 스키마·토픽·API | 변경 | 수준(major/minor/patch) |
| --- | --- | --- |
| 토픽 `commerce.cdc.dlq.v1` | 추가. 스키마는 `QuarantinedRecord.avsc`를 같이 쓰고 키는 없다 | minor |
| `QuarantinedRecord.avsc` | `doc`만 고친다(행동 이벤트와 변경 레코드에 함께 쓴다) | patch |

`contracts`는 0.5.0에서 0.6.0이 된다. 변경 014가 먼저 0.6.0을 쓰면 다음 minor를 쓴다. 원천 테이블과 변경 레코드의 스키마는 바꾸지 않는다.

## 레포별 변경

| 레포 | 바뀌는 것 |
| --- | --- |
| `contracts` | `topics.toml`에 토픽 추가, `QuarantinedRecord.avsc`의 `doc`, `examples/commerce.cdc.dlq.v1/`, `VERSION`. null 허용 컬럼 추가가 minor로, null 불가 컬럼 추가가 major로 판정되는 테스트 |
| `loadgen` | `commerce/faults.py`(결함 생성, 순수), `commerce/faults_io.py`(Kafka, 레지스트리), `commerce/schema.py`(컬럼 추가·삭제), `commerce`의 `--rate`, `.env.example`에 `CDC_FAULT_KAFKA_*`, `COMMERCE_DB_MIGRATOR_*` |
| `streaming` | `rule/ChangeRules`, `DecodeFunction`의 격리 곁 출력, `CdcTablesTopology`의 `DlqSink`, `IcebergTables`의 컬럼 추가, `ChangeRecords`의 null 시각 처리, 테스트 픽스처 `NewerSources`, `.env.example`의 격리 토픽 |
| `infra` | `platform/kafka/`(토픽, `cdc-fault` 사용자, `streaming`의 쓰기와 `e2e`의 읽기 권한), `platform/cdc/`(`column.include.list`, `metricsConfig`와 ConfigMap, `Chart.yaml`·`values.yaml`·`templates/`), `platform/commerce/postgres.yaml`(`migrator`, `max_slot_wal_keep_size`, `monitoring.tls`), `platform/monitoring/`(PodMonitor 둘, 규칙 둘, 패널), `argocd/`와 `scripts/up.sh`(`CDC_CONNECTOR_STATE`, 접속 정보), `scripts/secrets.sh`(계정 둘), `cdc-tables.values.yaml`(격리 토픽), `contracts.lock`, `images.yaml` |
| 메인 | `e2e/test_cdc_faults.py`, `test_cdc_schema_change.py`, `test_cdc_snapshot.py`(표식 `snapshot`), `test_cdc_recovery.py`(표식 `recovery`), `e2e/cdc.py`의 위치 대조, 런북 둘(`cdc-connector-down.md`, `source-schema-change.md`), `CDCOPS.md`, `CDC.md`, `BRONZE.md`, `OBS.md` |

현재 동작 문서의 크기(상한 8,000바이트): `CDCOPS.md`는 머리말 500, 요구사항 11행 2,600, 현재 동작 3,600, 아직 없는 것 400으로 약 7,100바이트다. `CDC.md`는 R2에 60바이트를 더하고 "아직 없는 것"의 둘째 항목(약 220바이트)을 `CDCOPS.md` 링크(약 90바이트)로 바꿔 약 7,580바이트다. `BRONZE.md`는 R10, R12와 CDC 항목의 문장으로 약 200바이트가 늘어 약 7,830바이트다. `OBS.md`는 요구사항 3행, 지표 표 2행, 규칙 표 2행으로 약 1,400바이트가 늘어 약 5,900바이트다.

검사 시점: 계약, 결함 생성, 규칙과 잡 전체(미니 클러스터)는 매 PR. 선언은 `infra`의 정적 검사. 실제 클러스터의 계정과 지표(CDCOPS-R4, R9, CDC-R2, OBS-R9, R10)는 `-m cluster`. 야간 러너는 잡 셋과 함께 Application `cdc`를 빼므로 커넥터가 필요한 검사에는 `jobs` 표식을 붙이고 이 Mac에서 돌린다. 커넥터를 멈추는 검사(CDCOPS-R8, OBS-R11)는 `infra`의 새 표식 `outage`(약 20분), 새 클러스터가 필요한 CDCOPS-R10은 메인의 `snapshot`(약 30분)으로 손으로 돌린다.

자원: 컨테이너를 더하지 않는다. 지표는 Connect 컨테이너 안의 에이전트와 PostgreSQL Pod의 인스턴스 관리자가 낸다. 상한 합(CPU 12.0코어, 메모리 22.0GiB)은 그대로다.

## 검토한 대안

| 대안 | 장점 | 단점 | 선택 |
| --- | --- | --- | --- |
| 격리 토픽을 `commerce.cdc.dlq.v1`로 따로 둔다 | 권한과 사유별 건수가 이벤트와 섞이지 않는다 | 토픽 하나가 는다 | 선택 |
| `commerce.behavior.dlq.v1`을 같이 쓴다 | 선언이 없다 | 이름이 행동 이벤트다. 이벤트 e2e의 사유별 건수 대조에 CDC의 격리가 섞인다 | 버림 |
| 규칙 위반을 bronze에 쌓고 격리 레코드에는 위치만 싣는다(이벤트와 같다) | 한 가지 방식이다 | BRONZE-R13의 대조와 7단계의 재처리가 같은 규칙을 다시 구현해야 한다 | 버림 |
| 결함 주입에 `loadgen` 계정을 쓴다 | 계정이 늘지 않는다 | 이벤트를 보내는 계정이 CDC 토픽에 쓸 수 있게 된다 | 버림 |
| publication에 컬럼 목록을 둔다 | DB에서 걸러 WAL 해석이 준다 | `REPLICA IDENTITY FULL`인 테이블은 목록이 모든 컬럼을 덮지 않으면 원천의 `UPDATE`, `DELETE`가 실패한다 | 버림 |
| 커넥터가 새 컬럼을 그대로 싣고 스키마를 스스로 등록한다 | 손이 가지 않는다 | CDC-R4와 ADR-0008(생산자는 등록하지 않는다)에 어긋난다 | 버림 |
| 컬럼 변경에 소유 계정 `commerce`를 쓴다 | 역할이 늘지 않는다 | 용도마다 계정을 나누는 CDC-R2와 다르고 접속 정보를 내보낸 적이 없다 | 버림 |
| postgres exporter 컨테이너 | 지표가 많다 | 컨테이너가 하나 는다. 한도가 꽉 차 있다 | 버림 |
| 커넥터 상태를 kube-state-metrics로 `KafkaConnector`의 `status`에서 읽는다 | Connect에 에이전트가 없다 | 오퍼레이터의 조정 주기만큼 늦다 | 버림 |
| `strimziMetricsReporter` | JMX 에이전트보다 가볍다 | Strimzi 1.4.0 문서가 브로커와 컨트롤러에만 지원한다고 적는다 | 버림 |
| 커넥터를 멈추는 선언을 브랜치에 두고 `REVISION`으로 띄운다 | 스위치가 없다 | 브랜치가 `main`과 어긋난다. 테스트가 push해야 한다 | 버림 |
| Connect의 Pod를 지워 중단을 만든다 | 선언을 건드리지 않는다 | 몇 분 안에 다시 떠서 WAL 경보의 조건을 만들지 못한다. 복구 검증(R11)에만 쓴다 | 버림 |
| 하트비트(`heartbeat.interval.ms`, `heartbeat.action.query`) | 읽지 않는 테이블의 쓰기에도 슬롯이 앞으로 간다 | 하트비트 토픽과 그 값의 스키마가 계약 밖에 생긴다. 원천에 하트비트 테이블과 커넥터의 쓰기 권한이 필요하다 | 버림 |
| `idle_replication_slot_timeout`(PostgreSQL 18) | 설정 하나다 | 붙잡은 크기가 아니라 시간으로 무효화한다. 클러스터를 꺼 둔 시간과 구분하지 못한다 | 버림 |
| 상한을 두지 않는다 | 슬롯이 무효가 되지 않는다 | 커넥터가 멈춘 채 쓰기가 이어지면 2Gi 볼륨이 차서 원천 DB가 멈춘다 | 버림 |
| 새 요구사항을 `CDC.md`에 넣고 현재 동작 서술을 줄인다 | 영역이 늘지 않는다 | 2,600바이트를 넣으려면 현재 동작(약 5,000바이트)의 절반을 지워야 한다 | 버림 |

## 장애 시 동작

- **깨진 레코드**: 격리하고 계속 돈다. 격리 토픽에 쓰지 못하면 잡이 실패해 체크포인트에서 다시 시작하고 같은 레코드를 다시 격리한다(중복 가능, 토픽·파티션·오프셋·잡이 같으면 같은 격리다).
- **레지스트리 장애**: 격리하지 않는다. 잡이 실패하고 다시 시작한다.
- **계약에 없는 컬럼의 추가·삭제**: 영향이 없다.
- **계약에 있는 컬럼의 삭제·타입 변경**: 태스크가 실패한다. `autoRestart`가 다시 띄워도 실패가 이어지고 `CdcConnectorNotRunning`이 발화한다. 슬롯이 WAL을 붙잡으므로 변경은 잃지 않는다. 런북으로 계약을 맞춘다.
- **커넥터 중단**: 2분 뒤 `CdcConnectorNotRunning`. 쓰기가 이어지면 64MiB에서 `ReplicationSlotWalRetained`. 1GB를 넘으면 슬롯이 무효가 되고 커넥터는 다시 떠도 실패한다. 복구는 슬롯과 커넥터 오프셋을 지우고 다시 스냅숏하는 것이고 silver는 같은 키를 고쳐 쓴다. 그동안 원천에서 지워진 키의 행은 silver에 남으므로 런북에 대조와 삭제 절차를 적는다.
- **Connect Pod 종료**: 커밋된 오프셋부터 다시 보낸다. bronze에는 다시 온 레코드가 한 행씩 더 남고 silver는 `source_lsn`으로 거른다.
- **잡 Pod 종료**: 체크포인트에서 다시 시작한다. 격리 레코드는 중복될 수 있다.
- **지표 수집 실패**: 커넥터 경보는 `absent`라 Connect의 지표가 없어도 발화한다. 슬롯 경보는 DB의 지표가 없으면 발화하지 않는다. DB가 내려간 것은 이 변경의 경보 범위가 아니다.

## 성능 목표와 측정 방법

- 격리 경로를 더한 뒤 CDC e2e(테이블마다 10,000건)의 마지막 커밋부터 일치까지가 지금의 64.5~67.0초에서 10% 넘게 늘지 않는다. `e2e/results/cdc.json`으로 비교한다.
- JMX 에이전트를 켠 뒤 `cdc-connect`의 메모리 최대 사용량이 상한 640Mi의 85% 이하다. 대시보드 "자원"으로 e2e 동안 잰다. 넘으면 규칙을 더 줄이고, 그래도 넘으면 덜어낼 곳을 측정해 이 문서를 고친 뒤 상한을 올린다.
- 유휴 12시간 동안 붙잡힌 WAL의 최댓값을 잰다. 32MiB를 넘으면 경보 기준 64MiB를 다시 정한다.

## 구현 첫 순서에서 실측할 것

문서로 확인하지 못한 동작이다. 결과가 다르면 구현을 멈추고 이 문서를 먼저 고친다.

1. `column.include.list` 없이 컬럼을 더하면 태스크가 실패하는지(Red), 넣은 뒤 실패하지 않는지.
2. `kafka_connect_connector_task_status`가 태스크 실패와 `stopped`에서 `status="running"` 계열을 잃는지.
3. CloudNativePG 1.31.0에서 `max_slot_wal_keep_size`를 `parameters`로 받는지, 반영이 재시작 없이 되는지.
4. `monitoring.tls`를 켠 뒤 Prometheus가 9187을 읽는지. 켤 때 DB가 한 번 다시 시작한다.
5. `migrator`가 `inRoles: [commerce]`로 `ALTER TABLE`과 `public`의 `CREATE TABLE`을 할 수 있는지.
6. `loadgen`의 레지스트리 계정이 `commerce.cdc.*-value`를 조회할 수 있는지.
7. Argo CD 3.6.6이 `helm.valuesObject.connectorState`로 `spec.state`를 바꾸는지, `stopped`인 `KafkaConnector`가 Healthy로 보이는지.
8. 새 계약의 잡이 옛 계약의 체크포인트에서 `upgradeMode: last-state`로 다시 시작하는지(`streaming`의 미니 클러스터).

## 출처

레포에 고정된 버전: Debezium 3.8.0.Final, Strimzi 1.4.0(Kafka 4.4.0), Confluent Avro 변환기 8.4.1, CloudNativePG 1.31.0, PostgreSQL 18.7.

- Debezium 3.8 PostgreSQL 커넥터: `column.include.list`(이름은 `schemaName.tableName.columnName`, 앞뒤가 고정된 정규식), `schema.refresh.mode`(기본 `columns_diff`), `heartbeat.action.query`, `publication.autocreate.mode`. https://debezium.io/documentation/reference/stable/connectors/postgresql.html
- Strimzi 1.4.0: `KafkaConnectorSpec.state`(`running`, `paused`, `stopped`), `autoRestart`, `metricsConfig`의 종류와 포트 9404, `strimziMetricsReporter`의 지원 범위. https://strimzi.io/docs/operators/latest/configuring.html
- Strimzi의 Connect 지표 규칙 예시(`kafka_connect_connector_status`, `kafka_connect_connector_task_status`). https://github.com/strimzi/strimzi-kafka-operator/blob/main/examples/metrics/kafka-connect-metrics.yaml
- CloudNativePG 1.31.0의 기본 지표 `pg_replication_slots`(`slot_name`·`slot_type`·`database`는 라벨, `active`·`pg_wal_lsn_diff`는 값). https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.31.0/config/manager/default-monitoring.yaml
- CloudNativePG의 지표 포트 9187, `monitoring.tls.enabled`, `PodMonitor` 예시, `enablePodMonitor`의 폐기 예정, 기본 매개변수 `wal_keep_size: 512MB`, `managed.roles`의 `inRoles`. 1.30 문서로 확인했다. https://cloudnative-pg.io/docs/1.30/monitoring , https://cloudnative-pg.io/docs/1.30/postgresql_conf , https://cloudnative-pg.io/docs/1.30/declarative_role_management
- PostgreSQL 18의 `max_slot_wal_keep_size`(기본 -1, 체크포인트 때 판정), `idle_replication_slot_timeout`. https://www.postgresql.org/docs/18/runtime-config-replication.html
- Confluent의 `use.latest.version`, `latest.compatibility.strict`. https://docs.confluent.io/platform/current/schema-registry/connect.html
