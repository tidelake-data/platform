# CDCOPS: 변경 수집의 견고성

CDC 경로([`CDC.md`](CDC.md))가 읽지 못하는 레코드, 원천 테이블의 컬럼 변경, 커넥터 중단, Pod 장애를 만나도 `silver.<테이블>`이 원천과 같게 유지되는 조건이다.
커넥터와 복제 슬롯의 지표와 경보는 [`OBS.md`](OBS.md)(R9~R11)에 있다.

- 관련 레포: `contracts`, `loadgen`, `streaming`, `infra`, 메인(`e2e/`)
- 추적 색인: [`docs/trace/CDCOPS.md`](../trace/CDCOPS.md)

## 요구사항

| ID | 요구사항 |
| --- | --- |
| CDCOPS-R1 | `cdc-tables`는 해독할 수 없는 변경 레코드를 만나도 멈추지 않고, 그 레코드를 격리 토픽 `commerce.cdc.dlq.v1`에 사유 `UNDECODABLE`로 INGEST-R12의 형식(원본의 키와 값의 바이트 포함)으로 보낸다. |
| CDCOPS-R2 | 해독됐지만 규칙을 어긴 변경 레코드는 bronze와 silver에 넣지 않고, 어긴 규칙의 사유 코드와 원본의 키와 값의 바이트를 실어 격리한다. |
| CDCOPS-R3 | `loadgen`은 시드와 건수를 받아 CDC 토픽에 해독할 수 없는 레코드와 규칙을 어긴 레코드를 넣고 사유별 기대 건수를 파일로 남긴다. 시드와 건수가 같으면 레코드와 파일이 같다. |
| CDCOPS-R4 | CDC 토픽 셋에 쓸 수 있는 Kafka 계정은 `connect`와 결함 주입 계정 `cdc-fault`뿐이고, `cdc-fault`는 그 밖의 토픽을 읽거나 쓸 수 없다. |
| CDCOPS-R5 | 실제 클러스터에서 결함 레코드를 넣어도 `cdc-tables`는 재시작하지 않고, 사유별 격리 건수가 기대 건수와 같고, `silver.<테이블>`이 원천 테이블과 같다. |
| CDCOPS-R6 | 원천 테이블에 계약에 없는 컬럼이 더해지거나 지워져도 커넥터의 태스크는 실패하지 않고, 변경 레코드는 계약의 필드만 가진다. |
| CDCOPS-R7 | 계약에 null 허용 컬럼이 더해진 잡은 시작할 때 `bronze.cdc_<테이블>`과 `silver.<테이블>`에 그 컬럼을 더하고, 그 컬럼이 없는 레코드는 그 값을 null로 쌓는다. |
| CDCOPS-R8 | 커넥터가 멈춰 있는 동안 커밋된 변경은 커넥터가 다시 돈 뒤 한 건마다 변경 레코드 하나로 토픽에 들어온다. |
| CDCOPS-R9 | 원천 DB는 복제 슬롯이 붙잡는 WAL을 1GB로 제한한다(`max_slot_wal_keep_size`). |
| CDCOPS-R10 | 커넥터의 초기 스냅숏 앞과 뒤에 걸쳐 변경이 커밋돼도 `silver.<테이블>`이 원천 테이블과 같다. |
| CDCOPS-R11 | 실제 클러스터에서 변경을 만드는 도중에 `cdc-tables`의 Pod나 커넥터의 Pod가 죽어도, 다시 뜬 뒤 `silver.<테이블>`이 원천 테이블과 같다. |

## 현재 동작

- **격리**: `cdc-tables`의 `DecodeFunction`이 해독, 규칙 판정 순으로 돌고 걸린 레코드를 곁 출력으로 낸다. 세 테이블의 격리를 합쳐 `DlqSink` 하나가 `commerce.cdc.dlq.v1`에 보낸다(적어도 한 번 전달). 토픽 이름은 환경변수 `KAFKA_DLQ_TOPIC`으로 받는다. 레코드는 `QuarantinedRecord`이고 잡 이름, 원본의 토픽·파티션·오프셋, 키와 값의 바이트를 가진다. 사유는 먼저 걸리는 하나다.

| 사유 | 조건 |
| --- | --- |
| `UNDECODABLE` | 형식 표시가 없거나, 등록되지 않은 스키마 번호를 가리키거나, 값이 잘렸다 |
| `UNKNOWN_OP` | `op`가 없거나 `c`, `u`, `d`, `r`이 아니다 |
| `MISSING_POSITION` | `source_lsn`이 없다 |
| `INVALID_TIMESTAMP` | 원천 타입이 `timestamptz`인 필드가 ISO-8601이 아니다 |

- **이벤트의 격리와 다른 점**: 규칙을 어긴 레코드를 bronze에도 넣지 않는다. CDC의 bronze만으로 원천 테이블을 다시 만들 수 있어야 하기 때문이다(BRONZE-R13). 레지스트리에 닿지 못하면 격리하지 않고 잡이 실패해 다시 시작한다. 값이 없는 메시지는 버린다.
- **결함 주입**: `uv run python -m tidelake_loadgen.commerce.faults --count N --seed S --expect-file F`. 계정 `cdc-fault`(`CDC_FAULT_KAFKA_*`)는 CDC 토픽 셋에 쓰기만 한다. 메시지 키는 `fault-<시드>-<번호>`다(압축 토픽은 키 없는 메시지를 받지 않는다). 규칙 위반 레코드는 레지스트리의 최신 스키마 번호로 쓰고 스키마를 등록하지 않는다. 결함 레코드는 키마다 마지막 하나가 토픽에 남아, 잡을 처음부터 다시 돌리면 다시 격리된다.
- **계약에 없는 컬럼**(R6): 커넥터의 `column.include.list`가 `sources.toml`의 컬럼만 싣는다. 목록은 `infra`의 정적 검사가 계약과 비교한다. 컬럼 변경은 계정 `migrator`로 하고(CDC-R2), `python -m tidelake_loadgen.commerce.schema add|drop --table T --column C`가 null 허용 `text` 컬럼을 더하고 지운다.
- **계약에 올린 컬럼**(R7): 잡은 시작할 때 카탈로그의 두 테이블에 없는 null 허용 컬럼을 더한다. 행은 계약의 필드 순서가 아니라 카탈로그에 있는 테이블의 컬럼 이름 순서로 만든다. 옛 스키마로 쓴 레코드의 그 값은 null이다. 운영 절차는 런북 [`source-schema-change.md`](../runbooks/source-schema-change.md)에 있고 검증하지 않았다.
- **커넥터 스위치**(R8): `repos/infra/platform/cdc/`는 값 `connectorState`(`running`, `stopped`)를 받는 Helm 차트다. `CDC_CONNECTOR_STATE=stopped ./scripts/up.sh`가 루트 Application을 거쳐 값을 넘기고, 값 없이 다시 실행하면 `running`으로 돌아간다. `stopped`는 태스크를 내리고 복제 접속을 끊어 슬롯이 비활성이 된다. 접속이 남는 `paused`는 받지 않는다.
- **멈춘 동안의 WAL**(R9): 슬롯 `debezium_commerce`가 WAL을 붙잡아 변경을 잃지 않는다. 붙잡은 WAL이 `max_slot_wal_keep_size`(1GB, 볼륨 2Gi의 절반)를 넘으면 다음 체크포인트에서 슬롯이 무효가 되고 다시 스냅숏해야 한다. 절차는 런북 [`cdc-connector-down.md`](../runbooks/cdc-connector-down.md)에 있다.
- **스냅숏 전환**(R10): 커넥터를 `stopped`로 띄운 새 클러스터에는 슬롯도 스냅숏도 없다. `running`으로 바꾸면 그 앞에 커밋된 행은 `op`가 `r`, 뒤의 변경은 `c`·`u`·`d`로 온다.
- **Pod 장애**(R11): 커넥터는 저장한 위치(10초마다 저장)부터 다시 보낸다. 다시 온 레코드는 bronze에 한 행씩 더 남고 silver는 `source_lsn`으로 거른다. 잡은 체크포인트에서 다시 시작하고 격리 레코드는 중복될 수 있다.
- **변경 속도**: `python -m tidelake_loadgen.commerce --rate`가 초당 변경 수의 상한을 정한다.
- **검사 시점**: 규칙과 잡 전체(R1, R2, R7)는 `streaming`의 미니 클러스터, 결함 생성(R3)은 `loadgen`의 단위 테스트, 선언(R4, R6, R8, R9)은 `infra`의 정적 검사가 매 PR에서 본다. 실제 클러스터의 R4, R6, R9는 `infra`의 `tests/cluster/test_cdc.py`(`-m cluster`), R8은 `tests/cluster/test_cdc_outage.py`(`-m outage`)가 본다. 메인의 e2e는 손으로 돌린다.

| 요구사항 | 파일 | 실행 |
| --- | --- | --- |
| R5(BRONZE-R10, R12 포함) | `e2e/test_cdc_faults.py` | `-m e2e` |
| R6 | `e2e/test_cdc_schema_change.py` | `-m e2e` |
| R10 | `e2e/test_cdc_snapshot.py` | `-m snapshot`. 새 클러스터가 필요하다. 결과는 `e2e/results/cdc_snapshot.json` |
| R11 | `e2e/test_cdc_recovery.py` | `-m "e2e and recovery"`. 결과는 `e2e/results/recovery.json` |

## 아직 없는 것

- 계약에 컬럼을 올리는 절차의 실제 클러스터 검증: 런북에 절차만 있다.
- 계약에 있는 컬럼의 삭제와 타입 변경: 태스크가 실패하고 `CdcConnectorNotRunning`이 발화하는 데까지만 다룬다.
- 슬롯이 상한을 넘겨 무효가 된 뒤의 복구 검증: 런북에 절차만 있다.
- 위치를 저장하기 전에 커넥터가 죽으면 스냅숏을 다시 떠 그 사이의 삭제가 silver에 남는다(실측 170건, `ROADMAP.md`).
- 격리 레코드의 재투입, Debezium의 지연 지표, 하트비트.
