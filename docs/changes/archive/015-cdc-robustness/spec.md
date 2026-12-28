---
id: 015
title: CDC 견고성(격리, 원천 스키마 변경, 커넥터 중단과 WAL 감시)
status: 초안
repos: [contracts, loadgen, streaming, infra]
areas: [CDCOPS, CDC, BRONZE, OBS]
created: 2026-12-27
---

# 015 CDC 견고성

## 목적

6단계의 완료 기준은 로드맵의 CDC 쪽 문제가 테스트로 검증되는 것이다. 지금은 읽지 못하는 변경 레코드 한 건이 잡 `cdc-tables`를 멈추고, 커넥터가 멈춰 WAL이 쌓여도 알 방법이 없다. 스트림 결합(변경 014)을 뺀 나머지 문제를 요구사항과 테스트로 만든다. 대조표는 design에 있다.

새 요구사항은 새 영역 문서 `CDCOPS.md`에 둔다. `CDC.md`(7,653바이트)에는 11행이 들어가지 않는다.

## 요구사항 변경

| 구분 | ID | 요구사항 |
| --- | --- | --- |
| 추가 | CDCOPS-R1 | `cdc-tables`는 해독할 수 없는 변경 레코드를 만나도 멈추지 않고, 그 레코드를 격리 토픽 `commerce.cdc.dlq.v1`에 사유 `UNDECODABLE`로 INGEST-R12의 형식(원본의 키와 값의 바이트 포함)으로 보낸다. |
| 추가 | CDCOPS-R2 | 해독됐지만 규칙을 어긴 변경 레코드는 bronze와 silver에 넣지 않고, 어긴 규칙의 사유 코드와 원본의 키와 값의 바이트를 실어 격리한다. |
| 추가 | CDCOPS-R3 | `loadgen`은 시드와 건수를 받아 CDC 토픽에 해독할 수 없는 레코드와 규칙을 어긴 레코드를 넣고 사유별 기대 건수를 파일로 남긴다. 시드와 건수가 같으면 레코드와 파일이 같다. |
| 추가 | CDCOPS-R4 | CDC 토픽 셋에 쓸 수 있는 Kafka 계정은 `connect`와 결함 주입 계정 `cdc-fault`뿐이고, `cdc-fault`는 그 밖의 토픽을 읽거나 쓸 수 없다. |
| 추가 | CDCOPS-R5 | 실제 클러스터에서 결함 레코드를 넣어도 `cdc-tables`는 재시작하지 않고, 사유별 격리 건수가 기대 건수와 같고, `silver.<테이블>`이 원천 테이블과 같다. |
| 추가 | CDCOPS-R6 | 원천 테이블에 계약에 없는 컬럼이 더해지거나 지워져도 커넥터의 태스크는 실패하지 않고, 변경 레코드는 계약의 필드만 가진다. |
| 추가 | CDCOPS-R7 | 계약에 null 허용 컬럼이 더해진 잡은 시작할 때 `bronze.cdc_<테이블>`과 `silver.<테이블>`에 그 컬럼을 더하고, 그 컬럼이 없는 레코드는 그 값을 null로 쌓는다. |
| 추가 | CDCOPS-R8 | 커넥터가 멈춰 있는 동안 커밋된 변경은 커넥터가 다시 돈 뒤 한 건마다 변경 레코드 하나로 토픽에 들어온다. |
| 추가 | CDCOPS-R9 | 원천 DB는 복제 슬롯이 붙잡는 WAL을 1GB로 제한한다(`max_slot_wal_keep_size`). |
| 추가 | CDCOPS-R10 | 커넥터의 초기 스냅숏 앞과 뒤에 걸쳐 변경이 커밋돼도 `silver.<테이블>`이 원천 테이블과 같다. |
| 추가 | CDCOPS-R11 | 실제 클러스터에서 변경을 만드는 도중에 `cdc-tables`의 Pod나 커넥터의 Pod가 죽어도, 다시 뜬 뒤 `silver.<테이블>`이 원천 테이블과 같다. |
| 수정 | CDC-R2 | 계정 목록에 `migrator`(테이블 정의의 변경)를 더한다. 나머지 문장은 그대로다. |
| 수정 | BRONZE-R10 | 스트리밍 잡은 CDC 토픽 셋의 변경 레코드 가운데 격리하지 않은 것을 한 건마다 한 행으로 Iceberg 테이블 `bronze.cdc_<테이블>`에 값의 변경 없이 추가한다. 행이 가지는 값은 그대로다. |
| 수정 | BRONZE-R12 | 장애가 없을 때, CDC 토픽에 들어온 레코드의 (파티션, 오프셋) 집합은 그 토픽의 bronze 행과 격리 레코드가 가리키는 (파티션, 오프셋) 집합의 합과 같고 둘은 겹치지 않는다. |
| 추가 | OBS-R9 | 변경 수집 커넥터와 그 태스크의 상태를 조회할 수 있다. |
| 추가 | OBS-R10 | 원천 DB의 복제 슬롯마다 붙잡은 WAL의 바이트 수와 활성 여부를 조회할 수 있다. |
| 추가 | OBS-R11 | 커넥터에 실행 중인 태스크가 없는 상태가 2분이면 `CdcConnectorNotRunning`이, 슬롯이 붙잡은 WAL이 64MiB를 넘는 상태가 1분이면 `ReplicationSlotWalRetained`가 발화한다. |
| 수정 | OBS-R6 | 파이프라인 대시보드의 내용에 커넥터 상태와 슬롯이 붙잡은 WAL을 더한다. 나머지 문장은 그대로다. |

## 수용 기준

- CDCOPS-R1: 형식 표시가 없는 값, 등록되지 않은 스키마 번호의 값, 잘린 값을 넣으면 잡은 실행 중이고 격리 토픽에 각각 한 건이 잡 이름 `cdc-tables`와 함께 있다. 레지스트리에 닿지 못하면 격리하지 않고 잡이 실패한다.
- CDCOPS-R2: 사유는 먼저 걸리는 하나다. `UNKNOWN_OP`(`op`가 없거나 `c`, `u`, `d`, `r`이 아님), `MISSING_POSITION`(`source_lsn`이 없음), `INVALID_TIMESTAMP`(원천 타입이 `timestamptz`인 필드가 ISO-8601이 아님). 같은 키의 정상 레코드는 그대로 반영된다.
- CDCOPS-R3: `python -m tidelake_loadgen.commerce.faults --count 20 --seed 7 --expect-file f`를 두 번 실행하면 보낸 바이트와 파일이 같다. 메시지 키는 `fault-`로 시작한다.
- CDCOPS-R4: `loadgen` 계정으로 CDC 토픽에 쓰면 거부된다. `cdc-fault` 계정으로 `commerce.behavior.v1`에 쓰거나 CDC 토픽을 읽으면 거부된다.
- CDCOPS-R5: 테이블마다 변경 1,000건과 결함 20건을 섞은 뒤, 잡의 재시작 횟수가 그대로이고 격리 토픽의 사유별 건수가 기대 파일과 같고 silver 셋이 원천과 같다.
- CDCOPS-R6: `products`에 `text` 컬럼을 더하고 변경 100건, 컬럼을 지우고 변경 100건을 만든다. 그동안 태스크는 `RUNNING`이고 격리 건수는 0이며 `silver.products`가 원천의 계약 컬럼과 같다.
- CDCOPS-R7: 옛 계약으로 테이블 둘을 만들고 레코드를 쌓은 뒤 null 허용 컬럼 하나가 더해진 계약의 잡을 띄우면, 두 테이블에 그 컬럼이 있고 앞의 행은 null, 새 스키마로 쓴 레코드의 행은 값을 가진다.
- CDCOPS-R8: 커넥터를 `stopped`로 두고 `products`에 50건을 넣은 뒤 `running`으로 되돌리면 토픽에 그 50건이 한 번씩 있다.
- CDCOPS-R9: 실제 DB의 `SHOW max_slot_wal_keep_size`가 `1GB`다.
- CDCOPS-R10: 커넥터를 `stopped`로 띄운 새 클러스터에서 `loadgen`이 변경을 만드는 도중에 커넥터를 `running`으로 바꾼다. 이 실행의 행이 bronze에 `op`가 `r`인 것과 `c`인 것으로 모두 있고, silver 셋이 원천과 같다.
- CDCOPS-R11: 변경을 초당 100건으로 만드는 도중에 `cdc-tables`의 TaskManager, JobManager, `cdc-connect`의 Pod를 차례로 지운다. Pod가 준비된 뒤 silver 셋이 원천과 같다.
- CDC-R2: `migrator`는 `ALTER TABLE ... ADD COLUMN`에 성공하고, `loadgen`과 `e2e`는 실패한다.
- BRONZE-R10, R12: 결함 20건을 넣은 토픽에서 판정한다.
- OBS-R9: `kafka_connect_connector_status`와 `kafka_connect_connector_task_status`에 커넥터 `commerce`의 계열이 있다.
- OBS-R10: `cnpg_pg_replication_slots_pg_wal_lsn_diff`와 `cnpg_pg_replication_slots_active`에 슬롯 `debezium_commerce`의 계열이 있다. 수집은 TLS로 한다.
- OBS-R11: 커넥터를 `stopped`로 두고 WAL 80MiB를 만들면 두 경보가 5분 안에 발화하고, `running`으로 되돌려 변경 한 건을 만들면 5분 안에 꺼진다.

## 범위 밖

- 이벤트에 상품 정보를 붙이는 결합과 주문 gold 지표(변경 014), 백필과 격리 레코드의 재투입(변경 016, 7단계).
- 실제 컬럼을 계약에 올려 운영 중인 클러스터에 반영하는 일. 절차만 런북에 적는다.
- 계약에 있는 컬럼의 삭제와 타입 변경. 커넥터가 실패하고 `CdcConnectorNotRunning`이 발화하는 데까지만 다룬다.
- 슬롯이 상한을 넘겨 무효가 된 뒤의 복구 검증. 런북에 절차만 적는다.
- 경보 전달(9단계), Debezium의 지연 지표, 하트비트.
