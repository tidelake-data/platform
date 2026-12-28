# 런북: 변경 수집 커넥터가 멈췄거나 복제 슬롯이 WAL을 붙잡고 있다

경보 `CdcConnectorNotRunning`(커넥터 `commerce`에 실행 중인 태스크가 없는 상태가 2분) 또는 `ReplicationSlotWalRetained`(슬롯 `debezium_commerce`가 붙잡은 WAL이 64MiB를 넘은 상태가 1분)가 발화했을 때 본다. 둘은 보통 같이 발화한다. 커넥터가 멈추면 슬롯이 읽은 위치를 앞으로 보내지 못해 WAL이 쌓인다(CDCOPS-R8, R9, OBS-R11).

슬롯이 WAL을 붙잡는 동안 변경은 잃지 않는다. 커넥터가 다시 돌면 멈춘 동안의 변경이 한 건마다 한 번씩 토픽에 들어온다(CDCOPS-R8). 붙잡은 WAL이 상한 1GB(`max_slot_wal_keep_size`)를 넘으면 다음 체크포인트에서 슬롯이 무효가 되고, 그때부터는 4번의 다시 스냅숏하기 말고는 방법이 없다. 그래서 1GB에 닿기 전에 1~3번을 끝낸다.

## 1. 어떤 상태인지 가른다

```bash
kubectl get kafkaconnector commerce -n kafka -o jsonpath='{.spec.state}{"\n"}{.status.connectorStatus}{"\n"}{.status.autoRestart}{"\n"}'
kubectl get pods -n kafka -l strimzi.io/cluster=cdc,strimzi.io/kind=KafkaConnect
kubectl get pods -n commerce
```

붙잡은 WAL과 슬롯의 활성 여부는 Grafana(`GRAFANA_URL`)의 대시보드 "파이프라인"이나 Explore에서 본다.

```promql
cnpg_pg_replication_slots_pg_wal_lsn_diff{slot_name="debezium_commerce"}
cnpg_pg_replication_slots_active{slot_name="debezium_commerce"}
```

| 보이는 것 | 상태 | 할 일 |
| --- | --- | --- |
| `spec.state`가 `stopped` | 선언으로 멈춰 있다 | 2번 |
| `spec.state`는 `running`이고 태스크가 `FAILED`다. `autoRestart.count`가 오른다 | 태스크가 실패를 되풀이한다 | 3번 |
| Connect Pod가 없거나 `CrashLoopBackOff`다 | Connect가 뜨지 못한다 | 3번 |
| 슬롯의 `active`가 0이고 커넥터 상태는 `RUNNING`이다 | 커넥터가 DB에 붙지 못한다 | `kubectl get pods -n commerce`로 DB를 보고, 태스크의 `trace`에서 접속 오류를 찾는다 |
| 붙잡은 WAL이 줄지 않고 1GB에 가깝다 | 슬롯이 곧 무효가 된다 | 원인을 고치는 동안 원천 쓰기(`loadgen`)를 멈춘다. 넘었으면 4번 |

## 2. 선언으로 멈춘 커넥터를 다시 돌린다

커넥터의 상태는 git과 `up.sh`의 매개변수로만 바꾼다. `kubectl patch`로 고치지 않는다.

```bash
cd repos/infra
CDC_CONNECTOR_STATE=running ./scripts/up.sh
```

다시 돈 뒤 읽는 테이블에 변경이 한 건 들어와야 슬롯이 읽은 위치를 앞으로 보낸다. 이 DB에는 그 밖의 쓰기가 드물고 하트비트를 켜지 않았다. 원천에 변경이 없으면 `loadgen` 계정으로 한 건을 만든다.

```bash
set -a; . repos/infra/.env.local; set +a
cd repos/loadgen
COMMERCE_DB_USER=loadgen COMMERCE_DB_PASSWORD="$COMMERCE_DB_LOADGEN_PASSWORD" COMMERCE_DB_CA_FILE="$LOCAL_CA_FILE" \
  uv run python -m tidelake_loadgen.commerce --count 1 --id-prefix wal-advance-$(date +%s)
```

경보 둘은 5분 안에 꺼진다(OBS-R11). 그 뒤 `e2e`의 `test_cdc_pipeline.py`와 같은 방식으로 silver 셋을 원천과 대조한다.

## 3. 태스크가 실패를 되풀이한다

태스크의 오류는 상태의 `trace`와 Connect의 로그에 있다.

```bash
kubectl get kafkaconnector commerce -n kafka -o jsonpath='{.status.connectorStatus.tasks[0].trace}'
kubectl logs -n kafka -l strimzi.io/cluster=cdc,strimzi.io/kind=KafkaConnect --tail=200
```

| 로그에 보이는 것 | 원인 | 할 일 |
| --- | --- | --- |
| Avro 직렬화 오류, 필드의 타입이 맞지 않는다 | 계약에 있는 컬럼이 원천에서 지워졌거나 타입이 바뀌었다 | [`source-schema-change.md`](source-schema-change.md)의 "계약의 컬럼이 바뀐 경우" |
| `can no longer get changes from replication slot` | 슬롯이 무효가 됐다 | 4번 |
| Kafka나 레지스트리 인증 오류 | 접속 정보가 바뀌었다 | `infra`의 `./scripts/up.sh`를 다시 실행한다(접속 정보 Secret을 채운다) |

Connect Pod가 메모리 부족으로 다시 시작하면(`kubectl describe pod`의 `OOMKilled`) 대시보드 "자원"에서 `cdc-connect`의 사용량을 본다. 상한(640Mi)을 바꾸는 것은 `infra`의 선언과 자원 한도(INFRA-R8)를 함께 고치는 일이다.

## 4. 슬롯이 무효가 됐다: 다시 스냅숏한다

**이 절차는 이 클러스터에서 써 보지 않았다.** 처음 쓸 때 결과를 이 문서에 적는다.

슬롯이 무효가 되면 그 뒤의 변경을 WAL에서 읽을 수 없다. 슬롯과 커넥터의 오프셋을 지우고 초기 스냅숏을 다시 받는다. 스냅숏은 지금 있는 행을 `op = r`로 다시 보내고 silver는 같은 키를 고쳐 쓴다(CDCOPS-R10).

1. 커넥터를 멈춘다: `CDC_CONNECTOR_STATE=stopped ./scripts/up.sh`.
2. 슬롯이 무효(`wal_status = lost`)인지 확인하고 그때만 지운다. 슬롯은 DB의 상태라 git으로 바꿀 수 없다.

   ```bash
   kubectl exec -n commerce commerce-db-1 -c postgres -- psql -d commerce -c \
     "SELECT slot_name, active, wal_status FROM pg_replication_slots"
   kubectl exec -n commerce commerce-db-1 -c postgres -- psql -d commerce -c \
     "SELECT pg_drop_replication_slot('debezium_commerce')"
   ```

3. 커넥터의 오프셋을 지운다. 멈춘 커넥터에서만 된다(Strimzi의 커넥터 오프셋 관리, 주석 `strimzi.io/connector-offsets`).

   ```bash
   kubectl annotate kafkaconnector commerce -n kafka strimzi.io/connector-offsets=reset
   ```

4. 커넥터를 다시 돌린다: `CDC_CONNECTOR_STATE=running ./scripts/up.sh`. 커넥터가 슬롯을 새로 만들고 스냅숏을 시작한다.
5. 스냅숏이 끝나면 silver 셋을 원천과 대조한다. **멈춘 동안 원천에서 지워진 키는 silver에 남는다.** 스냅숏은 지금 있는 행만 보내고, 지워진 행의 삭제 레코드는 무효가 된 WAL과 함께 사라졌기 때문이다. 대조의 "남은 행"이 그 키다.
6. 남은 행을 지울 도구는 아직 없다. bronze에서도 그 키의 마지막 레코드가 삭제가 아니라서 `batch`의 `merge_cdc`로 교체해도 되살아난다. 키 목록을 `docs/STATUS.md`의 남은 문제에 적고, 지우는 방법은 변경 문서로 정한다.

## 하지 않는 것

- `kubectl patch kafkaconnector`로 상태를 바꾸지 않는다. 다음 반영 때 선언으로 되돌아간다.
- 슬롯이 무효가 아닌데 지우지 않는다. 지우면 그때까지 붙잡은 변경을 잃는다.
- 경보를 끄려고 `max_slot_wal_keep_size`를 올리지 않는다. 상한은 원천 DB의 볼륨(2Gi)이 차서 서비스가 멈추는 것을 막는 값이다.
