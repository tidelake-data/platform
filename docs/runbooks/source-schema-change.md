# 런북: 원천 테이블의 컬럼이 바뀐다

원천 DB(`commerce-db`)의 `products`, `customers`, `orders`에 컬럼을 더하거나 지울 때, 그리고 컬럼 변경 뒤 커넥터의 태스크가 실패할 때 본다. 원천 테이블과 변경 레코드의 모양은 `contracts`의 `sources.toml`과 스키마가 정하고, 커넥터는 `column.include.list`로 계약의 컬럼만 싣는다(CDCOPS-R6).

| 바뀌는 것 | 파이프라인에 미치는 것 | 할 일 |
| --- | --- | --- |
| 계약에 없는 컬럼을 더하거나 지운다 | 없다. 변경 레코드는 계약의 필드만 가진다 | 없다. 컬럼 변경은 `migrator` 계정으로 한다(CDC-R2) |
| 계약에 null 허용 컬럼을 올린다 | 순서를 지키지 않으면 태스크가 실패를 되풀이한다 | "계약에 컬럼을 올린다" |
| 계약에 있는 컬럼을 지우거나 타입을 바꾼다 | 태스크가 실패하고 `CdcConnectorNotRunning`이 발화한다. 슬롯이 WAL을 붙잡아 변경은 잃지 않는다 | "계약의 컬럼이 바뀐 경우" |

## 계약에 컬럼을 올린다

**이 절차는 검증하지 않았다(spec 015의 범위 밖).** 쓴 뒤 결과를 이 문서에 적는다.

커넥터는 레지스트리의 최신 스키마로, 필드의 자리 순서대로 값을 쓴다(`use.latest.version: true`). 그래서 레코드의 모양(원천의 컬럼과 `column.include.list`)과 최신 스키마가 같은 때에 바뀌어야 한다. 그 사이에는 커넥터를 멈춰 둔다.

1. `contracts`: `sources.toml`에 `nullable = true` 컬럼을, 변경 레코드 스키마에 기본값 `null`인 필드를 더해 minor 릴리스한다. null 허용이 아닌 컬럼은 기본값 없는 필드라 major로 판정되고 이 절차로 올릴 수 없다.
2. `streaming`: 새 계약으로 `cdc-tables`를 올린다. 잡은 시작할 때 `bronze.cdc_<테이블>`과 `silver.<테이블>`에 없는 컬럼을 더하고, 옛 스키마로 쓴 레코드의 그 값은 null로 쌓는다(CDCOPS-R7). 이 단계에서는 아직 새 필드가 든 레코드가 오지 않는다.
3. 커넥터를 멈춘다: `infra`에서 `CDC_CONNECTOR_STATE=stopped ./scripts/up.sh`. 슬롯이 WAL을 붙잡기 시작하므로 4~5번을 1GB(`max_slot_wal_keep_size`) 전에 끝낸다. [`cdc-connector-down.md`](cdc-connector-down.md)의 경보가 발화하는 것은 정상이다.
4. 원천에 컬럼을 더한다. 계정은 `migrator`다. `loadgen`의 명령은 계약 밖의 컬럼만 다루므로 SQL을 직접 쓴다.

   ```sql
   ALTER TABLE public.products ADD COLUMN <이름> text;
   ```

5. `infra`: `contracts.lock`과 커넥터의 `column.include.list`(`public\.<테이블>\.<컬럼>`)를 올린 PR을 머지한 뒤 `CDC_CONNECTOR_STATE=running ./scripts/up.sh`를 실행한다. `up.sh`가 새 스키마를 등록하고 커넥터를 돌린다.
6. 경보가 꺼지고, 새 컬럼에 값을 넣은 변경이 silver에 그 값으로 들어오는지 본다.

3번 없이 4번이나 5번을 하면, 레코드의 모양과 최신 스키마가 어긋나는 동안 태스크가 실패하고 `autoRestart`가 다시 띄우기를 되풀이한다. 그때는 3번부터 다시 한다.

## 계약의 컬럼이 바뀐 경우

계약에 있는 컬럼이 원천에서 지워졌거나 타입이 바뀌면 커넥터가 그 레코드를 계약의 스키마로 쓰지 못한다. 태스크의 `trace`에 직렬화 오류가 보인다.

```bash
kubectl get kafkaconnector commerce -n kafka -o jsonpath='{.status.connectorStatus.tasks[0].trace}'
```

1. 원천을 되돌릴 수 있으면 되돌린다(지운 컬럼을 같은 타입으로 다시 더한다). 지운 뒤 커밋된 변경은 그 컬럼이 null이므로, 계약이 null을 허용하지 않는 컬럼이면 되돌려도 그 레코드에서 다시 실패한다. 그 경우 3번으로 간다.
2. 되돌린 뒤 태스크가 `RUNNING`이 되면 [`cdc-connector-down.md`](cdc-connector-down.md)의 2번처럼 silver 셋을 원천과 대조한다.
3. 원천의 변경을 유지해야 하면 계약을 먼저 바꾼다. 컬럼 삭제와 타입 변경은 계약의 major 변경이고 변경 문서(spec, design)와 ADR이 필요하다(`.claude/rules/sdd-workflow.md`). 그동안 슬롯이 WAL을 붙잡으므로, 1GB 전에 끝낼 수 없으면 커넥터를 멈추고 원천 쓰기를 줄인다.

## 하지 않는 것

- 커넥터가 새 컬럼을 그대로 싣게 `column.include.list`를 빼지 않는다. 생산자는 스키마를 등록하지 않는다(ADR-0008, CDC-R4).
- 원천의 컬럼 변경에 소유 계정 `commerce`를 쓰지 않는다. 용도마다 계정을 나눈다(CDC-R2).
- 실패하는 태스크를 멈추려고 `kubectl`로 커넥터를 지우지 않는다. 오프셋과 슬롯의 관계가 끊겨 다시 스냅숏해야 할 수 있다.
