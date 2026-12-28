# 런북: Iceberg 테이블을 앞의 스냅숏으로 되돌린다

batch의 교체(`replace`)나 컴팩션이 틀린 값을 남겼을 때, 또는 잘못된 쓰기가 커밋됐을 때 본다. 잡 `rollback_table`은 테이블의 현재 스냅숏을 지정한 스냅숏으로 바꾼다(BATCH-R16). 데이터 파일을 지우지 않으므로, 스냅숏이 만료되기 전에는 되돌린 것을 다시 앞으로 돌릴 수 있다.

**스트리밍 잡이 쓰는 테이블을 되돌리면 그 뒤의 커밋이 모두 사라진다.** 잡이 그 뒤에 쓴 정상 행도 사라지므로, 되돌린 구간은 [`batch-reprocess.md`](batch-reprocess.md)로 다시 채운다.

## 1. 되돌릴 스냅숏을 찾는다

batch의 교체가 틀렸으면 그 결과 줄의 `previous_snapshot`이 되돌릴 번호다. 없으면 스냅숏 목록에서 고른다. 아래는 Spark SQL 조회이고, `e2e/gold.py`의 `spark_session`처럼 읽기 계정(`e2e`)으로 붙은 세션에서 돌린다.

```sql
SELECT snapshot_id, committed_at, operation, summary['added-records'] AS added
FROM lakehouse.silver.behavior_events.snapshots
ORDER BY committed_at DESC
LIMIT 20;
```

`operation`이 `overwrite`(교체)나 `replace`(컴팩션)인 스냅숏의 바로 앞이 보통 되돌릴 곳이다. `maintain_tables` DAG는 7일보다 오래되고 최근 20개에 들지 않는 스냅숏을 만료한다. 만료된 스냅숏으로는 되돌릴 수 없다.

## 2. 쓰기를 멈춘다

로컬에서는 `loadgen`(이벤트, 원천 변경)을 멈춘다. 스트리밍 잡을 멈추는 선언 스위치는 아직 없어, 입력이 멈춘 뒤 잡이 마지막 커밋을 끝내기를 30초(체크포인트 주기 10초의 세 배) 기다린다. 되돌리는 동안 잡이 커밋하면 그 커밋이 사라지거나 되돌림 위에 덮인다.

## 3. 되돌린다

```bash
set -a; . repos/infra/.env.local; set +a
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
cd repos/batch
uv run python -m tidelake_batch.jobs.rollback_table --table silver.behavior_events --snapshot-id <번호>
```

결과 줄(`job=rollback_table table=..`)이 나오고 종료 코드가 0이면 끝났다. `lakehouse.<테이블>.history`에서 지정한 스냅숏이 현재(`is_current_ancestor`의 마지막)인지 본다.

## 4. 되돌린 뒤

1. 되돌린 스냅숏 뒤에 들어왔어야 할 행을 재처리로 채운다. 이벤트 테이블은 그 날짜 구간을 `replace`로, CDC silver는 `merge_cdc --mode replace`로 다시 만든다.
2. 다음 단계가 이 테이블을 이어 읽는다면(bronze → `silver-behavior`, silver → `gold-behavior`) 그 잡은 이미 사라진 스냅숏까지 읽었다. 되돌린 뒤 다음 단계 잡이 어떻게 이어 읽는지는 검증하지 않았다. 다음 단계 테이블도 같은 구간을 재처리로 맞추고 `e2e`의 대조로 확인한다.
3. 쓰기를 다시 시작한다.

## 하지 않는 것

- 지금 무엇이 쓰는지 모르는 채로 되돌리지 않는다. 사라진 커밋은 되돌림을 다시 되돌리지 않으면 찾을 수 없다.
- 되돌리기 전에 `expire_snapshots`를 돌리지 않는다. 되돌릴 스냅숏이 만료될 수 있다.
- 카탈로그의 메타데이터 파일을 손으로 고치지 않는다.
