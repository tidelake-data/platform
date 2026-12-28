# 런북: 스트리밍 잡이 실행 중으로 돌아오지 않는다

경보 `StreamingJobNotRunning`이 발화했거나 `kubectl get flinkdeployment -n flink`의 잡 상태가 2분 넘게 `RUNNING`이 아닐 때 본다.

## 1. 어떤 상태인지 가른다

```bash
kubectl get flinkdeployment -n flink
kubectl get pods -n flink
kubectl logs -n flink deploy/flink-kubernetes-operator --tail=50 | grep <잡 이름>
```

| 보이는 것 | 상태 | 할 일 |
| --- | --- | --- |
| JobManager Pod가 재시작을 반복한다 | 잡의 파일이나 상태를 읽지 못한다 | 2번 |
| JobManager Pod는 떠 있고 잡 상태가 `FAILED`나 `RECONCILING`에 머문다. 오퍼레이터 로그에 `checkpoint information is not available for executing the upgrade, waiting for upgradeable state`가 반복된다 | 교착 | 3번 |
| JobManager Pod는 떠 있고 TaskManager가 없다. 잡 상태가 `RECONCILING`에 머물고 이벤트에 `Job Not Found`가 반복된다. 오퍼레이터 로그는 `Resource fully reconciled, nothing to do`다 | 잡이 사라졌다 | 3번 |
| Pod가 `ImagePullBackOff`다 | 이미지가 저장소에 없다 | `infra`의 `./scripts/up.sh`를 다시 실행한다(없는 이미지를 채운다) |

## 2. 의존하는 것이 떠 있는지 본다

잡은 오브젝트 스토리지(잡 파일, 체크포인트), 카탈로그, Kafka, 스키마 레지스트리가 있어야 뜬다.

```bash
kubectl get pods -n storage
kubectl get pods -n catalog
kubectl get pods -n kafka
kubectl get applications -n argocd
```

내려간 것이 돌아오면 잡은 스스로 다시 뜬다(`infra`의 `tests/cluster/test_job_resubmit.py`, INFRA-R28). 10분을 기다려도 돌아오지 않으면 3번으로 간다.

## 3. 교착: 지정한 체크포인트에서 다시 띄운다

선언이 바뀌어 잡을 다시 띄우는 도중에 오브젝트 스토리지가 내려가면, 오퍼레이터가 마지막 체크포인트 정보를 찾지 못해 기다리기만 한다(2026-12-23에 발생). 의존하는 것이 돌아와도 풀리지 않는다.

1. 마지막 체크포인트의 경로를 찾는다. 번호가 가장 큰 `chk-<번호>`이고 그 안에 `_metadata`가 있어야 한다.

   ```bash
   set -a; . repos/infra/.env.local; set +a
   export AWS_ACCESS_KEY_ID="$S3_STREAMING_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$S3_STREAMING_SECRET_KEY" AWS_REGION=us-east-1
   aws s3 ls --endpoint-url "$S3_ENDPOINT" --ca-bundle "$LOCAL_CA_FILE" \
     --recursive s3://flink-state/<잡 이름>/checkpoints/ | grep _metadata | sort -k1,2 | tail -3
   ```

2. `infra`의 `environments/local/<잡 이름>.values.yaml`에 아래를 넣은 PR을 머지한다. `nonce`는 전에 쓴 값보다 크게 준다.

   ```yaml
   redeploy:
     from: s3://flink-state/<잡 이름>/checkpoints/<잡 번호>/chk-<번호>
     nonce: 1
   ```

3. 잡이 `RUNNING`이 되면 결과를 대조한다. bronze는 보낸 건수와 행 수, silver와 gold는 `e2e`의 대조와 같은 방식으로 본다.
4. `redeploy`는 그대로 둬도 다시 실행되지 않는다(번호가 바뀔 때만 실행된다). 다음 정리 때 지운다.

이 절차는 Flink 오퍼레이터 문서의 수동 복구 방법(`savepointRedeployNonce`)을 선언으로 옮긴 것이다.

**잡이 사라진 경우**: 노드 컨테이너를 껐다 켜면 JobManager가 카탈로그보다 먼저 떠서 main이 연결 거부로 실패한다. 잡이 실패로 끝나면 고가용성 상태(잡 그래프와 체크포인트 위치)가 지워지고, 다음에 뜰 때 이어 갈 잡이 없다. 체크포인트 파일은 남아 있으므로 같은 절차로 복구한다.

**쓴 기록(2026-12-27)**: 사라진 잡 셋(`bronze-behavior`, `silver-behavior`, `gold-behavior`)에 이 절차를 썼다. `silver-behavior`는 `nonce: 1`에서 돌아왔다. 나머지 둘은 잡 셋이 잡 파일을 함께 올리는 동안 S3 게이트웨이(256Mi)가 메모리 부족으로 5번 죽어 `Could not upload job files`로 다시 실패했다. 게이트웨이를 512Mi로 올린 뒤 `nonce: 2`에서 둘 다 `RUNNING`이 됐다. 선언을 머지한 뒤 `RUNNING`까지 5~10분 걸렸다. 2026-12-23의 교착 상태에서는 아직 써 보지 않았다.

- 실패하면 번호를 올려 다시 실행한다. 같은 번호로는 다시 실행되지 않는다.
- 잡 여럿을 함께 다시 띄우면 잡 파일(약 200MB씩)이 오브젝트 스토리지에 몰린다. `kubectl get pods -n storage`로 재시작이 없는지 보고, 있으면 한 잡씩 한다.

## 4. 연산자 uid가 바뀐 이미지로 올린다

연산자의 uid를 바꾸거나 지운 이미지는 마지막 상태에서 이어받지 못한다(`There is no operator for the state …`). 떠 있는 잡은 체크포인트를 하나만 두고 약 10초마다 갈아 치우므로 3번의 경로 지정을 바로 쓸 수 없다. 먼저 멈춰 체크포인트를 남긴다.

1. `infra`의 `environments/local/<잡 이름>.values.yaml`에 `suspended: true`를 넣고 `images.yaml`의 커밋을 바꿔 머지한다. 잡이 `FINISHED`·`SUSPENDED`가 되면 3번의 1로 남은 체크포인트를 찾는다.
2. `suspended: true`를 지우고 3번의 2처럼 `redeploy`를 넣어 머지한다.

**쓴 기록(2026-12-28)**: `gold-behavior`를 `652a299`에서 `4938bfa`로 올렸다. 멈춘 뒤 `chk-804`가 남았고, `nonce: 1`을 머지한 뒤 2분 45초에 `RUNNING`이 됐다. 지정한 경로에서 시작하면 상태가 빈 옛 연산자는 건너뛴다.

## 하지 않는 것

- `kubectl delete flinkdeployment`나 `kubectl patch`로 직접 고치지 않는다. 선언은 git으로만 바꾼다. FlinkDeployment를 지우면 고가용성 상태가 함께 지워져 잡이 빈 상태에서 시작한다.
- 체크포인트 폴더를 지우지 않는다.
